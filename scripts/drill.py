"""Incident drills against the running SLO lab.

    python3 scripts/drill.py flood        # bulk-lane flood: ingest backpressure on the hot lane
    python3 scripts/drill.py bad-config   # deploy refresh_interval=-1 to the live index
    python3 scripts/drill.py restart      # restart the OpenSearch container

Each drill waits until the lab has MIN_HISTORY_S of data (default one hour, so the 1h alert window
holds a full hour), injects the failure, and watches. Mitigation is applied when the page arrives
at the local Alertmanager webhook, or after MAX_HOLD_S if it never does. The restart drill has no
mitigation step: the container comes back on its own.

Measured per drill, all from the lab's own signals:
- time to detect: injection to the first page (and first alert of any severity) at the webhook
- recovery: mitigation to the last late change before LATE_QUIET_S without new late changes
- error budget: late changes during the drill over the 28-day budget at the pre-drill event rate
Results go to results/drills/<drill>-<timestamp>.json, with a few slow traces from Tempo.
"""

import datetime as dt
import json
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import bench
import lab

SLO_TARGET = 0.99
BUDGET_WINDOW_S = 28 * 86400
MIN_HISTORY_S = int(bench.env("MIN_HISTORY_S", "3600"))
MAX_HOLD_S = int(bench.env("MAX_HOLD_S", "1200"))
LATE_QUIET_S = int(bench.env("LATE_QUIET_S", "60"))
RESOLVE_WAIT_S = int(bench.env("RESOLVE_WAIT_S", "900"))
FLOOD_RATE = float(bench.env("FLOOD_RATE", "20000"))
PROBER_METRICS = "http://localhost:8084/actuator/prometheus"
TEMPO = "http://localhost:3200"
OPENSEARCH = "http://localhost:9200"
OPENSEARCH_CONTAINER = "freshness-opensearch-1"
TICK_S = 1.0


def now():
    return time.time()


def iso(ts):
    return None if ts is None else dt.datetime.fromtimestamp(ts, dt.timezone.utc).isoformat(timespec="seconds")


def slo_counters():
    """Hot-lane SLO counters straight from the prober, finer than the 5 s scrape."""
    text = urllib.request.urlopen(PROBER_METRICS, timeout=5).read().decode()
    out = {"within": 0.0, "late": 0.0}
    for line in text.splitlines():
        m = re.match(r'freshness_slo_events_total\{(.*)\}\s+(\S+)', line)
        if m and 'lane="hot"' in m.group(1):
            outcome = re.search(r'outcome="(\w+)"', m.group(1)).group(1)
            out[outcome] = float(m.group(2))
    return out


def webhook_events():
    path = lab.LAB / "alerts.jsonl"
    if not path.exists():
        return []
    events = []
    for line in path.read_text().splitlines():
        entry = json.loads(line)
        for alert in entry["payload"].get("alerts", []):
            events.append({"received_at": entry["received_at"], "status": alert["status"],
                           "alertname": alert["labels"].get("alertname"),
                           "severity": alert["labels"].get("severity"),
                           "starts_at": alert.get("startsAt"), "ends_at": alert.get("endsAt")})
    return events


def record_webhooks(skip, first, severity, timeline):
    """Notes the first time each (alert, status) pair reached the webhook after the drill began."""
    for ev in webhook_events()[skip:]:
        key = (ev["alertname"], ev["status"])
        severity[ev["alertname"]] = ev["severity"]
        if key not in first:
            first[key] = ev["received_at"]
            timeline.append({"t": ev["received_at"],
                             "event": f"webhook: {ev['alertname']} {ev['status']} ({ev['severity']})"})


def wait_for_history(state):
    while True:
        have = now() - state["started_at"]
        if have >= MIN_HISTORY_S:
            return round(have)
        wait = MIN_HISTORY_S - have
        print(f"lab has {have / 60:.0f} min of history; waiting {wait / 60:.0f} min more")
        time.sleep(min(wait, 300))


def baseline():
    return {
        "hot_events_per_s_10m": lab.prom_query('sum(rate(freshness_slo_events_total{lane="hot"}[10m]))'),
        "late_ratio_1h": lab.prom_query("freshness:slo_errors:ratio_rate1h"),
        "late_ratio_6h": lab.prom_query("freshness:slo_errors:ratio_rate6h"),
        "stale_ratio_1h": lab.prom_query("freshness:stale_hits:ratio_rate1h"),
        "firing": [a["labels"]["alertname"] for a in active_alerts() if a["state"] == "firing"],
    }


def active_alerts():
    return bench.http_json(f"{lab.PROMETHEUS}/api/v1/alerts")["data"]["alerts"]


def opensearch_up():
    try:
        bench.http_json(f"{OPENSEARCH}/_cluster/health")
        return True
    except (urllib.error.URLError, ConnectionError, OSError):
        return False


def set_refresh(value):
    req = urllib.request.Request(
        f"{OPENSEARCH}/products/_settings", method="PUT",
        data=json.dumps({"index": {"refresh_interval": value}}).encode(),
        headers={"Content-Type": "application/json"})
    urllib.request.urlopen(req, timeout=30).read()


class Flood:
    """A second churn simulator that only resends catalog documents, as fast as FLOOD_RATE."""

    name = "flood"
    description = f"bulk-lane flood at {FLOOD_RATE:.0f} docs/s into catalog-bulk"

    def __init__(self, state):
        self.state = state
        self.proc = None

    def inject(self):
        cfg = self.state["config"]
        self.proc = lab.start_java("churn-simulator", {
            "strategy": cfg["strategy"], "kafka-bootstrap": cfg["kafka_bootstrap"],
            "catalog-path": cfg["catalog_path"], "limit": cfg["products"],
            "hot-rate": 0.01, "bulk-rate": FLOOD_RATE, "seed": 99, "duration": "2h",
            "output": lab.LAB / "flood.json"}, cfg, extra=["--server.port=0"], traced=False,
            log_name="flood")

    def mitigate(self):
        lab.stop_pid(self.proc.pid)
        return "stopped the flood producer; the backlog it left in catalog-bulk still drains"

    def cleanup(self):
        if self.proc:
            lab.stop_pid(self.proc.pid)


class BadConfig:
    name = "bad-config"
    description = "refresh_interval set to -1 on the live products index"

    def __init__(self, state):
        self.state = state

    def inject(self):
        set_refresh("-1")

    def mitigate(self):
        set_refresh(self.state["config"]["refresh_interval"])
        return f"restored refresh_interval={self.state['config']['refresh_interval']}"

    def cleanup(self):
        set_refresh(self.state["config"]["refresh_interval"])


class Restart:
    name = "restart"
    description = f"docker restart {OPENSEARCH_CONTAINER} (single node: every shard goes away)"
    self_healing = True

    def __init__(self, state):
        self.state = state

    def inject(self):
        subprocess.run(["docker", "restart", OPENSEARCH_CONTAINER], check=True,
                       capture_output=True)

    def mitigate(self):
        return None

    def cleanup(self):
        pass


DRILLS = {d.name: d for d in (Flood, BadConfig, Restart)}


def slow_traces(start, end, threshold_ms, limit=3):
    """A few searchable spans slower than the SLO threshold from the drill window, with their hops.

    Tempo's time-ranged search can miss traces still held by the ingester, so this searches
    without a range and keeps traces that started inside the window.
    """
    q = '{ name = "searchable" && duration > %dms }' % threshold_ms
    params = urllib.parse.urlencode({"q": q, "limit": 200})
    try:
        found = bench.http_json(f"{TEMPO}/api/search?{params}").get("traces", [])
    except (urllib.error.URLError, OSError) as e:
        return {"error": str(e)}
    inside = [t for t in found if start <= int(t["startTimeUnixNano"]) / 1e9 <= end]
    inside.sort(key=lambda t: int(t["startTimeUnixNano"]))
    # Spread the picks over the window: first, middle and last slow change.
    picks = [inside[i] for i in sorted({0, len(inside) // 2, len(inside) - 1})] if inside else []
    return {"slow_traces_found": len(inside), "examples": [trace_hops(t["traceID"]) for t in picks[:limit]]}


def trace_hops(trace_id):
    data = bench.http_json(f"{TEMPO}/api/traces/{trace_id}")
    spans = []
    for batch in data.get("batches", data.get("resourceSpans", [])):
        service = next((a["value"].get("stringValue") for a in batch["resource"]["attributes"]
                        if a["key"] == "service.name"), None)
        for scope in batch.get("scopeSpans", batch.get("instrumentationLibrarySpans", [])):
            for s in scope["spans"]:
                spans.append({"service": service, "name": s["name"],
                              "start_ms": int(s["startTimeUnixNano"]) / 1e6,
                              "end_ms": int(s["endTimeUnixNano"]) / 1e6})
    if not spans:
        return {"trace_id": trace_id, "spans": []}
    t0 = min(s["start_ms"] for s in spans)
    hops = sorted(({"service": s["service"], "name": s["name"],
                    "start_ms": round(s["start_ms"] - t0), "end_ms": round(s["end_ms"] - t0)}
                   for s in spans), key=lambda s: (s["start_ms"], s["end_ms"]))
    return {"trace_id": trace_id, "spans": hops}


def run(name):
    state = lab.read_state()
    cfg = state["config"]
    drill = DRILLS[name](state)
    history_s = wait_for_history(state)
    before = baseline()
    if before["firing"]:
        sys.exit(f"alerts already firing before the drill: {before['firing']}")
    counters0 = slo_counters()
    seen_events = len(webhook_events())
    print(f"[{name}] injecting: {drill.description}")
    t0 = now()
    drill.inject()
    t_inject_done = now()
    timeline = [{"t": t0, "event": f"inject: {drill.description}"}]
    first = {}
    severity = {}
    t_mitigate = None
    opensearch_back = None
    last_late, last_late_t = counters0["late"], None
    peak_late_rate = 0.0
    try:
        while True:
            time.sleep(TICK_S)
            t = now()
            try:
                c = slo_counters()
            except (urllib.error.URLError, OSError):
                continue
            if c["late"] > last_late:
                peak_late_rate = max(peak_late_rate, (c["late"] - last_late) / TICK_S)
                last_late, last_late_t = c["late"], t
            record_webhooks(seen_events, first, severity, timeline)
            if getattr(drill, "self_healing", False) and opensearch_back is None and opensearch_up():
                opensearch_back = t
                timeline.append({"t": t, "event": "OpenSearch answering again"})
            paged = any(st == "firing" and severity[n] == "page" for n, st in first)
            if t_mitigate is None and not getattr(drill, "self_healing", False) and (paged or t - t0 > MAX_HOLD_S):
                what = drill.mitigate()
                t_mitigate = now()
                timeline.append({"t": t_mitigate, "event": f"mitigate: {what}" + ("" if paged else " (no page after MAX_HOLD_S)")})
                print(f"[{name}] mitigated at +{t_mitigate - t0:.0f}s: {what}")
            recovery_start = t_mitigate if t_mitigate else (opensearch_back if getattr(drill, "self_healing", False) else None)
            if recovery_start and t - max(recovery_start, last_late_t or recovery_start) >= LATE_QUIET_S:
                break
    finally:
        if t_mitigate is None:
            drill.cleanup()
    recovered_at = max(last_late_t or t0, t_mitigate or opensearch_back or t0)
    timeline.append({"t": recovered_at, "event": "last late hot change (SLI recovered)"})
    counters1 = slo_counters()
    print(f"[{name}] recovered; waiting up to {RESOLVE_WAIT_S}s for alerts to resolve")
    firing_names = {k[0] for k in first if k[1] == "firing"}
    deadline = now() + RESOLVE_WAIT_S
    while firing_names and now() < deadline:
        record_webhooks(seen_events, first, severity, timeline)
        if all((n, "resolved") in first for n in firing_names):
            break
        time.sleep(5)

    late = counters1["late"] - counters0["late"]
    within = counters1["within"] - counters0["within"]
    rate = before["hot_events_per_s_10m"] or 0
    budget_events = (1 - SLO_TARGET) * rate * BUDGET_WINDOW_S
    pages = [v for (n, s), v in first.items() if s == "firing" and severity[n] == "page"]
    anything = [v for (n, s), v in first.items() if s == "firing"]
    result = {
        "drill": name,
        "description": drill.description,
        "recorded_at": iso(t0),
        "commit": bench.git_sha(),
        "lab_config": cfg,
        "history_before_drill_s": history_s,
        "baseline": before,
        "injected_at": iso(t0),
        "inject_call_s": round(t_inject_done - t0, 1),
        "time_to_page_s": round(min(pages) - t0, 1) if pages else None,
        "time_to_first_alert_s": round(min(anything) - t0, 1) if anything else None,
        "mitigated_after_s": round(t_mitigate - t0, 1) if t_mitigate else None,
        "opensearch_back_after_s": round(opensearch_back - t0, 1) if opensearch_back else None,
        "recovery_s": round(recovered_at - (t_mitigate or opensearch_back or t0), 1),
        "sli_recovered_after_s": round(recovered_at - t0, 1),
        "late_changes": int(late),
        "within_changes": int(within),
        "peak_late_per_s": round(peak_late_rate, 1),
        "budget_28d_events": round(budget_events),
        "budget_consumed_pct": round(100 * late / budget_events, 2) if budget_events else None,
        "alerts": [{"alertname": n, "status": s, "after_s": round(v - t0, 1)} for (n, s), v in sorted(first.items(), key=lambda kv: kv[1])],
        "timeline": [{"after_s": round(e["t"] - t0, 1), "at": iso(e["t"]), "event": e["event"]} for e in sorted(timeline, key=lambda e: e["t"])],
        "slow_traces": slow_traces(t0, recovered_at, cfg["slo_threshold_ms"]),
    }
    out_dir = bench.ROOT / "results" / "drills"
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"{name}-{dt.datetime.fromtimestamp(t0).strftime('%Y%m%d-%H%M%S')}.json"
    out.write_text(json.dumps(result, indent=2) + "\n")
    print(f"[{name}] page after {result['time_to_page_s']}s, recovery {result['recovery_s']}s, "
          f"{result['late_changes']} late changes = {result['budget_consumed_pct']}% of the 28-day budget; wrote {out}")


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in DRILLS:
        sys.exit(f"usage: drill.py {{{'|'.join(DRILLS)}}}")
    run(sys.argv[1])


if __name__ == "__main__":
    main()
