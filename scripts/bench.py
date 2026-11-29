"""Run one benchmark: set up a strategy, load the catalog, apply churn and query load, record.

Standard library only. Configuration comes from environment variables so that
`make bench STRATEGY=pull-lanes REFRESH=200ms` works without extra flags.
"""

import datetime as dt
import json
import os
import platform
import shutil
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
STRATEGIES = ("push-full", "push-partial", "pull-full", "pull-lanes")
LOAD_TIMEOUT_S = 900
PROBE_GRACE_S = 15
# The four Java apps run on the host next to the Docker VM. Small heaps keep a 16 GB laptop out of
# swap, which otherwise stalls the VM and ruins the run.
APP_HEAP = os.environ.get("APP_HEAP", "384m")
# A churn phase that overruns its duration by this factor means the host stalled.
STALL_FACTOR = 1.25


def env(name, default):
    return os.environ.get(name, default)


def config():
    strategy = env("STRATEGY", "push-full").lower().replace("_", "-")
    if strategy not in STRATEGIES:
        sys.exit(f"STRATEGY must be one of {', '.join(STRATEGIES)}, got {strategy!r}")
    replication = env("REPLICATION", "SEGMENT").upper()
    if replication not in ("SEGMENT", "DOCUMENT"):
        sys.exit("REPLICATION must be SEGMENT or DOCUMENT")
    cfg = {
        "strategy": strategy,
        "refresh_interval": env("REFRESH", "1s"),
        "replication": replication,
        "products": int(env("PRODUCTS", "50000")),
        "hot_rate": float(env("HOT_RATE", "200")),
        "bulk_rate": float(env("BULK_RATE", "800")),
        "zipf_exponent": float(env("ZIPF", "1.0")),
        "duration_s": int(env("DURATION", "120")),
        "query_qps": int(env("QPS", "30")),
        "probe_poll_ms": int(env("PROBE_POLL_MS", "25")),
        "opensearch_url": env("OPENSEARCH_URL", "http://localhost:9200"),
        "kafka_bootstrap": env("KAFKA_BOOTSTRAP", "localhost:9092"),
        "kafka_bootstrap_for_opensearch": env("KAFKA_FOR_OPENSEARCH", "kafka:29092"),
        "catalog_path": env("CATALOG", str(ROOT / "data" / "products.jsonl")),
    }
    for key in ("products", "duration_s", "probe_poll_ms"):
        if cfg[key] <= 0:
            sys.exit(f"{key} must be positive")
    if cfg["hot_rate"] <= 0 or cfg["bulk_rate"] < 0 or cfg["query_qps"] < 0:
        sys.exit("HOT_RATE must be positive; BULK_RATE and QPS must not be negative")
    return cfg


def http_json(url, method="GET", body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read() or b"{}")


def wait_for(url, timeout_s=180):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            return http_json(url)
        except (urllib.error.URLError, ConnectionError):
            time.sleep(2)
    sys.exit(f"{url} did not answer within {timeout_s}s; is `make up` running?")


def jar(module):
    path = ROOT / module / "build" / "libs" / f"{module}-0.1.0.jar"
    if not path.exists():
        sys.exit(f"{path} missing; run `make jars` first")
    return str(path)


def java(module, props, log_path):
    args = ["java", f"-Xmx{APP_HEAP}", "-jar", jar(module)] + [f"--freshness.{k}={v}" for k, v in props.items()]
    log = open(log_path, "w")
    return subprocess.Popen(args, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)


def run_java(module, props, log_path):
    proc = java(module, props, log_path)
    if proc.wait() != 0:
        sys.exit(f"{module} failed, see {log_path}")


def doc_count(cfg, index="products"):
    try:
        return http_json(f"{cfg['opensearch_url']}/{index}/_count")["count"]
    except urllib.error.HTTPError:
        return 0


def wait_loaded(cfg):
    deadline = time.time() + LOAD_TIMEOUT_S
    start = time.time()
    while time.time() < deadline:
        n = doc_count(cfg)
        if n >= cfg["products"]:
            return round(time.time() - start, 1)
        time.sleep(1)
    sys.exit(f"catalog load did not finish in {LOAD_TIMEOUT_S}s ({doc_count(cfg)} docs)")


def snapshot(cfg):
    base = cfg["opensearch_url"]
    nodes = http_json(f"{base}/_nodes/stats/process,indices,jvm")
    node = next(iter(nodes["nodes"].values()))
    idx = node["indices"]
    shards = http_json(f"{base}/_nodes/stats/indices?level=shards&filter_path=**.polling_ingest_stats")
    polling = {}
    processed = 0
    for n in shards.get("nodes", {}).values():
        for index, shard_list in n.get("indices", {}).get("shards", {}).items():
            for shard in shard_list:
                for sid, stats in shard.items():
                    stats = stats.get("polling_ingest_stats") or {}
                    polling[f"{index}[{sid}]"] = stats
                    processed += stats.get("message_processor_stats", {}).get("total_processed_count", 0)
    segs = http_json(f"{base}/products_read/_stats/segments,merge,refresh,indexing")
    return {
        "ts": time.time(),
        "process_cpu_ms": node["process"]["cpu"]["total_in_millis"],
        "indexing_total": idx["indexing"]["index_total"],
        "indexing_time_ms": idx["indexing"]["index_time_in_millis"],
        "merges_total": idx["merges"]["total"],
        "merges_bytes": idx["merges"]["total_size_in_bytes"],
        "merges_time_ms": idx["merges"]["total_time_in_millis"],
        "refresh_total": idx["refresh"]["total"],
        "query_total": idx["search"]["query_total"],
        "segment_count": segs["_all"]["total"]["segments"]["count"],
        "doc_count": segs["_all"]["total"].get("docs", {}).get("count"),
        "polling_processed": processed,
        "polling_ingest_stats": polling,
    }


def deltas(before, after):
    keys = ("process_cpu_ms", "indexing_total", "indexing_time_ms", "merges_total",
            "merges_bytes", "merges_time_ms", "refresh_total", "query_total", "polling_processed")
    out = {k: after[k] - before[k] for k in keys}
    out["window_s"] = round(after["ts"] - before["ts"], 1)
    out["cpu_cores_avg"] = round(out["process_cpu_ms"] / 1000 / out["window_s"], 2)
    # Pull-based ingestion does not count toward indexing.index_total, so add both sources.
    out["docs_written"] = out["indexing_total"] + out["polling_processed"]
    out["segment_count_end"] = after["segment_count"]
    out["polling_ingest_stats_end"] = after["polling_ingest_stats"]
    return out


def hardware():
    info = {"machine": platform.machine(), "os": f"{platform.system()} {platform.release()}"}
    if platform.system() == "Darwin":
        info["cpu"] = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True).stdout.strip()
        mem = subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True).stdout.strip()
        info["host_memory_gb"] = round(int(mem) / 2**30, 1) if mem.isdigit() else None
    else:
        try:
            cpu = [l for l in Path("/proc/cpuinfo").read_text().splitlines() if l.startswith("model name")]
            info["cpu"] = cpu[0].split(":", 1)[1].strip() if cpu else platform.processor()
        except OSError:
            info["cpu"] = platform.processor()
    info["host_cpus"] = os.cpu_count()
    try:
        d = json.loads(subprocess.run(["docker", "info", "--format", "{{json .}}"], capture_output=True, text=True).stdout)
        info["docker_cpus"] = d.get("NCPU")
        info["docker_memory_gb"] = round(d.get("MemTotal", 0) / 2**30, 1)
    except (json.JSONDecodeError, FileNotFoundError):
        pass
    # Other containers share the Docker VM and can add noise; record them rather than hide them.
    names = subprocess.run(["docker", "ps", "--format", "{{.Names}}"], capture_output=True, text=True).stdout.split()
    info["other_containers"] = sorted(n for n in names if not n.startswith("freshness-"))
    return info


def git_sha():
    sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    dirty = subprocess.run(["git", "status", "--porcelain", "--", ".", ":!results"], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    return {"sha": sha or None, "dirty": bool(dirty)}


def k6_cmd(cfg, summary_path):
    script_env = ["-e", f"STRATEGY={cfg['strategy']}", "-e", f"QPS={cfg['query_qps']}",
                  "-e", f"DURATION={cfg['duration_s']}s", "-e", f"OPENSEARCH_URL={cfg['opensearch_url']}"]
    common = ["run", "--quiet", "--summary-trend-stats", "avg,p(50),p(99),max"]
    if shutil.which("k6"):
        return ["k6"] + common + ["--summary-export", str(summary_path)] + script_env + [str(ROOT / "load" / "query.js")]
    return None


def query_stats(path):
    if not path.exists():
        return None
    metrics = json.loads(path.read_text())["metrics"]
    d = metrics["http_req_duration"]
    return {
        "p50_ms": round(d["p(50)"], 2),
        "p99_ms": round(d["p(99)"], 2),
        "max_ms": round(d["max"], 2),
        "requests": metrics["http_reqs"]["count"],
        "failed_rate": metrics.get("http_req_failed", {}).get("value"),
    }


def main():
    cfg = config()
    run_id = env("RUN_ID", f"{dt.datetime.now().strftime('%Y%m%d-%H%M%S')}-{cfg['strategy']}-r{cfg['refresh_interval']}-{cfg['replication'].lower()}")
    results_dir = ROOT / env("RESULTS_DIR", "results")
    raw = results_dir / "raw" / run_id
    raw.mkdir(parents=True, exist_ok=True)
    os_info = wait_for(cfg["opensearch_url"])
    print(f"[{run_id}] OpenSearch {os_info['version']['number']}, strategy {cfg['strategy']}", flush=True)

    indexer = None
    common = {"strategy": cfg["strategy"], "kafka-bootstrap": cfg["kafka_bootstrap"]}
    try:
        if not cfg["strategy"].startswith("pull"):
            # Topics and indices must exist before the indexer subscribes, so reset first.
            run_java("catalog-loader", {**common, "reset": "true", "load": "false", "limit": cfg["products"], "catalog-path": cfg["catalog_path"],
                                        "refresh-interval": cfg["refresh_interval"], "replication": cfg["replication"],
                                        "opensearch-url": cfg["opensearch_url"],
                                        "kafka-bootstrap-for-opensearch": cfg["kafka_bootstrap_for_opensearch"]},
                     raw / "reset.log")
            indexer = java("push-indexer", {**common, "opensearch-url": cfg["opensearch_url"]}, raw / "push-indexer.log")
            reset = "false"
        else:
            reset = "true"
        print(f"[{run_id}] loading {cfg['products']} products")
        run_java("catalog-loader", {**common, "reset": reset, "limit": cfg["products"], "catalog-path": cfg["catalog_path"],
                                    "refresh-interval": cfg["refresh_interval"], "replication": cfg["replication"],
                                    "opensearch-url": cfg["opensearch_url"],
                                    "kafka-bootstrap-for-opensearch": cfg["kafka_bootstrap_for_opensearch"]},
                 raw / "loader.log")
        load_s = wait_loaded(cfg)
        print(f"[{run_id}] catalog searchable after {load_s}s, settling")
        time.sleep(5)

        before = snapshot(cfg)
        prober = java("freshness-prober", {**common, "opensearch-url": cfg["opensearch_url"],
                                           "duration": f"{cfg['duration_s'] + PROBE_GRACE_S}s",
                                           "poll-interval-ms": cfg["probe_poll_ms"],
                                           "output": raw / "probe.json"}, raw / "prober.log")
        time.sleep(3)  # let the probe attach to the topics before the first change
        churn = java("churn-simulator", {**common, "catalog-path": cfg["catalog_path"], "limit": cfg["products"],
                                         "hot-rate": cfg["hot_rate"], "bulk-rate": cfg["bulk_rate"],
                                         "zipf-exponent": cfg["zipf_exponent"], "duration": f"{cfg['duration_s']}s",
                                         "output": raw / "churn.json"}, raw / "churn.log")
        k6 = None
        cmd = k6_cmd(cfg, raw / "k6.json") if cfg["query_qps"] > 0 else None
        if cmd:
            k6 = subprocess.Popen(cmd, cwd=ROOT, stdout=open(raw / "k6.log", "w"), stderr=subprocess.STDOUT)
        elif cfg["query_qps"] > 0:
            print("k6 not found; query latency will be recorded as not measured")
        print(f"[{run_id}] churn + queries running for {cfg['duration_s']}s", flush=True)
        churn_start = time.time()
        if churn.wait() != 0:
            sys.exit(f"churn-simulator failed, see {raw}")
        churn_wall_s = round(time.time() - churn_start, 1)
        if churn_wall_s > cfg["duration_s"] * STALL_FACTOR + 10:
            sys.exit(f"churn phase took {churn_wall_s}s for a {cfg['duration_s']}s run; the host stalled, discarding")
        for name, proc in (("k6", k6), ("freshness-prober", prober)):
            if proc and proc.wait() != 0:
                sys.exit(f"{name} failed, see {raw}")
        after = snapshot(cfg)
    finally:
        if indexer:
            indexer.send_signal(signal.SIGTERM)
            try:
                indexer.wait(timeout=30)
            except subprocess.TimeoutExpired:
                indexer.kill()

    probe = json.loads((raw / "probe.json").read_text())
    result = {
        "run_id": run_id,
        "recorded_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "opensearch_version": os_info["version"]["number"],
        "lucene_version": os_info["version"].get("lucene_version"),
        "commit": git_sha(),
        "hardware": hardware(),
        "config": {k: v for k, v in cfg.items() if not k.endswith("url") and "bootstrap" not in k},
        "catalog_load_s": load_s,
        "churn_wall_s": churn_wall_s,
        "app_heap": APP_HEAP,
        "produced": json.loads((raw / "churn.json").read_text()),
        "lag_ms": {"hot": probe["hot"], "bulk": probe["bulk"]},
        "stale_hits": {"checked": probe["staleChecked"], "stale": probe["staleHits"],
                       "missing": probe["staleMissing"], "rate": probe["staleHitRate"]},
        "probe_search_errors": probe["searchErrors"],
        "query": query_stats(raw / "k6.json"),
        "opensearch": deltas(before, after),
    }
    out = results_dir / f"{run_id}.json"
    out.write_text(json.dumps(result, indent=2) + "\n")
    hot = probe["hot"]
    print(f"[{run_id}] hot lag p50={hot['p50']}ms p99={hot['p99']}ms, stale rate={probe['staleHitRate']}, wrote {out}")


if __name__ == "__main__":
    main()
