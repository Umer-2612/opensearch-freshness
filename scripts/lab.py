"""Run the pipeline as a long-lived service for the SLO lab.

    python3 scripts/lab.py up       # stack + alerting + tracing, catalog load, then churn forever
    python3 scripts/lab.py status   # processes, uptime and the current SLIs
    python3 scripts/lab.py down     # stop everything and drop all data

The lab is the push-full strategy at the default 1s refresh with the benchmark's default
workload (200 hot changes/s, 800 bulk docs/s, 30 queries/s), running until stopped instead of
for two minutes. Every Java app runs with the OpenTelemetry Java agent. State lives in .lab/.

Standard library only; shares helpers with bench.py.
"""

import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import bench

ROOT = bench.ROOT
LAB = ROOT / ".lab"
STATE = LAB / "state.json"
LOGS = LAB / "logs"
AGENT = LAB / "opentelemetry-javaagent.jar"
AGENT_VERSION = "2.33.1"
AGENT_URL = (
    "https://github.com/open-telemetry/opentelemetry-java-instrumentation/releases/download/"
    f"v{AGENT_VERSION}/opentelemetry-javaagent.jar"
)
# From the release's checksums.txt.
AGENT_SHA256 = "e43a270df53c6f423e0ab157be9c27ccc01d5dc3232e162fe54777573db2f149"
PROMETHEUS = "http://localhost:9090"
SERVICE_DURATION = "24h"
STRATEGY = "push-full"


def settings():
    return {
        "strategy": STRATEGY,
        "refresh_interval": bench.env("REFRESH", "1s"),
        "products": int(bench.env("PRODUCTS", "50000")),
        "hot_rate": float(bench.env("HOT_RATE", "200")),
        "bulk_rate": float(bench.env("BULK_RATE", "800")),
        "query_qps": int(bench.env("QPS", "30")),
        "slo_threshold_ms": int(bench.env("SLO_THRESHOLD_MS", "3000")),
        "trace_ratio": float(bench.env("TRACE_RATIO", "0.05")),
        "opensearch_url": "http://localhost:9200",
        "kafka_bootstrap": "localhost:9092",
        "catalog_path": str(ROOT / "data" / "products.jsonl"),
    }


def compose(*args):
    subprocess.run(["docker", "compose", "--profile", "ops", *args], cwd=ROOT, check=True)


def other_heavy_workloads():
    """Names of things that must not share the Docker VM with the lab."""
    names = subprocess.run(["docker", "ps", "--format", "{{.Names}}"], capture_output=True,
                           text=True, check=True).stdout.split()
    busy = [n for n in names if n.startswith("ebb")]
    bench_runs = subprocess.run(["pgrep", "-f", "scripts/bench.py"], capture_output=True, text=True)
    if bench_runs.stdout.strip():
        busy.append("bench.py")
    if not STATE.exists() and any(n.startswith("freshness-opensearch") for n in names):
        busy.append("freshness stack without lab state (a benchmark?)")
    return busy


def ensure_agent():
    if AGENT.exists() and sha256(AGENT) == AGENT_SHA256:
        return
    LAB.mkdir(exist_ok=True)
    tmp = AGENT.with_suffix(".part")
    print(f"downloading OpenTelemetry Java agent {AGENT_VERSION}")
    urllib.request.urlretrieve(AGENT_URL, tmp)
    if sha256(tmp) != AGENT_SHA256:
        tmp.unlink()
        sys.exit("agent checksum mismatch; refusing to use it")
    tmp.replace(AGENT)


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def otel_env(service, ratio):
    return {
        **os.environ,
        "OTEL_SERVICE_NAME": service,
        "OTEL_TRACES_EXPORTER": "otlp",
        "OTEL_METRICS_EXPORTER": "none",
        "OTEL_LOGS_EXPORTER": "none",
        "OTEL_EXPORTER_OTLP_ENDPOINT": "http://localhost:4318",
        "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
        # Head sampling at the producer; every later hop follows the producer's decision.
        "OTEL_TRACES_SAMPLER": "parentbased_traceidratio",
        "OTEL_TRACES_SAMPLER_ARG": str(ratio),
    }


def start_java(module, props, cfg, extra=(), traced=True, log_name=None):
    args = ["java", f"-Xmx{bench.APP_HEAP}"]
    if traced:
        args.append(f"-javaagent:{AGENT}")
    args += ["-jar", bench.jar(module)] + [f"--freshness.{k}={v}" for k, v in props.items()]
    args += list(extra)
    LOGS.mkdir(parents=True, exist_ok=True)
    log = open(LOGS / f"{log_name or module}.log", "w")
    env = otel_env(module, cfg["trace_ratio"]) if traced else os.environ
    return subprocess.Popen(args, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, env=env,
                            start_new_session=True)


def run_java(module, props, cfg):
    proc = start_java(module, props, cfg)
    if proc.wait() != 0:
        sys.exit(f"{module} failed, see {LOGS / (module + '.log')}")


def wait_settled(url, checks=5, timeout_s=180):
    """Waits for several healthy answers in a row. Right after the compose healthcheck passes,
    OpenSearch can still reset connections while plugins finish starting."""
    deadline = time.time() + timeout_s
    ok = 0
    while ok < checks:
        if time.time() > deadline:
            sys.exit(f"{url} did not settle within {timeout_s}s")
        try:
            bench.http_json(f"{url}/_cluster/health?wait_for_status=yellow&timeout=5s")
            ok += 1
        except (urllib.error.URLError, ConnectionError, OSError):
            ok = 0
        time.sleep(1)


def write_state(state):
    STATE.write_text(json.dumps(state, indent=2) + "\n")


def read_state():
    if not STATE.exists():
        sys.exit("the lab is not running; start it with `make lab-up`")
    return json.loads(STATE.read_text())


def up():
    busy = other_heavy_workloads()
    if busy:
        sys.exit(f"another heavy workload is running ({', '.join(busy)}); wait for it to finish")
    if STATE.exists():
        sys.exit("the lab is already running; `make lab-down` first")
    cfg = settings()
    LAB.mkdir(exist_ok=True)
    (LAB / "alerts.jsonl").unlink(missing_ok=True)
    ensure_agent()
    subprocess.run(["./gradlew", "bootJar", "-q"], cwd=ROOT, check=True)
    compose("up", "-d", "--build", "--wait")
    wait_settled(cfg["opensearch_url"])
    common = {"strategy": cfg["strategy"], "kafka-bootstrap": cfg["kafka_bootstrap"]}
    loader = {**common, "limit": cfg["products"], "catalog-path": cfg["catalog_path"],
              "refresh-interval": cfg["refresh_interval"], "replication": "SEGMENT",
              "opensearch-url": cfg["opensearch_url"]}
    run_java("catalog-loader", {**loader, "reset": "true", "load": "false"}, cfg)
    pids = {"push-indexer": start_java("push-indexer", {**common, "opensearch-url": cfg["opensearch_url"]}, cfg).pid}
    print(f"loading {cfg['products']} products")
    run_java("catalog-loader", {**loader, "reset": "false"}, cfg)
    bench.wait_loaded(cfg)
    pids["freshness-prober"] = start_java("freshness-prober", {
        **common, "opensearch-url": cfg["opensearch_url"], "duration": SERVICE_DURATION,
        "output": LAB / "probe.json", "max-pending": 6000,
        "slo-threshold-ms": cfg["slo_threshold_ms"]}, cfg).pid
    time.sleep(3)
    pids["churn-simulator"] = start_java("churn-simulator", {
        **common, "catalog-path": cfg["catalog_path"], "limit": cfg["products"],
        "hot-rate": cfg["hot_rate"], "bulk-rate": cfg["bulk_rate"],
        "duration": SERVICE_DURATION, "output": LAB / "churn.json"}, cfg).pid
    if cfg["query_qps"] > 0 and shutil.which("k6"):
        k6 = subprocess.Popen(
            ["k6", "run", "--quiet", "-e", f"STRATEGY={cfg['strategy']}", "-e", f"QPS={cfg['query_qps']}",
             "-e", f"DURATION={SERVICE_DURATION}", "-e", f"OPENSEARCH_URL={cfg['opensearch_url']}",
             str(ROOT / "load" / "query.js")],
            cwd=ROOT, stdout=open(LOGS / "k6.log", "w"), stderr=subprocess.STDOUT,
            start_new_session=True)
        pids["k6"] = k6.pid
    write_state({"started_at": time.time(), "config": cfg, "pids": pids,
                 "commit": bench.git_sha(), "hardware": bench.hardware()})
    print("lab running: Grafana http://localhost:3000 (dashboard 'Freshness SLOs'), "
          "Prometheus http://localhost:9090, Alertmanager http://localhost:9093")


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def stop_pid(pid, timeout_s=20):
    if not alive(pid):
        return
    try:
        os.killpg(pid, signal.SIGTERM)
    except OSError:
        os.kill(pid, signal.SIGTERM)
    deadline = time.time() + timeout_s
    while alive(pid) and time.time() < deadline:
        time.sleep(0.5)
    if alive(pid):
        os.killpg(pid, signal.SIGKILL)


def down():
    if STATE.exists():
        for pid in read_state()["pids"].values():
            stop_pid(pid)
        STATE.unlink()
    compose("down", "-v")


def prom_query(expr, at=None):
    """Instant query; returns the first sample's value, or None when the result is empty."""
    params = {"query": expr}
    if at is not None:
        params["time"] = f"{at:.3f}"
    url = f"{PROMETHEUS}/api/v1/query?{urllib.parse.urlencode(params)}"
    result = bench.http_json(url)["data"]["result"]
    if not result:
        return None
    value = float(result[0]["value"][1])
    return None if value != value else value  # NaN when a ratio has no events


def status():
    state = read_state()
    print(f"up for {(time.time() - state['started_at']) / 60:.1f} min, "
          f"SLO threshold {state['config']['slo_threshold_ms']} ms")
    for name, pid in state["pids"].items():
        print(f"  {name:18} pid {pid:>7} {'running' if alive(pid) else 'STOPPED'}")
    for label, expr in (("late ratio 5m", "freshness:slo_errors:ratio_rate5m"),
                        ("late ratio 1h", "freshness:slo_errors:ratio_rate1h"),
                        ("stale ratio 5m", "freshness:stale_hits:ratio_rate5m")):
        try:
            v = prom_query(expr)
        except (urllib.error.URLError, KeyError):
            v = None
        print(f"  {label:15} {'n/a' if v is None else f'{v:.4%}'}")


def main():
    commands = {"up": up, "down": down, "status": status}
    if len(sys.argv) != 2 or sys.argv[1] not in commands:
        sys.exit(f"usage: lab.py {{{'|'.join(commands)}}}")
    commands[sys.argv[1]]()


if __name__ == "__main__":
    main()
