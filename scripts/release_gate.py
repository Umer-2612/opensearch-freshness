"""Release gate: a short canary benchmark for an ingestion config change.

    REFRESH=5s python3 scripts/release_gate.py      # candidate: refresh_interval=5s

The candidate config comes from the same environment variables as bench.py (STRATEGY, REFRESH,
REPLICATION, HOT_RATE, ...). The gate runs one benchmark of GATE_DURATION seconds, reads the
prober's SLO counters for the hot lane, and turns them into a burn rate against the freshness SLO
(99% of hot changes searchable within the prober's SLO threshold). It fails when the canary burns
budget faster than GATE_MAX_BURN (default 10x), or when it saw too few changes to judge.

Exit codes: 0 pass, 1 fail, 2 could not run. See docs/adr/0007-release-gate.md.
"""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SLO_TARGET = 0.99
MIN_EVENTS = 300


def env(name, default):
    return os.environ.get(name, default)


def evaluate(slo, max_burn, min_events=MIN_EVENTS):
    """Pure decision on the prober's hot-lane SLO counts; returns (passed, summary)."""
    within, late = int(slo.get("withinSlo", 0)), int(slo.get("late", 0))
    total = within + late
    if total < min_events:
        return False, {"verdict": "fail", "reason": f"only {total} hot changes measured, need {min_events}",
                       "within": within, "late": late}
    bad = late / total
    burn = bad / (1 - SLO_TARGET)
    passed = burn <= max_burn
    return passed, {
        "verdict": "pass" if passed else "fail",
        "reason": f"burn rate {burn:.2f}x {'<=' if passed else '>'} {max_burn}x",
        "within": within, "late": late, "late_ratio": round(bad, 5), "burn_rate": round(burn, 3),
    }


def main():
    if (ROOT / ".lab" / "state.json").exists():
        print("the SLO lab is running; the gate resets the indices, so stop the lab first")
        return 2
    max_burn = float(env("GATE_MAX_BURN", "10"))
    results_dir = env("GATE_RESULTS_DIR", "gate-results")
    run_id = env("RUN_ID", f"gate-{time.strftime('%Y%m%d-%H%M%S')}")
    bench_env = {**os.environ, "DURATION": env("GATE_DURATION", "120"), "RESULTS_DIR": results_dir,
                 "RUN_ID": run_id}
    print(f"[gate] canary {run_id}: STRATEGY={bench_env.get('STRATEGY', 'push-full')} "
          f"REFRESH={bench_env.get('REFRESH', '1s')} for {bench_env['DURATION']}s, max burn {max_burn}x")
    if subprocess.run([sys.executable, str(ROOT / "scripts" / "bench.py")], env=bench_env).returncode != 0:
        print("[gate] canary benchmark failed to run")
        return 2
    probe = json.loads((ROOT / results_dir / "raw" / run_id / "probe.json").read_text())
    result = json.loads((ROOT / results_dir / f"{run_id}.json").read_text())
    passed, summary = evaluate(probe.get("hotSlo") or {}, max_burn)
    summary.update({"run_id": run_id, "config": result["config"], "max_burn": max_burn,
                    "hot_lag_ms": result["lag_ms"]["hot"]})
    (ROOT / results_dir / f"{run_id}.gate.json").write_text(json.dumps(summary, indent=2) + "\n")
    cfg = result["config"]
    lines = [f"### Release gate: {summary['verdict'].upper()}", "",
             f"Candidate: `{cfg['strategy']}`, refresh `{cfg['refresh_interval']}`, "
             f"{cfg['replication'].lower()} replication, {cfg['duration_s']} s canary.", "",
             f"- {summary['reason']}",
             f"- hot changes within SLO: {summary['within']}, late: {summary['late']}",
             f"- hot lag p50 / p99: {result['lag_ms']['hot']['p50']} / {result['lag_ms']['hot']['p99']} ms"]
    report = "\n".join(lines) + "\n"
    print(report)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(report)
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
