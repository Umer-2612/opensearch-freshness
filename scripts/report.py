"""Render results/*.json into results/REPORT.md and the results block of README.md.

Charts are Mermaid xychart blocks, which GitHub renders without any plotting library.
Only measured values are printed; anything missing is shown as "not measured".
"""

import json
import os
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / os.environ.get("RESULTS_DIR", "results")
README = ROOT / "README.md"
START, END = "<!-- results:start -->", "<!-- results:end -->"
NA = "not measured"


def load(directory=RESULTS):
    runs = []
    for path in sorted(directory.glob("*.json")):
        try:
            runs.append(json.loads(path.read_text()))
        except json.JSONDecodeError as e:
            sys.exit(f"{path} is not valid JSON: {e}")
    return runs


def fmt(value, unit="", digits=0):
    if value is None:
        return NA
    if isinstance(value, float) and digits:
        return f"{value:.{digits}f}{unit}"
    return f"{value:,}{unit}" if isinstance(value, int) else f"{value:.0f}{unit}"


def pct(value):
    return NA if value is None else f"{value * 100:.2f}%"


def label(run):
    c = run["config"]
    return f"{c['strategy']} / {c['refresh_interval']} / {c['replication'].lower()}"


def table(runs):
    head = ("| Run | Hot lag p50 | Hot lag p99 | Bulk lag p99 | Timeouts | Stale-hit rate | "
            "Query p99 | OS CPU (cores) | Merged MB | Segments at end |")
    lines = [head, "|" + "---|" * 10]
    for r in runs:
        hot, bulk, o = r["lag_ms"]["hot"], r["lag_ms"]["bulk"], r["opensearch"]
        q = r.get("query") or {}
        lines.append(
            f"| {label(r)} | {fmt(hot['p50'], ' ms')} | {fmt(hot['p99'], ' ms')} | "
            f"{fmt(bulk['p99'], ' ms')} | {hot['timeouts'] + bulk['timeouts']} | "
            f"{pct(r['stale_hits']['rate'])} | {fmt(q.get('p99_ms'), ' ms', 1)} | "
            f"{o['cpu_cores_avg']:.2f} | {o['merges_bytes'] / 2**20:,.0f} | {o['segment_count_end']} |")
    return "\n".join(lines)


def chart(runs, title, key_fn, y_label):
    points = [(label(r), key_fn(r)) for r in runs]
    points = [(n, v) for n, v in points if v is not None]
    if not points:
        return f"_{title}: {NA}._"
    names = ", ".join(f'"{n}"' for n, _ in points)
    values = ", ".join(str(round(v, 1)) for _, v in points)
    top = max(v for _, v in points) * 1.15 or 1
    return "\n".join([
        "```mermaid",
        "xychart-beta horizontal" if len(points) > 6 else "xychart-beta",
        f'    title "{title}"',
        f"    x-axis [{names}]",
        f'    y-axis "{y_label}" 0 --> {round(top, 1)}',
        f"    bar [{values}]",
        "```",
    ])


def spread(values, render):
    """Median with min-max, or just the value when there is one run."""
    values = [v for v in values if v is not None]
    if not values:
        return NA
    mid = render(statistics.median(values))
    if len(values) == 1:
        return mid
    return f"{mid} ({render(min(values))} to {render(max(values))})"


def repeats_table(runs):
    groups = {}
    for r in runs:
        groups.setdefault(label(r), []).append(r)
    lines = ["| Config | Runs | Hot lag p50 | Hot lag p99 | Stale-hit rate |", "|---|---|---|---|---|"]
    for name, rs in groups.items():
        lines.append(
            f"| {name} | {len(rs)} | {spread([r['lag_ms']['hot']['p50'] for r in rs], lambda v: fmt(round(v), ' ms'))} | "
            f"{spread([r['lag_ms']['hot']['p99'] for r in rs], lambda v: fmt(round(v), ' ms'))} | "
            f"{spread([r['stale_hits']['rate'] for r in rs], pct)} |")
    return "\n".join(lines)


def repeats_body(runs):
    if not runs:
        return ""
    return "\n".join([
        "### Repeated headline runs",
        "",
        f"Measured on:\n\n{environment(runs)}\n",
        "Each config below ran several times in a row with the default workload. Cells show the median, "
        "with the lowest and highest run in brackets. Raw results are in `results/repeats/`.\n",
        repeats_table(runs),
        "",
        "### All configurations, one run each",
        "",
        "",
    ])


def environment(runs):
    seen = []
    for r in runs:
        h = r["hardware"]
        line = (f"OpenSearch {r['opensearch_version']} (Lucene {r.get('lucene_version')}), "
                f"{h.get('cpu')}, {h.get('host_cpus')} host CPUs, {h.get('host_memory_gb', '?')} GB host RAM, "
                f"Docker VM {h.get('docker_cpus')} CPUs / {h.get('docker_memory_gb')} GB")
        if line not in seen:
            seen.append(line)
    shas = sorted({(r["commit"]["sha"] or "unknown")[:7] + (" (dirty)" if r["commit"]["dirty"] else "") for r in runs})
    return "\n".join(f"- {s}" for s in seen) + f"\n- Commits: {', '.join(shas)}"


def body(runs):
    if not runs:
        return "No results yet. Run `make bench` and then `make report`."
    c = runs[0]["config"]
    parts = [
        f"Measured on:\n\n{environment(runs)}\n",
        f"Workload per run: {c['products']:,} ESCI products, {c['hot_rate']:.0f} hot changes/s (Zipf s={c['zipf_exponent']}), "
        f"{c['bulk_rate']:.0f} bulk docs/s, {c['query_qps']} queries/s for {c['duration_s']} s, one shard, zero replicas. "
        "Individual runs may override these; see each JSON file.\n",
        table(runs),
        "",
        chart(runs, "Hot-lane event-to-searchable lag, p99 (ms)", lambda r: r["lag_ms"]["hot"]["p99"], "ms"),
        "",
        chart(runs, "Query latency under write load, p99 (ms)", lambda r: (r.get("query") or {}).get("p99_ms"), "ms"),
        "",
        chart(runs, "OpenSearch CPU during the run (cores)", lambda r: r["opensearch"]["cpu_cores_avg"], "cores"),
    ]
    return "\n".join(parts)


def main():
    runs = load()
    text = repeats_body(load(RESULTS / "repeats")) + body(runs)
    (RESULTS / "REPORT.md").write_text("# Benchmark results\n\nGenerated by `make report` from `results/*.json`.\n\n" + text + "\n")
    # Only the committed results feed the README; smoke runs in CI use their own directory.
    if README.exists() and RESULTS == ROOT / "results":
        readme = README.read_text()
        if START in readme and END in readme:
            pre, rest = readme.split(START, 1)
            _, post = rest.split(END, 1)
            README.write_text(f"{pre}{START}\n{text}\n{END}{post}")
    print(f"rendered {len(runs)} runs into results/REPORT.md")


if __name__ == "__main__":
    main()
