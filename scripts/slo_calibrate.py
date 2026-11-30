"""Read the lab's lag histogram and report how often hot changes miss each candidate threshold.

    python3 scripts/slo_calibrate.py [skip_minutes]

Uses the prober's exact histogram buckets (0.5 s to 5 s), over the whole lab run after skipping
the first minutes, and over each 5-minute window. The output is what ADR 6 picks the SLO from.
"""

import sys
import time

import lab

CANDIDATES = ("1.0", "1.5", "2.0", "2.5", "3.0", "4.0", "5.0")
WINDOW_S = 300


def above(le, start, end):
    """Share of resolved hot changes slower than `le` seconds between start and end."""
    rng = f"{int(end - start)}s"
    expr = (f'1 - sum(increase(freshness_lag_seconds_bucket{{lane="hot",le="{le}"}}[{rng}]))'
            f' / sum(increase(freshness_lag_seconds_count{{lane="hot"}}[{rng}]))')
    return lab.prom_query(expr, at=end)


def main():
    state = lab.read_state()
    skip = float(sys.argv[1]) if len(sys.argv) > 1 else 5
    start = state["started_at"] + skip * 60
    end = time.time()
    total = lab.prom_query(f'sum(increase(freshness_lag_seconds_count{{lane="hot"}}[{int(end - start)}s]))', at=end)
    stale = lab.prom_query(
        f"sum(increase(freshness_stale_hits_total[{int(end - start)}s])) / "
        f"sum(increase(freshness_stale_checked_total[{int(end - start)}s]))", at=end)
    print(f"window {(end - start) / 60:.0f} min, {total:.0f} resolved hot changes, stale-hit ratio {stale:.2%}")
    windows = []
    t = start + WINDOW_S
    while t <= end:
        windows.append(t)
        t += WINDOW_S
    print("threshold  whole run  worst 5m  5m windows over 1%")
    for le in CANDIDATES:
        per = [above(le, w - WINDOW_S, w) or 0 for w in windows]
        over = sum(1 for p in per if p > 0.01)
        print(f"{float(le) * 1000:>7.0f} ms  {above(le, start, end):>8.3%}  {max(per, default=0):>8.3%}  {over}/{len(per)}")


if __name__ == "__main__":
    main()
