# 6. Freshness SLOs: 99% of hot changes searchable within 3 s, at most 35% stale hits

Status: accepted

## Context

The SLO lab (`make lab-up`) runs the `push-full` strategy at the default `1s` refresh with the
benchmark's default workload: 50,000 ESCI products, 200 hot changes/s, 800 bulk docs/s and 30
queries/s, until stopped. The freshness prober is the only source of truth for freshness: it
samples hot changes from Kafka and searches until each is visible
([ADR 1](0001-measure-visibility-through-search.md)).

The SLOs need a threshold picked from measured data, and an SLI that keeps reporting during a
stall, when nothing becomes visible.

## Decision

### SLI 1: hot-lane freshness

- Event: a hot-lane change the prober samples (20% of hot changes; a product that already has a
  change pending is not sampled again until that one resolves). In the lab this is about 34
  events a second.
- Good: search returns the change (same or newer version) within 3,000 ms of the `event_ts` the
  producer stamped on it.
- Late: everything else. A change is counted late the moment it has waited 3,000 ms, not when it
  finally resolves, so a stall shows up in the SLI within seconds instead of at the 120 s probe
  timeout. Each change counts once.
- Metric: `freshness_slo_events_total{lane="hot",outcome="within"|"late"}`.

**SLO: 99% of sampled hot changes are good, over a rolling 28 days.** Error budget: 1%.

### SLI 2: stale hits

- Event: a probe search hit for a recently changed hot product (25 products every 200 ms).
- Bad: the hit's version is older than the newest version the prober had already seen on Kafka.
- Metrics: `freshness_stale_checked_total`, `freshness_stale_hits_total`.

**SLO: at most 35% of checked hits are stale, over a rolling 28 days.**

### Why 3 s and 99%

The prober's histogram has exact buckets at each candidate threshold, so
`scripts/slo_calibrate.py` reads the share of hot changes slower than each one. A 21-minute
calibration run of the lab on 2026-11-30 (41,636 resolved hot changes,
`results/slo/calibration-20261130.txt`):

| Threshold | Late share, whole run | Worst 5-minute window | 5-minute windows over 1% |
|---|---|---|---|
| 1,000 ms | 22.354% | 28.442% | 4 of 4 |
| 1,500 ms | 4.277% | 8.209% | 4 of 4 |
| 2,000 ms | 1.506% | 4.079% | 2 of 4 |
| 2,500 ms | 0.634% | 2.080% | 1 of 4 |
| 3,000 ms | 0.229% | 0.969% | 0 of 4 |
| 4,000 ms | 0.000% | 0.000% | 0 of 4 |

- At 2,500 ms the healthy service spends budget at 0.63x, leaving about a third of the budget for
  incidents, and one 5-minute window in four was already over 1%.
- At 3,000 ms the healthy service spends it at 0.23x and no 5-minute window went over 1%.
- 4,000 ms had no late changes at all in this run, but the benchmark's repeated `push-full / 1s`
  runs (README) had hot p99 of 1,498, 1,548 and 3,437 ms, and the single run 3,389 ms, so runs
  where 1% of changes take 3.4 s or more do happen. That rules out 99.9% at 4 s on this data. A
  4 s threshold at 99% would also let refresh get four times slower before any change counts.

So the threshold is 3,000 ms and the target 99%: three refresh intervals, inside what the
benchmark has measured for this config, with room in the budget for incidents.

### Why 35% stale hits

At a `1s` refresh, about a quarter of hits on hot products are stale in normal operation: 25.59%
in the calibration run, 22.0% to 25.8% in the repeated benchmark runs, and up to 29.0% in the
single `1s` runs. A 30% budget would leave the healthy service burning at 0.85x. 35% puts it at
0.73x and still flags a service where a third of hot prices are behind.

### Alerts

Multi-window, multi-burn-rate alerts in the shape of the Google SRE workbook (chapter 5), written
by hand in `docker/prometheus/rules/freshness-slo.yml`, with recording rules for every window:

| Alert | Severity | Long window | Short window | Burn rate | Budget spent when it fires |
|---|---|---|---|---|---|
| FreshnessBudgetBurnFast | page | 1h | 5m | 14.4x | 2% |
| FreshnessBudgetBurnFast | page | 6h | 30m | 6x | 5% |
| FreshnessBudgetBurnSlow | ticket | 1d | 2h | 3x | 10% |
| FreshnessBudgetBurnSlow | ticket | 3d | 6h | 1x | 10% |
| StaleHitBudgetBurnFast | page | 1h | 5m | 2x (70% stale) | |
| StaleHitBudgetBurnSlow | ticket | 6h | 30m | 1.5x (52.5% stale) | |
| FreshnessSLINoData | ticket | no hot SLO events for 2 m | | | |

- With a 1% budget, 14.4x means 14.4% of changes late over the hour. A full stall after an hour
  of healthy traffic pages after about 8.6 minutes through the 1h/5m pair. That is slow for a
  total outage and is the price of a 99% target; the drills measure what it is in practice.
- The stale-hit budget is so large that the highest possible burn rate is 1 / 0.35 = 2.9x, so
  the workbook's 14.4x and 6x factors can never fire. The stale-hit alerts use 2x and 1.5x
  instead.
- `FreshnessSLINoData` covers the case where the ratios are empty (the prober is down) and no
  burn alert can fire.
- `promtool test rules` (`make rules-test`, and in CI) covers healthy traffic, a full stall,
  the page clearing after recovery, a slow burn that tickets without paging, stale hits and
  missing data.

## Consequences

- The SLI covers sampled changes on one product per pending slot. The hottest products change
  faster than they resolve, so most of their changes are not sampled; the SLI is closer to "a
  typical product's next change" than to "every change".
- Prometheus computes a rate over whatever data it has, so in a lab that has run for one hour
  the 6h and 1d windows behave like 1h windows. Alerts fire sooner than they would on a service
  with weeks of history. The drill reports record how much history each drill had.
- The thresholds come from 21 minutes of one laptop run and the README's benchmark runs. They
  should be revisited after longer runs.
