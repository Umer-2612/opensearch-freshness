# 7. Gate ingestion config changes with a canary benchmark script

Status: accepted

## Context

Most freshness incidents in this setup come from configuration: the refresh interval, the
replication type, how the indexer batches, what shares the indexer with the hot lane. A change to
any of them should show, before it ships, whether it keeps hot changes inside the freshness SLO
([ADR 6](0006-freshness-slos.md)).

Two options were on the table:

- An Argo Rollouts `AnalysisTemplate` against Prometheus, on a kind cluster running the pipeline.
  That is how a canary would be gated in production, but the lab has no Kubernetes deployment,
  and adding one means a kind cluster, images for four apps, and Argo Rollouts itself, all on a
  Docker VM that already runs OpenSearch, Kafka and the observability stack in 7.7 GB.
- A script that runs the existing benchmark harness for the candidate config and judges the
  result, usable locally and as a CI job.

## Decision

`scripts/release_gate.py` (also `make gate`). It runs one `scripts/bench.py` canary of
`GATE_DURATION` seconds (default 120) with the candidate settings taken from the same environment
variables as the benchmark, then reads the prober's hot-lane SLO counts (`hotSlo` in the probe
summary: changes within the SLO threshold and late ones). It computes

    burn rate = (late / (late + within)) / (1 - 0.99)

and fails when the burn rate is above `GATE_MAX_BURN` (default 10), or when fewer than 300 hot
changes were measured.

The limit comes from three local canaries of 120 s each on 2026-11-30 (`results/slo/`), the
default workload, and one CI canary:

| Candidate | Hot changes | Late | Burn rate | Hot p50 / p99 | Verdict at 10x |
|---|---|---|---|---|---|
| refresh `1s` (current) | 4,011 | 112 | 2.79x | 675 / 5,219 ms | pass |
| refresh `5s` | 3,329 | 1,847 | 55.48x | 3,307 / 8,758 ms | fail |
| refresh `200ms` | 4,463 | 0 | 0.00x | 179 / 485 ms | pass |
| refresh `1s`, CI runner, smaller workload | 1,506 | 4 | 0.27x | 677 / 2,135 ms | pass |

The current config itself reached 2.79x in one local canary: one slow stretch in two minutes is
enough, and over the 21-minute calibration run the same config spent budget at 0.23x. A limit of
2x, the first choice, failed the config that is in production. 10x sits between the worst
current-config canary seen and the clearly bad candidate, and still means "this config would
spend the 28-day budget in under three days with no incidents".

The same script runs in CI (`.github/workflows/release-gate.yml`) on pull requests that touch the
indexer, the index layout, the OpenSearch image or the gate itself, and on demand with a candidate
refresh interval and strategy.

## Consequences

- The gate measures the candidate in isolation, not against live traffic: it resets the indices
  and cannot run while the lab is up (it refuses to).
- A two-minute canary on a laptop is noisy, so the gate only catches gross regressions such as a
  5x longer refresh interval. A change that doubles the late share would pass it; the burn-rate
  alerts are what catch that. Running the canary longer or several times, or comparing against a
  baseline canary in the same job, would tighten it at the cost of CI time.
- The CI runner is a shared 4-vCPU machine with a smaller workload, so CI verdicts and local
  verdicts are separate measurements. CI only asks whether the candidate stays inside the SLO on
  that runner.
- Moving to Kubernetes later would turn the same rule into an `AnalysisTemplate` with the
  `freshness:slo_errors:ratio_rate5m` recording rule as its metric.
