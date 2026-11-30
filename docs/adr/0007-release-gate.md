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

and fails when the burn rate is above `GATE_MAX_BURN` (default 2), or when fewer than 300 hot
changes were measured. A burn rate of 1 spends the 28-day budget in exactly 28 days; 2 would spend
it in 14 days with no incidents at all, which no config should ship with.

The same script runs in CI (`.github/workflows/release-gate.yml`) on pull requests that touch the
indexer, the index layout, the OpenSearch image or the gate itself, and on demand with a candidate
refresh interval and strategy.

## Consequences

- The gate measures the candidate in isolation, not against live traffic: it resets the indices
  and cannot run while the lab is up (it refuses to).
- A two-minute canary on a laptop is noisy. The burn rate is judged on all hot changes in the run
  rather than a percentile, so one slow second does not decide it, but a borderline config can
  pass one run and fail the next. Local results are in ADR 6.
- The CI runner is a shared 4-vCPU machine with a smaller workload, so CI verdicts and local
  verdicts are separate measurements. CI only asks whether the candidate stays inside the SLO on
  that runner.
- Moving to Kubernetes later would turn the same rule into an `AnalysisTemplate` with the
  `freshness:slo_errors:ratio_rate5m` recording rule as its metric.
