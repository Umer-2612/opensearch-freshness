# Runbook: freshness SLO alerts

The alerts come from `docker/prometheus/rules/freshness-slo.yml`. The SLOs and their numbers are
in [ADR 6](../adr/0006-freshness-slos.md).

## FreshnessBudgetBurnFast (page)

Hot-lane price and stock changes are taking longer than the SLO threshold to become searchable,
fast enough to spend at least 2% of the 28-day budget in an hour (or 5% in six hours).

1. Open Grafana, dashboard "Freshness SLOs". Check the "Late hot changes" panel: is it every
   change (a stall) or a share of them (a slowdown)?
2. Open a slow trace from the Tempo table at the bottom. The spans show where the time went:
   - `catalog-bulk publish` / `price-hot publish` (churn-simulator) to `index change`
     (push-indexer) start: time waiting in Kafka. A long gap means the indexer is behind.
   - `index change` duration: the bulk call. Long means OpenSearch is slow or rejecting writes.
   - `index change` end to `searchable` end: time until a refresh made it visible. Long with a
     short bulk call means refresh is slow or switched off.
3. Check the usual causes, in this order:
   - Indexer backlog: `push_items_total` rate in the "Freshness under churn" dashboard against the
     produced rate. A bulk load or a catalog resend sharing the indexer is the common cause.
     Pause the bulk producer; the hot lane recovers once the backlog drains.
   - Refresh settings: `GET products/_settings?filter_path=**.refresh_interval`. Anything other
     than the deployed value (`1s` in the lab) is a bad config deploy. Put it back.
   - OpenSearch health: `GET _cluster/health`, and the push-indexer log for `bulk request failed`.
4. The page clears about five minutes after changes are fresh again, when the 5m window empties.

## FreshnessBudgetBurnSlow (ticket)

The budget is being spent faster than it can last 28 days, but slowly. Look at the "Hot changes
slower than each candidate threshold" panel for a tail that has grown, and compare with recent
config or version changes. Not urgent; fix within the week.

## StaleHitBudgetBurnFast / StaleHitBudgetBurnSlow

Search is returning prices older than the newest version on Kafka for more hot products than
the stale-hit budget allows. Usually fires together with the freshness alerts; the same steps
apply. On its own it points at refresh (a longer interval keeps hits stale longer without making
any single change miss the threshold).

## FreshnessSLINoData (ticket)

The prober is not reporting hot-lane SLO events, so neither SLO can be evaluated. Check that the
freshness-prober process is running (`make lab-status`) and can read Kafka. Restarting the prober
loses its pending changes but no data.
