# 1. Measure visibility through `_search`, keyed on version

Status: accepted

## Context

The question this project asks is how long a change takes to show up in search results. OpenSearch
has two ways to read a document. `GET <index>/_doc/<id>` is realtime: it can read from the
translog and returns a change before any refresh. `_search` only sees what the last refresh made
searchable. Users see search results, not realtime gets.

A changed product can also be changed again before the first change is visible. A probe that
waits for an exact price would then wait forever.

## Decision

The prober reads through `_search` on the `products_read` alias, using a `terms` query on
`product_id`. A tracked change counts as visible the first time search returns that product at
the same or a higher `version`. A higher version is enough, because OpenSearch can only show it
after the tracked change has been processed too.

Lag is the prober's clock at that moment minus the `event_ts` that the simulator stamped on the
message. Both run on the same host, so they share a clock. The prober searches for every pending
change once per tick (25 ms by default), so a measured lag can be up to one tick late.

The prober also counts stale hits: search results for recently changed products whose version is
lower than the newest version the prober had already seen on Kafka when it sent the query. The
prober sees Kafka a little after the simulator writes to it, so this undercounts staleness
slightly.

## Consequences

- The numbers include the Kafka hop, the indexing path and the refresh, which is what a user
  would wait for.
- The clock is injected (`LongSupplier`), so tests can check the arithmetic exactly.
- Lag resolution is bounded by the poll interval; the README states it next to the results.
