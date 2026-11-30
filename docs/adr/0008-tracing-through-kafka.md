# 8. Trace one change across Kafka with the agent plus three hand-made spans

Status: accepted

## Context

The SLO lab needs to show where a slow change spent its time: waiting in Kafka, in the bulk call,
or waiting for a refresh. The pipeline is churn-simulator (or catalog-loader) to Kafka to
push-indexer to OpenSearch, with the freshness-prober watching both Kafka and search.

The OpenTelemetry Java agent instruments the Kafka producer and consumer and the JDK HTTP client
with no code changes. On the producer side that is enough: it creates a publish span and writes a
`traceparent` header on every record. On the consumer side it is not. The push indexer turns a
whole poll into one `_bulk` call, and the agent's per-record process spans end as soon as the
loop moves to the next record, so none of them covers the bulk call. The prober's "visible in
search" moment has no Kafka or HTTP call to hang a span on at all.

## Decision

- Run every Java app in the lab with the agent (v2.33.1, checksum pinned in `scripts/lab.py`),
  exporting OTLP to a local OpenTelemetry Collector, which forwards to Tempo. Grafana reads Tempo.
- Add the OpenTelemetry API (not the SDK) to `core`, and record two spans by hand under the
  producer's context, read back from the record headers:
  - `index change` (push-indexer): from the poll that returned the record to the end of its bulk
    call, with topic, offset, product, lane, version and batch size.
  - `searchable` (freshness-prober): from the producer's `event_ts` to the first search that
    returns the change, with the lag and whether it was late.
  Both use explicit start and end times, since they are recorded after the fact.
- Head sampling at 5% at the producer (`parentbased_traceidratio`); every later hop follows that
  decision, so a sampled change is traced end to end and an unsampled one costs a header lookup.
- Without the agent, `GlobalOpenTelemetry` is a no-op, so `make bench` is unchanged.

## Consequences

- One trace per sampled change shows publish, index and searchable on one timeline. The gaps
  between spans are the time in Kafka and the time until refresh.
- The `index change` span starts when the indexer received the record, not when it was
  appended to Kafka; the Kafka wait is the gap after the publish span.
- Spans share the host clock (all apps run on one machine), so cross-service gaps are not
  skewed. On separate hosts they would carry clock skew.
- 5% of 1,000 messages a second is about 50 traces a second, which Tempo on one container
  handles; the sampler argument is `TRACE_RATIO` in `scripts/lab.py`.
- Pull-based strategies have no indexer process, so a trace would stop at publish and resume at
  searchable. The lab runs `push-full` for that reason.
