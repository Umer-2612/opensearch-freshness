# 2. Model priority lanes for pull-based ingestion as two indices

Status: accepted

## Context

Strategy 4 asks whether urgent price and stock changes can skip the queue behind a bulk catalog
load when OpenSearch pulls from Kafka itself. Uber lists "priority-aware ingestion" as future work
for pull-based ingestion, so OpenSearch has no built-in way to do it.

In OpenSearch 3.10.1 an index reads exactly one topic, and shard N reads partition N. A shard
cannot read two partitions: the setting for that (`source_partition_strategy`, PR
opensearch-project/OpenSearch#21165) landed, but the consumer that would use it (#21561) was
closed without merging. Documents also have to stay on one partition so updates reach the shard
that holds them. So a hot partition and a bulk partition inside one index would put the same
product in two shards.

## Decision

`pull-lanes` creates two indices:

- `products` pulls the `catalog-bulk` topic (initial load and catalog refreshes).
- `products_hot` pulls the `price-hot` topic (price and stock changes, sent as full documents
  because pull-based ingestion has no partial updates).

Each index has its own poller, so a hot change never waits behind bulk messages. Both indices sit
behind the `products_read` alias. Queries collapse on `product_id` and use `inner_hits` sorted by
`version` to return the newest copy of each product.

## Consequences

- Reads cost more: collapse and inner hits add work to every query. The benchmark measures query
  p99 under load, so this cost shows up in the results.
- A product can be stored twice. The hot index only holds products that changed during the run,
  which with Zipf-skewed traffic is a small share of the catalog.
- Ranking runs over both copies of a product. Collapse keeps one group per product, but the group's
  score comes from the best matching copy, which may be the older one.
- This is a workaround. A real priority lane inside one index would need either multi-partition
  consumers per shard or a priority-aware poller in OpenSearch.
