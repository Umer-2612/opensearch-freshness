# 3. Constraints of pull-based ingestion found in OpenSearch 3.10.1

Status: accepted

## Context

Pull-based ingestion lost its experimental label in 3.6 (opensearch-project/OpenSearch#20704).
Before designing the benchmark around it, each assumption was checked by hand against a
single-node 3.10.1 container with the `ingestion-kafka` plugin.

## Findings

1. **No partial updates.** A message with `"_op_type": "update"` is rejected with
   `Unsupported operation type UPDATE` and counted under `total_invalid_message_count`. Only
   `index`, `create` and `delete` work. This is the gap tracked in
   opensearch-project/OpenSearch#19081.
2. **Segment replication is required.** Creating a pull index with
   `index.replication.type: DOCUMENT` fails with "Replication type DOCUMENT is not supported in
   pull-based ingestion when index.ingestion_source.all_active is not enabled". The benchmark
   therefore sets `all_active: true` for its document-replication runs.
3. **Compressed topics can stall ingestion.** The plugin ships `kafka-clients` and `snappy-java`
   but no lz4 or zstd codec. One lz4-compressed message paused ingestion on every index that read
   the topic ("Pausing ingestion. Fatal error occurred in polling the shard"), even with the `DROP`
   error strategy. gzip and uncompressed messages work. The producers in this repo send
   uncompressed messages.
4. **Push REST writes are refused.** `POST products/_doc` on a pull index fails with
   "push-based indexing is not supported in ingestion engine".
5. **Indexing stats stay at zero.** Pull-ingested documents do not count toward
   `indices.indexing.index_total` in `_nodes/stats`. The benchmark reads
   `polling_ingest_stats.message_processor_stats.total_processed_count` instead and reports both.
6. **External versioning works.** A message with a lower `_version` than the stored document is
   dropped and counted under `total_version_conflicts_count`.

## Decision

The benchmark works within these limits and records them here and in the README, so the numbers
are read in context.
