# 5. Run on one node and say what that hides

Status: accepted

## Context

The benchmarks run on a laptop through Docker Desktop. A single OpenSearch node can only host
primaries.

## Decision

Every index has one shard and zero replicas. Runs that compare segment replication with document
replication still set `index.replication.type`, because it changes code paths on the primary
(and, for pull-based indices, forces `all_active` mode), but no replica copies anything.

## Consequences

- The replication comparison does not measure replica lag or network cost, which is where segment
  replication and document replication differ most. The README says so next to those rows.
- One shard means one pull-based poller per index. Throughput would scale with partitions and
  shards in a real cluster.
- Every run records the host CPU, memory, Docker VM size, any other containers running at the
  time, the OpenSearch version and the commit SHA.
