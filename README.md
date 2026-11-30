# Freshness under churn

How long does a price or stock change take to become searchable in OpenSearch when prices and
stock change all the time, and what does that cost the cluster? This repo measures it for four
ways of getting changes into the index, on a real product catalog, with the numbers it produced
and the method behind them.

## The problem

A Lucene document is immutable. Changing one field of a product (its price, say) means writing a
new copy of the whole document and marking the old one deleted; merges clean up later. A catalog
where a few products change many times a minute pays that full rewrite on every change. Teams end
up trading search freshness against indexing cost, and urgent changes wait in the same queue as
large catalog loads.

Two public write-ups show the pressure:

- Uber built pull-based ingestion into OpenSearch, where the cluster reads from Kafka instead of
  clients pushing writes. Their post says the `DROP` error policy is recommended "as only
  full-document upserts are supported today", names priority control as a reason for pulling
  ("not all index requests are equally important"), and lists "priority-aware ingestion" as future
  work.
  ([How Uber indexes streaming data with pull-based ingestion in OpenSearch](https://www.uber.com/blog/how-uber-indexes-streaming-data-with-pull-based-ingestion-in-opensearch/),
  December 2025)
- Instacart moved search off Elasticsearch onto Postgres. An Instacart engineer quoted by InfoQ
  says the normalized model gave "a 10x reduction in write workload compared to the denormalized
  data model we used in Elasticsearch", in a system where prices and availability change in real
  time.
  ([InfoQ, August 2025](https://www.infoq.com/news/2025/08/instacart-elasticsearch-postgres/))

Two open OpenSearch issues cover the same ground:
[#19081 Support partial updates in pull-based ingestion](https://github.com/opensearch-project/OpenSearch/issues/19081)
and
[#17086 Benchmark for pull-based ingestion](https://github.com/opensearch-project/OpenSearch/issues/17086).
See [Path to upstream](#path-to-upstream).

## Architecture

```mermaid
flowchart LR
  esci[(ESCI products<br/>data/products.jsonl)] --> loader[catalog-loader]
  esci --> sim[churn-simulator<br/>Zipf hot lane + bulk lane]
  loader -->|initial load| bulk[[catalog-bulk topic]]
  sim -->|catalog resends| bulk
  sim -->|price/stock changes| hot[[price-hot topic]]

  subgraph push [push strategies]
    pi[push-indexer<br/>_bulk index or _update]
  end
  bulk --> pi
  hot --> pi
  pi --> os

  subgraph os [OpenSearch 3.10.1, one node]
    p[(products)]
    ph[(products_hot<br/>pull-lanes only)]
    alias{{products_read alias}}
    p --- alias
    ph --- alias
  end
  bulk -. pull-based ingestion .-> p
  hot -. pull-based ingestion .-> ph

  bulk --> prober[freshness-prober]
  hot --> prober
  prober -->|_search until visible| alias
  k6[k6 query load] -->|_search| alias
  prober -->|metrics| prom[Prometheus] --> graf[Grafana]
  sim --> prom
  pi --> prom
```

Modules (Java 21, Spring Boot 3.5, Gradle):

| Module | Role |
|---|---|
| `core` | Product model, message codec, index layouts, OpenSearch client, churn engine, push indexer logic, freshness tracker |
| `catalog-loader` | Resets topics and indices for a strategy, then loads the ESCI slice into `catalog-bulk` |
| `churn-simulator` | Hot lane: Zipf-skewed price/stock changes. Bulk lane: catalog resends at a fixed rate |
| `push-indexer` | For the push strategies: reads both topics, writes with `_bulk` |
| `freshness-prober` | Tails both topics, samples changes, polls `_search` until each is visible, counts stale hits |
| `load/query.js` | k6 query load against the read alias |
| `scripts/bench.py` | Runs one experiment end to end and writes `results/<run>.json` |
| `scripts/report.py` | Renders `results/*.json` into a table and charts |

## The four strategies

| Strategy | How a hot change reaches the index | Ordering guard |
|---|---|---|
| `push-full` | The push indexer reindexes the whole document with `_bulk` `index` | `version_type=external` |
| `push-partial` | The push indexer sends `_update` with only price, stock and version fields | Painless script that compares the stored `version` ([ADR 4](docs/adr/0004-guarded-partial-updates.md)) |
| `pull-full` | OpenSearch pulls one topic that carries both lanes; full-document upserts | `_version` in the message |
| `pull-lanes` | OpenSearch pulls `catalog-bulk` into `products` and `price-hot` into `products_hot`; reads collapse the two by version | `_version`, plus collapse on read ([ADR 2](docs/adr/0002-pull-lanes-as-two-indices.md)) |

Pull-based ingestion has no partial updates (that is #19081), so neither pull strategy can send
just the price. `pull-lanes` gives the hot lane its own poller by giving it its own index,
because in 3.10.1 a shard reads exactly one partition of one topic.

Every message uses the pull-based ingestion format
(`{"_id", "_version", "_op_type": "index", "_source"}`), so all four strategies consume the
same bytes.

## Quickstart

Needs Docker (about 6 GB for the VM), Java 21 or newer, Python 3, and
[uv](https://docs.astral.sh/uv/) or pip. k6 is optional; without it query latency is recorded as
not measured.

```bash
make up                                  # OpenSearch 3.10.1 + ingestion-kafka, Kafka, Prometheus, Grafana
make data                                # 50,000 ESCI products into data/products.jsonl
make bench STRATEGY=pull-lanes           # one run, writes results/<run>.json
make bench STRATEGY=push-partial REFRESH=200ms DURATION=60
make report                              # table + charts in results/REPORT.md and below
```

Grafana is at http://localhost:3000 (dashboard "Freshness under churn"), Prometheus at
http://localhost:9090.

Knobs (environment variables): `STRATEGY`, `REFRESH` (refresh interval), `REPLICATION`
(`SEGMENT` or `DOCUMENT`), `PRODUCTS`, `HOT_RATE`, `BULK_RATE`, `ZIPF`, `DURATION` (seconds),
`QPS`, `PROBE_POLL_MS`.

Tests: `make test` for unit tests and Spotless, `make it` to add the Testcontainers integration
tests (they build the same OpenSearch image as `make up`).

## Results

<!-- results:start -->
### Repeated headline runs

Measured on:

- OpenSearch 3.10.1 (Lucene 10.6.0), Apple M5, 10 host CPUs, 16.0 GB host RAM, Docker VM 10 CPUs / 7.7 GB
- Commits: ceaaf65

Each config below ran several times in a row with the default workload. Cells show the median, with the lowest and highest run in brackets. Raw results are in `results/repeats/`.

| Config | Runs | Hot lag p50 | Hot lag p99 | Stale-hit rate |
|---|---|---|---|---|
| push-full / 1s / segment | 3 | 653 ms (644 ms to 685 ms) | 1,548 ms (1,498 ms to 3,437 ms) | 23.59% (23.59% to 25.84%) |
| push-partial / 1s / segment | 3 | 666 ms (657 ms to 687 ms) | 1,786 ms (1,592 ms to 2,163 ms) | 24.22% (23.58% to 24.65%) |
| pull-full / 1s / segment | 3 | 608 ms (606 ms to 613 ms) | 1,139 ms (1,108 ms to 1,253 ms) | 22.59% (22.01% to 22.60%) |
| pull-lanes / 1s / segment | 3 | 619 ms (577 ms to 624 ms) | 1,350 ms (1,087 ms to 1,414 ms) | 22.58% (21.60% to 22.63%) |
| push-full / 200ms / segment | 3 | 180 ms (173 ms to 214 ms) | 495 ms (481 ms to 887 ms) | 12.31% (12.28% to 14.12%) |
| push-partial / 200ms / segment | 3 | 184 ms (180 ms to 212 ms) | 523 ms (516 ms to 1,285 ms) | 12.64% (12.37% to 14.72%) |
| pull-full / 200ms / segment | 3 | 164 ms (162 ms to 177 ms) | 804 ms (425 ms to 2,022 ms) | 12.74% (11.58% to 13.18%) |
| pull-lanes / 200ms / segment | 3 | 142 ms (142 ms to 151 ms) | 303 ms (286 ms to 318 ms) | 10.16% (9.90% to 10.33%) |

### All configurations, one run each

Measured on:

- OpenSearch 3.10.1 (Lucene 10.6.0), Apple M5, 10 host CPUs, 16.0 GB host RAM, Docker VM 10 CPUs / 7.7 GB
- Commits: 10aeaa3

Workload per run: 50,000 ESCI products, 200 hot changes/s (Zipf s=1.0), 800 bulk docs/s, 30 queries/s for 120 s, one shard, zero replicas. Individual runs may override these; see each JSON file.

| Run | Hot lag p50 | Hot lag p99 | Bulk lag p99 | Timeouts | Stale-hit rate | Query p99 | OS CPU (cores) | Merged MB | Segments at end |
|---|---|---|---|---|---|---|---|---|---|
| push-full / 1s / segment | 966 ms | 3,389 ms | 3,320 ms | 0 | 29.01% | 188.2 ms | 1.78 | 472 | 6 |
| push-partial / 1s / segment | 1,037 ms | 3,720 ms | 3,812 ms | 0 | 30.75% | 96.6 ms | 1.58 | 477 | 8 |
| pull-full / 1s / segment | 780 ms | 3,188 ms | 3,320 ms | 0 | 27.69% | 79.5 ms | 1.02 | 704 | 8 |
| pull-lanes / 1s / segment | 836 ms | 2,138 ms | 3,150 ms | 0 | 26.66% | 253.1 ms | 3.65 | 732 | 6 |
| push-full / 200ms / segment | 287 ms | 1,387 ms | 1,397 ms | 0 | 17.66% | 40.6 ms | 1.14 | 803 | 8 |
| push-partial / 200ms / segment | 337 ms | 1,773 ms | 1,769 ms | 0 | 19.95% | 43.5 ms | 1.37 | 763 | 9 |
| pull-full / 200ms / segment | 171 ms | 2,174 ms | 2,315 ms | 0 | 14.06% | 81.6 ms | 0.53 | 1,023 | 10 |
| pull-lanes / 200ms / segment | 144 ms | 284 ms | 2,087 ms | 0 | 10.25% | 9.3 ms | 0.79 | 1,100 | 8 |
| push-full / 5s / segment | 3,226 ms | 8,564 ms | 8,554 ms | 0 | 43.26% | 8.8 ms | 0.42 | 127 | 8 |
| pull-full / 5s / segment | 2,880 ms | 5,165 ms | 5,180 ms | 0 | 41.84% | 7.1 ms | 0.45 | 627 | 4 |
| push-full / 1s / document | 669 ms | 1,641 ms | 1,712 ms | 0 | 23.56% | 12.9 ms | 0.43 | 538 | 9 |
| pull-full / 1s / document | 635 ms | 3,107 ms | 28,991 ms | 0 | 23.37% | 178.1 ms | 0.41 | 729 | 9 |

```mermaid
xychart-beta horizontal
    title "Hot-lane event-to-searchable lag, p99 (ms)"
    x-axis ["push-full / 1s / segment", "push-partial / 1s / segment", "pull-full / 1s / segment", "pull-lanes / 1s / segment", "push-full / 200ms / segment", "push-partial / 200ms / segment", "pull-full / 200ms / segment", "pull-lanes / 200ms / segment", "push-full / 5s / segment", "pull-full / 5s / segment", "push-full / 1s / document", "pull-full / 1s / document"]
    y-axis "ms" 0 --> 9848.6
    bar [3389, 3720, 3188, 2138, 1387, 1773, 2174, 284, 8564, 5165, 1641, 3107]
```

```mermaid
xychart-beta horizontal
    title "Query latency under write load, p99 (ms)"
    x-axis ["push-full / 1s / segment", "push-partial / 1s / segment", "pull-full / 1s / segment", "pull-lanes / 1s / segment", "push-full / 200ms / segment", "push-partial / 200ms / segment", "pull-full / 200ms / segment", "pull-lanes / 200ms / segment", "push-full / 5s / segment", "pull-full / 5s / segment", "push-full / 1s / document", "pull-full / 1s / document"]
    y-axis "ms" 0 --> 291.1
    bar [188.2, 96.6, 79.5, 253.1, 40.6, 43.5, 81.6, 9.3, 8.8, 7.1, 12.9, 178.1]
```

```mermaid
xychart-beta horizontal
    title "OpenSearch CPU during the run (cores)"
    x-axis ["push-full / 1s / segment", "push-partial / 1s / segment", "pull-full / 1s / segment", "pull-lanes / 1s / segment", "push-full / 200ms / segment", "push-partial / 200ms / segment", "pull-full / 200ms / segment", "pull-lanes / 200ms / segment", "push-full / 5s / segment", "pull-full / 5s / segment", "push-full / 1s / document", "pull-full / 1s / document"]
    y-axis "cores" 0 --> 4.2
    bar [1.8, 1.6, 1.0, 3.6, 1.1, 1.4, 0.5, 0.8, 0.4, 0.5, 0.4, 0.4]
```
<!-- results:end -->

### Reading the results

The repeated table is the one to read first: the four strategies at `1s` and `200ms`, three
runs each, on 2026-11-30. The single-run table under it covers more settings (`5s` refresh and
document replication) and the CPU, merge and query columns, but each row there is one run on a
laptop that was also running other containers, so small differences in it are not meaningful.
With that in mind:

- Every run kept up with the offered load: about 120,000 documents written in each two-minute
  window and no probe timeouts. Lag here comes from the write path and refresh, not from a
  growing backlog.
- The refresh interval sets the floor. In the repeated runs, median hot-lane p50 was 608 to
  666 ms at `1s` and 142 to 184 ms at `200ms`; the single `5s` runs were at 2.9 to 3.2 s.
  Stale-hit rates follow the same order: medians of 10 to 13% at `200ms` and 23 to 24% at `1s`,
  and 42 to 43% in the single `5s` runs.
- p99 moves a lot between runs of the same config. In several configs one of the three runs had
  a tail about two to five times the others (`push-full` at `1s`: 1,498, 1,548 and 3,437 ms), so compare medians
  and ranges, not single values.
- At `200ms`, `pull-lanes` had the lowest hot-lane tail in every run: p99 of 286 to 318 ms,
  against medians of 495 to 804 ms for the other strategies. At `1s` it had no clear lead
  (median p99 1,350 ms against 1,139 ms for `pull-full`); the single-run gap at `1s` did not
  repeat. It also runs at least twice as many refreshes, since it has two indices.
- `push-partial` was not fresher than `push-full` (median p50 666 vs 653 ms at `1s`, 184 vs
  180 ms at `200ms`) and in the single runs merged about the same number of bytes. That fits
  [ADR 4](docs/adr/0004-guarded-partial-updates.md): a partial update still rewrites the whole
  document inside Lucene, and ESCI documents are small.
- In the single runs, the pull strategies merged more bytes than the push strategies at the
  same refresh interval (704 to 1,100 MB against 472 to 803 MB).
- `pull-full` with document replication (`all_active`) had one bulk-lane p99 of 29 s while its
  hot lane looked like the other `1s` runs. One run is not enough to say why; it is not
  investigated yet.
- The CPU and query p99 columns are not comparable between runs. The same `push-full` workload
  used 1.78 cores with segment replication and 0.43 cores with document replication, although
  nothing was replicated on one node. Two local Kubernetes clusters were running during the first
  two single runs and one during the rest (see `other_containers` in each JSON). One local
  Kubernetes cluster ran throughout the repeated runs. One of the 25 repeat attempts failed when
  the churn simulator lost its Kafka connection while the host was short on memory; it was
  discarded and run again.

## Method

Each run:

1. Drops the indices, recreates both topics (one partition each) and creates the indices for the
   strategy: one shard, zero replicas, the chosen refresh interval and replication type.
2. Loads the catalog into `catalog-bulk` and waits until `_count` shows every product.
3. Takes a `_nodes/stats` and `_stats` snapshot.
4. Starts the prober, then for `DURATION` seconds runs the churn simulator (hot and bulk lanes)
   and k6 (fixed-rate keyword queries against `products_read`).
5. Lets the prober run 15 more seconds so late changes can resolve, then takes a second snapshot.

What is measured:

- Event-to-searchable lag, per lane. The simulator stamps `event_ts` on each message; the
  prober samples 20% of hot changes and 2% of bulk resends, searches for all pending ones every
  25 ms, and records `now - event_ts` when search returns that product at the same or a newer
  version ([ADR 1](docs/adr/0001-measure-visibility-through-search.md)). Percentiles are exact
  (nearest rank over all samples). A sampled change not visible within 120 s counts as a timeout.
- Stale-hit rate. Every 200 ms the prober searches for 25 recently changed products and
  counts results older than the newest version it had seen on Kafka.
- OpenSearch cost over the window between snapshots: process CPU time (shown as average cores),
  documents written (`indexing.index_total` for push, `polling_ingest_stats` processed count for
  pull, since pull does not count toward indexing stats), merge count and merged bytes, refreshes,
  segment count at the end, and the final `polling_ingest_stats`.
- Query latency: k6 `http_req_duration` p50 and p99 under the write load.

Each JSON file records the OpenSearch and Lucene versions, the commit SHA, CPU, memory, Docker VM
size, other containers running at the time, and the full configuration.

## Limits

- One node, one shard, no replicas. The segment vs document replication rows change code paths
  on the primary (and force `all_active` for pull indices) but nothing is replicated, so they say
  nothing about replica lag or network cost ([ADR 5](docs/adr/0005-single-node-scope.md)).
- Laptop hardware, shared Docker VM. All services, the Java apps and k6 share one machine, and
  other containers may run at the same time (each result lists them). Treat differences of a few
  percent as noise. Each configuration ran once; there are no confidence intervals yet.
- Scaled down. 50,000 products, 200 hot changes/s and 800 bulk docs/s by default, two-minute
  runs. Real catalogs are larger and the bulk lane is burstier.
- Synthetic prices. ESCI has no price or stock, so starting values come from a hash of the
  product id and changes are random walks.
- Lag resolution is the prober's 25 ms poll interval.
- `pull-lanes` is a workaround rather than an OpenSearch feature, and its read path costs more.
- Pull-based ingestion in 3.10.1 has rough edges that shaped the setup: no `update` operation,
  segment replication required unless `all_active`, and lz4- or zstd-compressed Kafka batches
  pause ingestion because the plugin does not bundle those codecs
  ([ADR 3](docs/adr/0003-pull-ingestion-constraints-in-3-10-1.md)).

## Path to upstream

Parts of the harness are built so they could move into OpenSearch projects:

- #17086 (benchmark for pull-based ingestion). The issue asks for benchmark suites that compare
  pull with push ingestion. The workload here maps onto an
  [opensearch-benchmark](https://github.com/opensearch-project/opensearch-benchmark) workload:
  the corpus is ESCI products in the pull message format, the index bodies are in
  `IndexLayout`, and the metrics (`polling_ingest_stats`, merges, segments, query p99) are all
  read from standard APIs. What opensearch-benchmark lacks today is a Kafka producer step and an
  event-to-searchable lag measurement; the prober logic in `core/probe` is small enough to port.
- #19081 (partial updates in pull-based ingestion). The `push-full` vs `push-partial` rows
  show what partial updates change on the push path for this workload, and the `pull-full` row is
  the cost pull users pay today. The integration tests already cover out-of-order handling for
  every strategy, which a pull-side partial update would also need.
- Priority-aware ingestion (Uber's future work). `pull-lanes` shows what a separate lane buys
  and what the two-index workaround costs on reads.
- Two findings could each be an issue (neither is filed): the missing lz4/zstd codecs in
  `ingestion-kafka`, and pull-based writes not counting toward `indexing` stats.

Nothing has been posted upstream from this repo.

## License

Apache-2.0. The ESCI dataset is Apache-2.0 and is downloaded, not committed.
