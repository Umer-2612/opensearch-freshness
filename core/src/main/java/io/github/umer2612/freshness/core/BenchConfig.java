package io.github.umer2612.freshness.core;

import java.util.Locale;
import java.util.Objects;

/**
 * Index-level knobs that a benchmark run varies.
 *
 * @param refreshInterval OpenSearch refresh interval, for example {@code 1s} or {@code 200ms}
 * @param replication {@code SEGMENT} or {@code DOCUMENT}
 * @param kafkaBootstrapForOpenSearch Kafka address as seen from inside the OpenSearch container
 */
public record BenchConfig(
    Strategy strategy,
    String refreshInterval,
    Replication replication,
    String kafkaBootstrapForOpenSearch) {

  public BenchConfig {
    Objects.requireNonNull(strategy, "strategy");
    Objects.requireNonNull(replication, "replication");
    if (refreshInterval == null || !refreshInterval.matches("-1|\\d+(ms|s|m)")) {
      throw new IllegalArgumentException("refreshInterval must look like 200ms, 1s or -1");
    }
    if (strategy.isPull()
        && (kafkaBootstrapForOpenSearch == null || kafkaBootstrapForOpenSearch.isBlank())) {
      throw new IllegalArgumentException("pull strategies need kafkaBootstrapForOpenSearch");
    }
  }

  /** Lucene-level replication mode. On one node with zero replicas it mostly changes code paths. */
  public enum Replication {
    SEGMENT,
    DOCUMENT;

    public static Replication parse(String value) {
      return Replication.valueOf(value.trim().toUpperCase(Locale.ROOT));
    }
  }
}
