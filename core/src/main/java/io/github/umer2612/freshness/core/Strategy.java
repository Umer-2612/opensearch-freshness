package io.github.umer2612.freshness.core;

import java.util.Locale;

/**
 * The four ways a price or stock change can reach the search index.
 *
 * <p>Each strategy decides which Kafka topic each lane writes to, whether OpenSearch pulls from
 * Kafka itself or a push indexer writes through the REST API, and how the read side has to query.
 */
public enum Strategy {
  /** Push indexer rewrites the whole document with external versioning. */
  PUSH_FULL(false, Topics.CATALOG_BULK, Topics.PRICE_HOT),
  /** Push indexer sends partial `_update` requests guarded by a version check. */
  PUSH_PARTIAL(false, Topics.CATALOG_BULK, Topics.PRICE_HOT),
  /** OpenSearch pulls full-document upserts from one topic that carries both lanes. */
  PULL_FULL(true, Topics.CATALOG_BULK, Topics.CATALOG_BULK),
  /** OpenSearch pulls bulk and hot lanes from separate topics into separate indices. */
  PULL_LANES(true, Topics.CATALOG_BULK, Topics.PRICE_HOT);

  private final boolean pull;
  private final String bulkTopic;
  private final String hotTopic;

  Strategy(boolean pull, String bulkTopic, String hotTopic) {
    this.pull = pull;
    this.bulkTopic = bulkTopic;
    this.hotTopic = hotTopic;
  }

  public boolean isPull() {
    return pull;
  }

  public String bulkTopic() {
    return bulkTopic;
  }

  public String hotTopic() {
    return hotTopic;
  }

  public String topicFor(Lane lane) {
    return lane == Lane.HOT ? hotTopic : bulkTopic;
  }

  /** True when the hot lane lands in its own index and reads must merge two indices. */
  public boolean hasSeparateHotIndex() {
    return this == PULL_LANES;
  }

  /** Accepts `push-full`, `PUSH_FULL`, `push_full` and so on. */
  public static Strategy parse(String value) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException("strategy must be set");
    }
    String normalized = value.trim().toUpperCase(Locale.ROOT).replace('-', '_');
    try {
      return Strategy.valueOf(normalized);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "unknown strategy '"
              + value
              + "', expected one of push-full, push-partial, pull-full,"
              + " pull-lanes",
          e);
    }
  }
}
