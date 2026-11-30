package io.github.umer2612.freshness.core.push;

import io.github.umer2612.freshness.core.IngestionMessages;
import io.github.umer2612.freshness.core.Product;
import io.github.umer2612.freshness.core.Strategy;
import io.github.umer2612.freshness.core.opensearch.OpenSearchException;
import io.github.umer2612.freshness.core.opensearch.OpenSearchHttp;
import io.github.umer2612.freshness.core.trace.ChangeTracing;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.context.Context;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads both lanes from Kafka and writes them to OpenSearch with {@code _bulk}.
 *
 * <p>One consumer reads both topics, which is how a typical single indexer is deployed: a large
 * catalog batch and an urgent price change wait in the same poll loop. Offsets are committed only
 * after a bulk call succeeds, so a crash replays rather than loses changes.
 */
public final class PushIndexer implements Runnable {
  private static final Logger LOG = LoggerFactory.getLogger(PushIndexer.class);
  private static final Duration POLL = Duration.ofMillis(20);
  private static final long MAX_BACKOFF_MS = 5_000;

  /** Callback for metrics; the core module stays free of a metrics library. */
  public interface Listener {
    void onBulk(long nanos, BulkResult result);

    Listener NONE = (nanos, result) -> {};
  }

  private final Strategy strategy;
  private final OpenSearchHttp client;
  private final Properties consumerProps;
  private final Listener listener;
  private final ChangeTracing tracing;
  private volatile boolean running = true;

  /** A decoded record and the trace context its producer attached. */
  private record Traced(Product product, Context trace, String topic, long offset) {}

  public PushIndexer(
      Strategy strategy,
      String kafkaBootstrap,
      OpenSearchHttp client,
      int maxPollRecords,
      Listener listener) {
    this(strategy, kafkaBootstrap, client, maxPollRecords, listener, ChangeTracing.NONE);
  }

  public PushIndexer(
      Strategy strategy,
      String kafkaBootstrap,
      OpenSearchHttp client,
      int maxPollRecords,
      Listener listener,
      ChangeTracing tracing) {
    if (strategy.isPull()) {
      throw new IllegalArgumentException(strategy + " does not use the push indexer");
    }
    this.strategy = strategy;
    this.client = client;
    this.listener = listener;
    this.tracing = tracing;
    this.consumerProps = new Properties();
    consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrap);
    consumerProps.put(
        ConsumerConfig.GROUP_ID_CONFIG, "push-indexer-" + strategy.name().toLowerCase(Locale.ROOT));
    consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, Integer.toString(maxPollRecords));
    consumerProps.put(
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    consumerProps.put(
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
  }

  public Set<String> topics() {
    return new LinkedHashSet<>(List.of(strategy.bulkTopic(), strategy.hotTopic()));
  }

  @Override
  public void run() {
    try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(consumerProps)) {
      consumer.subscribe(topics());
      while (running) {
        ConsumerRecords<String, byte[]> records = consumer.poll(POLL);
        if (records.isEmpty()) {
          continue;
        }
        long receivedMs = System.currentTimeMillis();
        List<Traced> batch = new ArrayList<>(records.count());
        for (ConsumerRecord<String, byte[]> r : records) {
          try {
            batch.add(
                new Traced(
                    IngestionMessages.decode(r.value()),
                    tracing.extract(r.headers()),
                    r.topic(),
                    r.offset()));
          } catch (RuntimeException e) {
            LOG.warn(
                "skipping undecodable message at {}-{}@{}",
                r.topic(),
                r.partition(),
                r.offset(),
                e);
          }
        }
        if (!batch.isEmpty()) {
          writeWithRetry(batch.stream().map(Traced::product).toList());
          recordIndexSpans(batch, receivedMs, System.currentTimeMillis());
        }
        consumer.commitSync();
      }
    }
  }

  /** One span per traced record, from the poll that returned it to the end of its bulk call. */
  private void recordIndexSpans(List<Traced> batch, long startMs, long endMs) {
    for (Traced t : batch) {
      tracing.record(
          "index change",
          t.trace(),
          startMs,
          endMs,
          Attributes.builder()
              .put("messaging.destination.name", t.topic())
              .put("messaging.kafka.offset", t.offset())
              .put("product.id", t.product().productId())
              .put("freshness.lane", t.product().lane().name().toLowerCase(Locale.ROOT))
              .put("freshness.version", t.product().version())
              .put("freshness.batch_size", batch.size())
              .build());
    }
  }

  void writeWithRetry(List<Product> batch) {
    String ndjson = BulkActions.build(strategy, batch);
    long backoff = 100;
    while (running) {
      long start = System.nanoTime();
      try {
        BulkResult result = BulkResult.parse(client.bulk(ndjson));
        listener.onBulk(System.nanoTime() - start, result);
        if (result.failed() > 0) {
          LOG.error(
              "{} of {} bulk items failed, first error: {}",
              result.failed(),
              batch.size(),
              result.firstError());
        }
        return;
      } catch (OpenSearchException e) {
        LOG.warn("bulk request failed, retrying in {} ms: {}", backoff, e.getMessage());
        sleep(backoff);
        backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
      }
    }
  }

  private static void sleep(long ms) {
    try {
      Thread.sleep(ms);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  public void stop() {
    running = false;
  }
}
