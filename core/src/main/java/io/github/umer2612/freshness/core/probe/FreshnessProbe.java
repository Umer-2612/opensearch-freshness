package io.github.umer2612.freshness.core.probe;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.umer2612.freshness.core.IngestionMessages;
import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Product;
import io.github.umer2612.freshness.core.Strategy;
import io.github.umer2612.freshness.core.opensearch.OpenSearchException;
import io.github.umer2612.freshness.core.opensearch.OpenSearchHttp;
import io.github.umer2612.freshness.core.opensearch.ReadQueries;
import io.github.umer2612.freshness.core.opensearch.ReadQueries.Visible;
import io.github.umer2612.freshness.core.trace.ChangeTracing;
import io.opentelemetry.context.Context;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.function.LongSupplier;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tails the change topics, samples changes, and searches until each one is visible.
 *
 * <p>Three loops run side by side: a Kafka tail that feeds the tracker and the stale-hit table, a
 * visibility loop that looks up every pending product in one search per tick, and a stale-hit loop
 * that queries recently changed products and compares versions.
 */
public final class FreshnessProbe {
  private static final Logger LOG = LoggerFactory.getLogger(FreshnessProbe.class);
  private static final int MAX_IDS_PER_SEARCH = 500;

  private final Strategy strategy;
  private final OpenSearchHttp client;
  private final ProbeSettings settings;
  private final FreshnessTracker tracker;
  private final StaleHitCounter staleHits;
  private final String kafkaBootstrap;
  private final ChangeTracing tracing;
  private final SplittableRandom random = new SplittableRandom(42);
  private volatile boolean running = true;
  private long searchErrors;

  /** Final numbers for one run. */
  public record Result(
      LagStats.Summary hot,
      LagStats.Summary bulk,
      long staleChecked,
      long staleHits,
      long staleMissing,
      Double staleHitRate,
      long searchErrors,
      FreshnessTracker.SloCounts hotSlo) {}

  public FreshnessProbe(
      Strategy strategy,
      String kafkaBootstrap,
      OpenSearchHttp client,
      ProbeSettings settings,
      LongSupplier clockMs,
      FreshnessTracker.LagListener listener) {
    this(strategy, kafkaBootstrap, client, settings, clockMs, listener, ChangeTracing.NONE);
  }

  public FreshnessProbe(
      Strategy strategy,
      String kafkaBootstrap,
      OpenSearchHttp client,
      ProbeSettings settings,
      LongSupplier clockMs,
      FreshnessTracker.LagListener listener,
      ChangeTracing tracing) {
    this.strategy = strategy;
    this.kafkaBootstrap = kafkaBootstrap;
    this.client = client;
    this.settings = settings;
    this.tracing = tracing;
    this.tracker =
        new FreshnessTracker(
            clockMs, settings.timeoutMs(), settings.sloThresholdMs(), listener, tracing);
    this.staleHits = new StaleHitCounter(10_000);
  }

  public FreshnessTracker tracker() {
    return tracker;
  }

  public StaleHitCounter staleHits() {
    return staleHits;
  }

  /** Runs all loops until the duration passes or {@link #stop()} is called. */
  public Result run(Duration duration) throws InterruptedException {
    long deadline = System.nanoTime() + duration.toNanos();
    Thread tail = Thread.ofPlatform().name("probe-tail").start(() -> tail(deadline));
    Thread stale = Thread.ofPlatform().name("probe-stale").start(() -> staleLoop(deadline));
    visibilityLoop(deadline);
    tail.join();
    stale.join();
    // Changes still pending at the end have not had a full timeout window, so they are not counted.
    return result();
  }

  public Result result() {
    return new Result(
        tracker.summary(Lane.HOT),
        tracker.summary(Lane.BULK),
        staleHits.checked(),
        staleHits.stale(),
        staleHits.missing(),
        staleHits.rate(),
        searchErrors,
        tracker.slo(Lane.HOT));
  }

  public void stop() {
    running = false;
  }

  private boolean active(long deadline) {
    return running && System.nanoTime() < deadline;
  }

  private void tail(long deadline) {
    Properties props = new Properties();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrap);
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props)) {
      List<TopicPartition> partitions = new ArrayList<>();
      for (String topic : topics()) {
        for (PartitionInfo info : consumer.partitionsFor(topic)) {
          partitions.add(new TopicPartition(topic, info.partition()));
        }
      }
      consumer.assign(partitions);
      consumer.seekToEnd(partitions);
      partitions.forEach(consumer::position);
      while (active(deadline)) {
        for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(20))) {
          onProduced(IngestionMessages.decode(r.value()), tracing.extract(r.headers()));
        }
      }
    } catch (RuntimeException e) {
      LOG.error("probe tail stopped", e);
      throw e;
    }
  }

  Set<String> topics() {
    return new LinkedHashSet<>(List.of(strategy.bulkTopic(), strategy.hotTopic()));
  }

  void onProduced(Product p, Context trace) {
    staleHits.observeProduced(p);
    double rate = p.lane() == Lane.HOT ? settings.hotSampleRate() : settings.bulkSampleRate();
    if (tracker.pendingCount() < settings.maxPending() && random.nextDouble() < rate) {
      tracker.track(p, trace);
    }
  }

  /** One tick of the visibility loop; public so tests can drive it without threads. */
  public void pollOnce() {
    List<String> ids = tracker.pendingIds();
    for (int from = 0; from < ids.size(); from += MAX_IDS_PER_SEARCH) {
      List<String> chunk = ids.subList(from, Math.min(ids.size(), from + MAX_IDS_PER_SEARCH));
      tracker.observe(search(chunk));
    }
    tracker.expire();
  }

  private void visibilityLoop(long deadline) {
    while (active(deadline)) {
      long start = System.nanoTime();
      pollOnce();
      sleepRemainder(start, settings.pollIntervalMs());
    }
  }

  private void staleLoop(long deadline) {
    SplittableRandom r = new SplittableRandom(7);
    while (active(deadline)) {
      long start = System.nanoTime();
      List<String> ids = staleHits.sample(settings.staleBatch(), r);
      if (!ids.isEmpty()) {
        Map<String, Long> expected = staleHits.expectedFor(ids);
        staleHits.check(expected, search(ids));
      }
      sleepRemainder(start, settings.staleIntervalMs());
    }
  }

  Map<String, Visible> search(List<String> ids) {
    try {
      JsonNode response = client.post(ReadQueries.searchPath(), ReadQueries.byIds(strategy, ids));
      return ReadQueries.parse(response);
    } catch (OpenSearchException e) {
      synchronized (this) {
        searchErrors++;
      }
      LOG.warn("probe search failed: {}", e.getMessage());
      return new HashMap<>();
    }
  }

  private static void sleepRemainder(long startNanos, long intervalMs) {
    long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000;
    long rest = intervalMs - elapsedMs;
    if (rest > 0) {
      try {
        Thread.sleep(rest);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
