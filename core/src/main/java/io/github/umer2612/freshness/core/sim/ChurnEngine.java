package io.github.umer2612.freshness.core.sim;

import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Product;
import io.github.umer2612.freshness.core.VersionClock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Generates the two lanes of change for one benchmark run.
 *
 * <p>The hot lane picks products with a Zipf distribution and changes price and stock. The bulk
 * lane walks the catalog in order and resends full documents, the way a periodic catalog feed
 * would. Both lanes share one state table and one version clock, so every message carries the
 * product's real current state and a version higher than anything sent before it.
 */
public final class ChurnEngine {
  private static final Logger LOG = LoggerFactory.getLogger(ChurnEngine.class);
  private static final long MIN_PRICE_CENTS = 99;
  private static final double MAX_PRICE_MOVE = 0.10;
  private static final int MAX_STOCK_MOVE = 5;
  private static final int MAX_STOCK = 500;

  private final AtomicReferenceArray<Product> state;
  private final int[] rankToIndex;
  private final ZipfSampler zipf;
  private final VersionClock versions;
  private final LongSupplier clockMs;
  private final EventSink sink;
  private final long seed;
  private final AtomicLong hotSent = new AtomicLong();
  private final AtomicLong bulkSent = new AtomicLong();
  private volatile boolean running = true;

  public ChurnEngine(
      List<Product> catalog,
      double zipfExponent,
      long seed,
      EventSink sink,
      VersionClock versions,
      LongSupplier clockMs) {
    Objects.requireNonNull(sink, "sink");
    if (catalog.isEmpty()) {
      throw new IllegalArgumentException("catalog must not be empty");
    }
    this.state = new AtomicReferenceArray<>(catalog.toArray(Product[]::new));
    this.zipf = new ZipfSampler(catalog.size(), zipfExponent);
    this.rankToIndex = shuffledRanks(catalog.size(), seed);
    this.versions = versions;
    this.clockMs = clockMs;
    this.sink = sink;
    this.seed = seed;
  }

  /** Popularity order is a seeded shuffle, so the hottest items are not just the first rows. */
  static int[] shuffledRanks(int n, long seed) {
    List<Integer> order = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      order.add(i);
    }
    Collections.shuffle(order, new java.util.Random(seed));
    return order.stream().mapToInt(Integer::intValue).toArray();
  }

  /** Sends one hot-lane change for a Zipf-chosen product and returns it. */
  public Product nextHot(SplittableRandom random) {
    int idx = rankToIndex[zipf.sample(random)];
    Product changed =
        state.updateAndGet(
            idx,
            p ->
                p.withChange(
                    nextPrice(p.priceCents(), random),
                    nextStock(p.stock(), random),
                    versions.next(),
                    clockMs.getAsLong(),
                    Lane.HOT));
    sink.send(Lane.HOT, changed);
    hotSent.incrementAndGet();
    return changed;
  }

  /** Resends the next product in catalog order with its current state and a fresh version. */
  public Product nextBulk(long cursor) {
    int idx = (int) Math.floorMod(cursor, (long) state.length());
    Product resent =
        state.updateAndGet(idx, p -> p.restamped(versions.next(), clockMs.getAsLong(), Lane.BULK));
    sink.send(Lane.BULK, resent);
    bulkSent.incrementAndGet();
    return resent;
  }

  static long nextPrice(long cents, SplittableRandom random) {
    double move = (random.nextDouble() * 2 - 1) * MAX_PRICE_MOVE;
    long next = Math.max(MIN_PRICE_CENTS, Math.round(cents * (1 + move)));
    return next == cents ? cents + 1 : next;
  }

  static int nextStock(int stock, SplittableRandom random) {
    int move = random.nextInt(-MAX_STOCK_MOVE, MAX_STOCK_MOVE + 1);
    return Math.clamp(stock + move, 0, MAX_STOCK);
  }

  /**
   * Runs both lanes until the duration passes or {@link #stop()} is called.
   *
   * @param hotPerSecond hot-lane rate, must be positive
   * @param bulkPerSecond bulk-lane rate; zero turns the bulk lane off
   */
  public void run(double hotPerSecond, double bulkPerSecond, Duration duration)
      throws InterruptedException {
    long deadline = System.nanoTime() + duration.toNanos();
    Thread hot =
        Thread.ofPlatform()
            .name("lane-hot")
            .start(() -> {
              SplittableRandom random = new SplittableRandom(seed);
              Pacer pacer = Pacer.system(hotPerSecond);
              while (running && System.nanoTime() < deadline) {
                pacer.awaitNext();
                nextHot(random);
              }
            });
    Thread bulk = null;
    if (bulkPerSecond > 0) {
      bulk =
          Thread.ofPlatform()
              .name("lane-bulk")
              .start(() -> {
                Pacer pacer = Pacer.system(bulkPerSecond);
                long cursor = 0;
                while (running && System.nanoTime() < deadline) {
                  pacer.awaitNext();
                  nextBulk(cursor++);
                }
              });
    }
    hot.join();
    if (bulk != null) {
      bulk.join();
    }
    sink.flush();
    LOG.info("churn finished: hot={} bulk={}", hotSent.get(), bulkSent.get());
  }

  public void stop() {
    running = false;
  }

  public long hotSent() {
    return hotSent.get();
  }

  public long bulkSent() {
    return bulkSent.get();
  }

  public Product current(int index) {
    return state.get(index);
  }

  public int hottestIndex() {
    return rankToIndex[0];
  }
}
