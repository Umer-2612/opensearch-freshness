package io.github.umer2612.freshness.core.probe;

import io.github.umer2612.freshness.core.Product;
import io.github.umer2612.freshness.core.opensearch.ReadQueries.Visible;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.random.RandomGenerator;

/**
 * Tracks the newest version produced for each product and counts search hits that are older.
 *
 * <p>A stale hit is a search result whose version is lower than the newest version the probe had
 * already seen on Kafka when it sent the query. Because the probe sees Kafka slightly after the
 * producer does, this undercounts staleness a little rather than overcounting it.
 */
public final class StaleHitCounter {
  private final Map<String, Long> newest = new ConcurrentHashMap<>();
  private final List<String> recentHot = new ArrayList<>();
  private final int recentCapacity;
  private final AtomicLong checked = new AtomicLong();
  private final AtomicLong stale = new AtomicLong();
  private final AtomicLong missing = new AtomicLong();
  private int recentCursor;

  public StaleHitCounter(int recentCapacity) {
    if (recentCapacity <= 0) {
      throw new IllegalArgumentException("recentCapacity must be positive");
    }
    this.recentCapacity = recentCapacity;
  }

  public void observeProduced(Product p) {
    newest.merge(p.productId(), p.version(), Math::max);
    if (p.lane() == io.github.umer2612.freshness.core.Lane.HOT) {
      synchronized (recentHot) {
        if (recentHot.size() < recentCapacity) {
          recentHot.add(p.productId());
        } else {
          recentHot.set(recentCursor, p.productId());
          recentCursor = (recentCursor + 1) % recentCapacity;
        }
      }
    }
  }

  /** Picks up to {@code n} recently changed products to query. */
  public List<String> sample(int n, RandomGenerator random) {
    synchronized (recentHot) {
      if (recentHot.isEmpty()) {
        return List.of();
      }
      List<String> out = new ArrayList<>(n);
      for (int i = 0; i < n; i++) {
        out.add(recentHot.get(random.nextInt(recentHot.size())));
      }
      return out.stream().distinct().toList();
    }
  }

  /** Snapshot of the newest known versions, taken just before a query is sent. */
  public Map<String, Long> expectedFor(Collection<String> ids) {
    Map<String, Long> out = new java.util.HashMap<>();
    for (String id : ids) {
      Long v = newest.get(id);
      if (v != null) {
        out.put(id, v);
      }
    }
    return out;
  }

  /** Compares one search response against the snapshot taken before it was sent. */
  public void check(Map<String, Long> expected, Map<String, Visible> visible) {
    for (Map.Entry<String, Long> e : expected.entrySet()) {
      Visible v = visible.get(e.getKey());
      if (v == null) {
        missing.incrementAndGet();
        continue;
      }
      checked.incrementAndGet();
      if (v.version() < e.getValue()) {
        stale.incrementAndGet();
      }
    }
  }

  public long checked() {
    return checked.get();
  }

  public long stale() {
    return stale.get();
  }

  public long missing() {
    return missing.get();
  }

  /** Stale hits divided by checked hits, or null before the first check. */
  public Double rate() {
    long c = checked.get();
    return c == 0 ? null : (double) stale.get() / c;
  }
}
