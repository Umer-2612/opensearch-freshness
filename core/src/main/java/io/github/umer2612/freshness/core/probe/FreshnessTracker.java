package io.github.umer2612.freshness.core.probe;

import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Product;
import io.github.umer2612.freshness.core.opensearch.ReadQueries.Visible;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * Measures event-to-searchable lag.
 *
 * <p>A tracked change is resolved the first time search returns that product at the same or a newer
 * version. A newer version counts because it can only be visible once the tracked change was
 * processed too. Lag is the probe's clock at that moment minus the event timestamp that the
 * producer stamped on the message.
 *
 * <p>The clock is injected so tests can drive it by hand.
 */
public final class FreshnessTracker {
  private final LongSupplier clockMs;
  private final long timeoutMs;
  private final Map<String, Pending> pending = new ConcurrentHashMap<>();
  private final Map<Lane, LagStats> stats = new EnumMap<>(Lane.class);
  private final LagListener listener;

  /** Called for each resolved or expired probe, for live metrics. */
  public interface LagListener {
    void onLag(Lane lane, long lagMs);

    void onTimeout(Lane lane);

    LagListener NONE =
        new LagListener() {
          @Override
          public void onLag(Lane lane, long lagMs) {}

          @Override
          public void onTimeout(Lane lane) {}
        };
  }

  record Pending(long version, long eventTsMs, Lane lane) {}

  public FreshnessTracker(LongSupplier clockMs, long timeoutMs, LagListener listener) {
    if (timeoutMs <= 0) {
      throw new IllegalArgumentException("timeoutMs must be positive");
    }
    this.clockMs = clockMs;
    this.timeoutMs = timeoutMs;
    this.listener = listener;
    for (Lane lane : Lane.values()) {
      stats.put(lane, new LagStats());
    }
  }

  /**
   * Starts tracking a change. If the product already has a pending probe, the older one is kept,
   * since it resolves no later than the new one.
   *
   * @return true if a new probe was registered
   */
  public boolean track(Product event) {
    return pending.putIfAbsent(
            event.productId(), new Pending(event.version(), event.eventTsMs(), event.lane()))
        == null;
  }

  public int pendingCount() {
    return pending.size();
  }

  public List<String> pendingIds() {
    return List.copyOf(pending.keySet());
  }

  /** Resolves every pending probe that the search response shows as visible. */
  public int observe(Map<String, Visible> visible) {
    long now = clockMs.getAsLong();
    int resolved = 0;
    for (Visible v : visible.values()) {
      Pending p = pending.get(v.productId());
      if (p != null && v.version() >= p.version() && pending.remove(v.productId(), p)) {
        long lag = now - p.eventTsMs();
        stats.get(p.lane()).record(lag);
        listener.onLag(p.lane(), lag);
        resolved++;
      }
    }
    return resolved;
  }

  /** Drops probes that have waited longer than the timeout and counts them. */
  public int expire() {
    long now = clockMs.getAsLong();
    int expired = 0;
    for (Map.Entry<String, Pending> e : pending.entrySet()) {
      Pending p = e.getValue();
      if (now - p.eventTsMs() > timeoutMs && pending.remove(e.getKey(), p)) {
        stats.get(p.lane()).timeout();
        listener.onTimeout(p.lane());
        expired++;
      }
    }
    return expired;
  }

  public LagStats.Summary summary(Lane lane) {
    return stats.get(lane).summary();
  }
}
