package io.github.umer2612.freshness.core.probe;

import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Product;
import io.github.umer2612.freshness.core.opensearch.ReadQueries.Visible;
import io.github.umer2612.freshness.core.trace.ChangeTracing;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.context.Context;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Measures event-to-searchable lag.
 *
 * <p>A tracked change is resolved the first time search returns that product at the same or a newer
 * version. A newer version counts because it can only be visible once the tracked change was
 * processed too. Lag is the probe's clock at that moment minus the event timestamp that the
 * producer stamped on the message.
 *
 * <p>Each change also gets an SLO outcome: within the threshold, or late. A change is marked late
 * as soon as it has waited longer than the threshold, without waiting for it to resolve. During a
 * stall nothing resolves, so an SLI built only from resolved lag would go quiet exactly when it
 * should be loudest.
 *
 * <p>The clock is injected so tests can drive it by hand.
 */
public final class FreshnessTracker {
  private final LongSupplier clockMs;
  private final long timeoutMs;
  private final long sloThresholdMs;
  private final Map<String, Pending> pending = new ConcurrentHashMap<>();
  private final Map<Lane, LagStats> stats = new EnumMap<>(Lane.class);
  private final Map<Lane, AtomicLong> withinSlo = new EnumMap<>(Lane.class);
  private final Map<Lane, AtomicLong> late = new EnumMap<>(Lane.class);
  private final LagListener listener;
  private final ChangeTracing tracing;

  /** Called for each resolved or expired probe, for live metrics. */
  public interface LagListener {
    void onLag(Lane lane, long lagMs);

    void onTimeout(Lane lane);

    /** Called once per change with its SLO outcome. */
    default void onSloOutcome(Lane lane, boolean withinSlo) {}

    LagListener NONE =
        new LagListener() {
          @Override
          public void onLag(Lane lane, long lagMs) {}

          @Override
          public void onTimeout(Lane lane) {}
        };
  }

  /** Changes counted against the SLO threshold, per lane. */
  public record SloCounts(long withinSlo, long late) {}

  record Pending(long version, long eventTsMs, Lane lane, boolean late, Context trace) {
    Pending markedLate() {
      return new Pending(version, eventTsMs, lane, true, trace);
    }
  }

  /** A tracker whose SLO threshold equals the timeout and that records no spans. */
  public FreshnessTracker(LongSupplier clockMs, long timeoutMs, LagListener listener) {
    this(clockMs, timeoutMs, timeoutMs, listener, ChangeTracing.NONE);
  }

  public FreshnessTracker(
      LongSupplier clockMs,
      long timeoutMs,
      long sloThresholdMs,
      LagListener listener,
      ChangeTracing tracing) {
    if (timeoutMs <= 0) {
      throw new IllegalArgumentException("timeoutMs must be positive");
    }
    if (sloThresholdMs <= 0 || sloThresholdMs > timeoutMs) {
      throw new IllegalArgumentException("sloThresholdMs must be within 1..timeoutMs");
    }
    this.clockMs = clockMs;
    this.timeoutMs = timeoutMs;
    this.sloThresholdMs = sloThresholdMs;
    this.listener = listener;
    this.tracing = tracing;
    for (Lane lane : Lane.values()) {
      stats.put(lane, new LagStats());
      withinSlo.put(lane, new AtomicLong());
      late.put(lane, new AtomicLong());
    }
  }

  /**
   * Starts tracking a change. If the product already has a pending probe, the older one is kept,
   * since it resolves no later than the new one.
   *
   * @return true if a new probe was registered
   */
  public boolean track(Product event) {
    return track(event, Context.root());
  }

  /** Starts tracking a change and keeps the trace context it arrived with. */
  public boolean track(Product event, Context trace) {
    return pending.putIfAbsent(
            event.productId(),
            new Pending(event.version(), event.eventTsMs(), event.lane(), false, trace))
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
        if (!p.late()) {
          countOutcome(p.lane(), lag <= sloThresholdMs);
        }
        tracing.record(
            "searchable",
            p.trace(),
            p.eventTsMs(),
            now,
            Attributes.builder()
                .put("product.id", v.productId())
                .put("freshness.lane", p.lane().name().toLowerCase(java.util.Locale.ROOT))
                .put("freshness.version", p.version())
                .put("freshness.lag_ms", lag)
                .put("freshness.late", p.late() || lag > sloThresholdMs)
                .build());
        resolved++;
      }
    }
    return resolved;
  }

  /**
   * Marks probes past the SLO threshold as late, and drops and counts probes past the timeout.
   *
   * @return the number of probes that timed out
   */
  public int expire() {
    long now = clockMs.getAsLong();
    int expired = 0;
    for (Map.Entry<String, Pending> e : pending.entrySet()) {
      Pending p = e.getValue();
      long age = now - p.eventTsMs();
      if (age > timeoutMs) {
        if (pending.remove(e.getKey(), p)) {
          if (!p.late()) {
            countOutcome(p.lane(), false);
          }
          stats.get(p.lane()).timeout();
          listener.onTimeout(p.lane());
          expired++;
        }
      } else if (age > sloThresholdMs
          && !p.late()
          && pending.replace(e.getKey(), p, p.markedLate())) {
        countOutcome(p.lane(), false);
      }
    }
    return expired;
  }

  private void countOutcome(Lane lane, boolean within) {
    (within ? withinSlo : late).get(lane).incrementAndGet();
    listener.onSloOutcome(lane, within);
  }

  public LagStats.Summary summary(Lane lane) {
    return stats.get(lane).summary();
  }

  public SloCounts slo(Lane lane) {
    return new SloCounts(withinSlo.get(lane).get(), late.get(lane).get());
  }
}
