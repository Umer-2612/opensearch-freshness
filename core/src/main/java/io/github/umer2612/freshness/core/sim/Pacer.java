package io.github.umer2612.freshness.core.sim;

import java.util.concurrent.locks.LockSupport;
import java.util.function.LongSupplier;

/**
 * Spaces events evenly at a fixed rate. It catches up after a stall instead of dropping events, so
 * the produced count over a run matches rate times duration.
 */
public final class Pacer {
  private final long intervalNanos;
  private final LongSupplier nanoClock;
  private long next;

  public Pacer(double perSecond, LongSupplier nanoClock) {
    if (perSecond <= 0 || Double.isNaN(perSecond)) {
      throw new IllegalArgumentException("rate must be positive");
    }
    this.intervalNanos = Math.max(1L, (long) (1_000_000_000L / perSecond));
    this.nanoClock = nanoClock;
    this.next = nanoClock.getAsLong();
  }

  public static Pacer system(double perSecond) {
    return new Pacer(perSecond, System::nanoTime);
  }

  public long intervalNanos() {
    return intervalNanos;
  }

  /** Blocks until the next slot. Returns how many nanoseconds it waited. */
  public long awaitNext() {
    long now = nanoClock.getAsLong();
    long wait = next - now;
    if (wait > 0) {
      LockSupport.parkNanos(wait);
    }
    next += intervalNanos;
    return Math.max(wait, 0);
  }
}
