package io.github.umer2612.freshness.core;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Hands out strictly increasing versions derived from wall-clock microseconds.
 *
 * <p>Time-based versions stay ordered across restarts of the producer, and they are always far
 * above the version 1 that the initial catalog load uses.
 */
public final class VersionClock {
  private final LongSupplier clockMs;
  private final AtomicLong last = new AtomicLong();

  public VersionClock(LongSupplier clockMs) {
    this.clockMs = clockMs;
  }

  public static VersionClock system() {
    return new VersionClock(System::currentTimeMillis);
  }

  public long next() {
    long candidate = clockMs.getAsLong() * 1_000L;
    return last.updateAndGet(prev -> Math.max(prev + 1, candidate));
  }
}
