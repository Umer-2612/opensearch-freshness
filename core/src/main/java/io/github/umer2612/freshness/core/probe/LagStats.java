package io.github.umer2612.freshness.core.probe;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Keeps every lag sample so that percentiles are exact rather than bucketed. */
public final class LagStats {
  private final List<Long> samples = new ArrayList<>();
  private long timeouts;

  /** Percentile summary in milliseconds. Fields are null when there were no samples. */
  public record Summary(
      long count, long timeouts, Long p50, Long p90, Long p99, Long max, Double mean) {}

  public synchronized void record(long lagMs) {
    samples.add(Math.max(0, lagMs));
  }

  public synchronized void timeout() {
    timeouts++;
  }

  public synchronized Summary summary() {
    if (samples.isEmpty()) {
      return new Summary(0, timeouts, null, null, null, null, null);
    }
    long[] sorted = samples.stream().mapToLong(Long::longValue).toArray();
    Arrays.sort(sorted);
    double mean = Arrays.stream(sorted).average().orElse(0);
    return new Summary(
        sorted.length,
        timeouts,
        percentile(sorted, 50),
        percentile(sorted, 90),
        percentile(sorted, 99),
        sorted[sorted.length - 1],
        Math.round(mean * 10) / 10.0);
  }

  /** Nearest-rank percentile on a sorted array. */
  static long percentile(long[] sorted, double pct) {
    if (sorted.length == 0) {
      throw new IllegalArgumentException("no samples");
    }
    int rank = (int) Math.ceil(pct / 100.0 * sorted.length);
    return sorted[Math.clamp(rank - 1, 0, sorted.length - 1)];
  }
}
