package io.github.umer2612.freshness.core.probe;

/**
 * Tuning for the freshness probe.
 *
 * @param pollIntervalMs how often pending changes are searched for; this bounds lag resolution
 * @param hotSampleRate share of hot-lane events to track, 0..1
 * @param bulkSampleRate share of bulk-lane events to track, 0..1
 * @param maxPending cap on concurrently tracked changes
 * @param timeoutMs a change not visible after this long counts as a timeout
 * @param staleIntervalMs how often a stale-hit check runs
 * @param staleBatch products per stale-hit check
 * @param sloThresholdMs a change that takes longer than this to become searchable counts against
 *     the freshness SLO; must not exceed the timeout
 */
public record ProbeSettings(
    long pollIntervalMs,
    double hotSampleRate,
    double bulkSampleRate,
    int maxPending,
    long timeoutMs,
    long staleIntervalMs,
    int staleBatch,
    long sloThresholdMs) {

  public ProbeSettings {
    if (pollIntervalMs <= 0 || staleIntervalMs <= 0 || timeoutMs <= 0) {
      throw new IllegalArgumentException("intervals and timeout must be positive");
    }
    if (hotSampleRate < 0 || hotSampleRate > 1 || bulkSampleRate < 0 || bulkSampleRate > 1) {
      throw new IllegalArgumentException("sample rates must be within 0..1");
    }
    if (maxPending <= 0 || staleBatch <= 0) {
      throw new IllegalArgumentException("maxPending and staleBatch must be positive");
    }
    if (sloThresholdMs <= 0 || sloThresholdMs > timeoutMs) {
      throw new IllegalArgumentException("sloThresholdMs must be within 1..timeoutMs");
    }
  }

  /** Settings without an SLO threshold: only timeouts count as late. */
  public ProbeSettings(
      long pollIntervalMs,
      double hotSampleRate,
      double bulkSampleRate,
      int maxPending,
      long timeoutMs,
      long staleIntervalMs,
      int staleBatch) {
    this(
        pollIntervalMs,
        hotSampleRate,
        bulkSampleRate,
        maxPending,
        timeoutMs,
        staleIntervalMs,
        staleBatch,
        timeoutMs);
  }

  public static ProbeSettings defaults() {
    return new ProbeSettings(25, 0.2, 0.02, 2_000, 120_000, 200, 25);
  }
}
