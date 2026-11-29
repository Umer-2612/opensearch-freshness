package io.github.umer2612.freshness.core.sim;

import java.util.Arrays;
import java.util.random.RandomGenerator;

/**
 * Samples ranks 0..n-1 where rank k has probability proportional to 1 / (k + 1)^s.
 *
 * <p>The cumulative distribution is precomputed once, so each sample is a binary search. For the
 * catalog sizes used here (up to a few hundred thousand items) the table is a few megabytes.
 */
public final class ZipfSampler {
  private final double[] cdf;
  private final double exponent;

  public ZipfSampler(int n, double exponent) {
    if (n <= 0) {
      throw new IllegalArgumentException("n must be positive");
    }
    if (exponent < 0 || Double.isNaN(exponent)) {
      throw new IllegalArgumentException("exponent must be >= 0");
    }
    this.exponent = exponent;
    this.cdf = new double[n];
    double total = 0;
    for (int k = 0; k < n; k++) {
      total += weight(k);
      cdf[k] = total;
    }
    for (int k = 0; k < n; k++) {
      cdf[k] /= total;
    }
    cdf[n - 1] = 1.0;
  }

  public int size() {
    return cdf.length;
  }

  public double exponent() {
    return exponent;
  }

  /** Exact probability of a rank, useful for tests and for reporting the hot-set share. */
  public double probability(int rank) {
    double prev = rank == 0 ? 0 : cdf[rank - 1];
    return cdf[rank] - prev;
  }

  /** Share of all samples that land in the top {@code k} ranks. */
  public double topShare(int k) {
    if (k <= 0) {
      return 0;
    }
    return cdf[Math.min(k, cdf.length) - 1];
  }

  public int sample(RandomGenerator random) {
    double u = random.nextDouble();
    int idx = Arrays.binarySearch(cdf, u);
    int rank = idx >= 0 ? idx : -idx - 1;
    return Math.min(rank, cdf.length - 1);
  }

  private double weight(int rank) {
    return 1.0 / Math.pow(rank + 1.0, exponent);
  }
}
