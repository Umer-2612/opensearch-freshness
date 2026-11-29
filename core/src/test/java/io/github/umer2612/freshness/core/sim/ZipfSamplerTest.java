package io.github.umer2612.freshness.core.sim;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import java.util.SplittableRandom;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class ZipfSamplerTest {

  @Test
  void probabilitiesSumToOneAndDecreaseWithRank() {
    ZipfSampler zipf = new ZipfSampler(1_000, 1.0);

    double total = IntStream.range(0, 1_000).mapToDouble(zipf::probability).sum();

    assertThat(total).isCloseTo(1.0, within(1e-9));
    for (int k = 1; k < 1_000; k++) {
      assertThat(zipf.probability(k)).isLessThan(zipf.probability(k - 1));
    }
  }

  @Test
  void rankOneIsTwiceAsLikelyAsRankTwoWhenExponentIsOne() {
    ZipfSampler zipf = new ZipfSampler(500, 1.0);

    assertThat(zipf.probability(0) / zipf.probability(1)).isCloseTo(2.0, within(1e-9));
  }

  @Test
  void empiricalFrequenciesMatchTheDistribution() {
    ZipfSampler zipf = new ZipfSampler(10_000, 1.1);
    SplittableRandom random = new SplittableRandom(1);
    int samples = 400_000;
    int[] counts = new int[10_000];

    for (int i = 0; i < samples; i++) {
      counts[zipf.sample(random)]++;
    }

    for (int rank : new int[] {0, 1, 9, 99}) {
      double expected = zipf.probability(rank) * samples;
      // Four standard deviations of a binomial count keeps the test stable across seeds.
      double tolerance = 4 * Math.sqrt(expected);
      assertThat((double) counts[rank]).isCloseTo(expected, within(tolerance));
    }
  }

  @Test
  void topOnePercentTakesMostOfTheTrafficAtHighSkew() {
    ZipfSampler zipf = new ZipfSampler(50_000, 1.0);

    assertThat(zipf.topShare(500)).isBetween(0.55, 0.65);
    assertThat(zipf.topShare(50_000)).isEqualTo(1.0);
    assertThat(zipf.topShare(0)).isZero();
  }

  @Test
  void exponentZeroIsUniform() {
    ZipfSampler zipf = new ZipfSampler(4, 0.0);

    for (int k = 0; k < 4; k++) {
      assertThat(zipf.probability(k)).isCloseTo(0.25, within(1e-12));
    }
  }

  @Test
  void samplesAlwaysStayInRange() {
    ZipfSampler zipf = new ZipfSampler(3, 2.0);
    SplittableRandom random = new SplittableRandom(9);

    for (int i = 0; i < 10_000; i++) {
      assertThat(zipf.sample(random)).isBetween(0, 2);
    }
  }

  @Test
  void rejectsInvalidArguments() {
    assertThatThrownBy(() -> new ZipfSampler(0, 1.0)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ZipfSampler(10, -1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ZipfSampler(10, Double.NaN))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
