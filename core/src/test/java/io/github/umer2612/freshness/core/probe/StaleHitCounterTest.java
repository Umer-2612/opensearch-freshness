package io.github.umer2612.freshness.core.probe;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.TestProducts;
import io.github.umer2612.freshness.core.opensearch.ReadQueries.Visible;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class StaleHitCounterTest {

  @Test
  void countsHitsOlderThanTheNewestProducedVersion() {
    StaleHitCounter counter = new StaleHitCounter(10);
    counter.observeProduced(TestProducts.product("a", 100, 5, Lane.HOT));
    counter.observeProduced(TestProducts.product("a", 100, 3, Lane.BULK));
    counter.observeProduced(TestProducts.product("b", 100, 2, Lane.HOT));
    counter.observeProduced(TestProducts.product("c", 100, 2, Lane.HOT));

    Map<String, Long> expected = counter.expectedFor(List.of("a", "b", "c", "unknown"));
    counter.check(expected, Map.of("a", new Visible("a", 4, 0), "b", new Visible("b", 2, 0)));

    assertThat(expected).containsEntry("a", 5L).doesNotContainKey("unknown");
    assertThat(counter.checked()).isEqualTo(2);
    assertThat(counter.stale()).isEqualTo(1);
    assertThat(counter.missing()).isEqualTo(1);
    assertThat(counter.rate()).isEqualTo(0.5);
  }

  @Test
  void samplesOnlyFromRecentHotChangesAndWrapsAround() {
    StaleHitCounter counter = new StaleHitCounter(2);
    assertThat(counter.sample(5, new SplittableRandom(1))).isEmpty();
    assertThat(counter.rate()).isNull();

    counter.observeProduced(TestProducts.product("bulk", 1, 1, Lane.BULK));
    counter.observeProduced(TestProducts.product("a", 1, 1, Lane.HOT));
    counter.observeProduced(TestProducts.product("b", 1, 1, Lane.HOT));
    counter.observeProduced(TestProducts.product("c", 1, 1, Lane.HOT));

    List<String> sample = counter.sample(50, new SplittableRandom(1));
    assertThat(sample).containsExactlyInAnyOrder("b", "c");
  }
}
