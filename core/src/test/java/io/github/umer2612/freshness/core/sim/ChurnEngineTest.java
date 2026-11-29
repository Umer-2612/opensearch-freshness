package io.github.umer2612.freshness.core.sim;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Product;
import io.github.umer2612.freshness.core.TestProducts;
import io.github.umer2612.freshness.core.VersionClock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class ChurnEngineTest {

  private static final class ListSink implements EventSink {
    final List<Product> sent = Collections.synchronizedList(new ArrayList<>());

    @Override
    public void send(Lane lane, Product product) {
      sent.add(product);
    }
  }

  private final AtomicLong clock = new AtomicLong(1_000_000);
  private final ListSink sink = new ListSink();

  private ChurnEngine engine(int size) {
    return new ChurnEngine(
        TestProducts.catalog(size), 1.0, 5, sink, new VersionClock(clock::get), clock::get);
  }

  @Test
  void hotChangesMovePriceAndCarryIncreasingVersions() {
    ChurnEngine engine = engine(100);
    SplittableRandom random = new SplittableRandom(3);
    long lastVersion = 0;

    for (int i = 0; i < 1_000; i++) {
      Product p = engine.nextHot(random);
      assertThat(p.lane()).isEqualTo(Lane.HOT);
      assertThat(p.version()).isGreaterThan(lastVersion);
      assertThat(p.eventTsMs()).isEqualTo(clock.get());
      lastVersion = p.version();
    }
    assertThat(engine.hotSent()).isEqualTo(1_000);
  }

  @Test
  void hotLaneConcentratesOnFewProducts() {
    ChurnEngine engine = engine(1_000);
    SplittableRandom random = new SplittableRandom(11);
    Map<String, Integer> hits = new HashMap<>();

    for (int i = 0; i < 20_000; i++) {
      hits.merge(engine.nextHot(random).productId(), 1, Integer::sum);
    }

    int top10 =
        hits.values().stream().sorted(Collections.reverseOrder()).limit(10).mapToInt(i -> i).sum();
    // With s=1 and n=1000 the top 10 ranks hold about 39% of the mass.
    assertThat(top10 / 20_000.0).isBetween(0.35, 0.43);
    assertThat(engine.current(engine.hottestIndex()).productId())
        .isEqualTo(
            hits.entrySet().stream().max(Map.Entry.comparingByValue()).orElseThrow().getKey());
  }

  @Test
  void bulkLaneWalksTheCatalogAndKeepsCurrentPrice() {
    ChurnEngine engine = engine(3);
    Product hot = engine.nextHot(new SplittableRandom(1));

    List<String> ids = new ArrayList<>();
    for (long cursor = 0; cursor < 6; cursor++) {
      Product p = engine.nextBulk(cursor);
      ids.add(p.productId());
      assertThat(p.lane()).isEqualTo(Lane.BULK);
      if (p.productId().equals(hot.productId())) {
        assertThat(p.priceCents()).isEqualTo(hot.priceCents());
        assertThat(p.version()).isGreaterThan(hot.version());
      }
    }
    assertThat(ids).containsExactly("P0", "P1", "P2", "P0", "P1", "P2");
  }

  @Test
  void priceAlwaysChangesAndStaysAboveFloor() {
    SplittableRandom random = new SplittableRandom(2);
    for (int i = 0; i < 10_000; i++) {
      long next = ChurnEngine.nextPrice(100, random);
      assertThat(next).isNotEqualTo(100).isGreaterThanOrEqualTo(99);
      assertThat(ChurnEngine.nextStock(0, random)).isBetween(0, 500);
    }
  }

  @Test
  void runProducesBothLanesForTheDuration() throws InterruptedException {
    ChurnEngine engine =
        new ChurnEngine(
            TestProducts.catalog(50),
            1.0,
            5,
            sink,
            VersionClock.system(),
            System::currentTimeMillis);

    engine.run(200, 100, Duration.ofMillis(500));

    assertThat(engine.hotSent()).isBetween(60L, 120L);
    assertThat(engine.bulkSent()).isBetween(30L, 60L);
    assertThat(sink.sent).hasSize((int) (engine.hotSent() + engine.bulkSent()));
  }

  @Test
  void shuffledRanksArePermutations() {
    int[] ranks = ChurnEngine.shuffledRanks(100, 4);
    assertThat(ranks).hasSize(100);
    assertThat(java.util.Arrays.stream(ranks).sorted().toArray())
        .isEqualTo(java.util.stream.IntStream.range(0, 100).toArray());
  }
}
