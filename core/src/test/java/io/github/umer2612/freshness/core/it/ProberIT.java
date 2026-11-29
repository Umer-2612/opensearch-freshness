package io.github.umer2612.freshness.core.it;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Product;
import io.github.umer2612.freshness.core.Strategy;
import io.github.umer2612.freshness.core.TestProducts;
import io.github.umer2612.freshness.core.probe.FreshnessProbe;
import io.github.umer2612.freshness.core.probe.FreshnessTracker;
import io.github.umer2612.freshness.core.probe.LagStats;
import io.github.umer2612.freshness.core.probe.ProbeSettings;
import io.github.umer2612.freshness.core.sim.KafkaEventSink;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Drives the real probe against OpenSearch with a hand-set clock, so the lag is exact. */
@Tag("integration")
class ProberIT {

  @Test
  void probeReportsLagFromTheInjectedClock() throws Exception {
    Strategy strategy = Strategy.PULL_FULL;
    Stack.reset(strategy, "200ms");
    AtomicLong clock = new AtomicLong(10_000);
    FreshnessProbe probe =
        new FreshnessProbe(
            strategy,
            Stack.kafka(),
            Stack.client(),
            ProbeSettings.defaults(),
            clock::get,
            FreshnessTracker.LagListener.NONE);
    Product change = new Product("p1", "t", "b", "c", "d", "x", 500, 3, 5, 10_000, Lane.HOT);

    probe.tracker().track(change);
    probe.pollOnce();
    assertThat(probe.tracker().pendingCount()).isEqualTo(1);

    try (KafkaEventSink sink = new KafkaEventSink(Stack.kafka(), strategy)) {
      sink.send(Lane.HOT, change);
      sink.send(Lane.HOT, TestProducts.product("other", 1, 1, Lane.HOT));
      sink.flush();
    }
    Stack.awaitVersion(strategy, "p1", 5, Duration.ofSeconds(60));
    clock.set(10_420);
    probe.pollOnce();

    LagStats.Summary hot = probe.result().hot();
    assertThat(hot.count()).isEqualTo(1);
    assertThat(hot.p50()).isEqualTo(420);
    assertThat(hot.timeouts()).isZero();
    assertThat(probe.tracker().pendingCount()).isZero();
  }

  @Test
  void probeRunMeasuresLiveChangesAndStaleHits() throws Exception {
    Strategy strategy = Strategy.PULL_LANES;
    Stack.reset(strategy, "200ms");
    FreshnessProbe probe =
        new FreshnessProbe(
            strategy,
            Stack.kafka(),
            Stack.client(),
            new ProbeSettings(20, 1.0, 1.0, 100, 30_000, 50, 10),
            System::currentTimeMillis,
            FreshnessTracker.LagListener.NONE);
    Thread runner =
        Thread.ofPlatform()
            .start(() -> {
              try {
                probe.run(Duration.ofSeconds(8));
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
            });
    Thread.sleep(2_000);
    try (KafkaEventSink sink = new KafkaEventSink(Stack.kafka(), strategy)) {
      for (int i = 0; i < 20; i++) {
        sink.send(
            Lane.HOT,
            new Product(
                "p" + i,
                "",
                "",
                "",
                "",
                "",
                100 + i,
                1,
                10 + i,
                System.currentTimeMillis(),
                Lane.HOT));
      }
      sink.flush();
    }
    runner.join();

    FreshnessProbe.Result result = probe.result();
    assertThat(result.hot().count()).isEqualTo(20);
    assertThat(result.hot().p99()).isPositive().isLessThan(30_000);
    assertThat(result.staleChecked()).isPositive();
    assertThat(result.searchErrors()).isZero();
  }
}
