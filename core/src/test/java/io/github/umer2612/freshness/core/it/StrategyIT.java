package io.github.umer2612.freshness.core.it;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Strategy;
import io.github.umer2612.freshness.core.TestProducts;
import io.github.umer2612.freshness.core.opensearch.ReadQueries.Visible;
import io.github.umer2612.freshness.core.push.PushIndexer;
import io.github.umer2612.freshness.core.sim.KafkaEventSink;
import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** End-to-end checks that run once per strategy against real Kafka and OpenSearch. */
@Tag("integration")
class StrategyIT {
  private static final Duration TIMEOUT = Duration.ofSeconds(60);
  private PushIndexer indexer;
  private Thread indexerThread;

  private void start(Strategy strategy) {
    Stack.reset(strategy, "200ms");
    if (!strategy.isPull()) {
      indexer =
          new PushIndexer(strategy, Stack.kafka(), Stack.client(), 500, PushIndexer.Listener.NONE);
      indexerThread = Thread.ofPlatform().name("it-indexer").start(indexer);
    }
  }

  @AfterEach
  void stopIndexer() throws InterruptedException {
    if (indexer != null) {
      indexer.stop();
      indexerThread.join(10_000);
      indexer = null;
    }
  }

  @ParameterizedTest
  @EnumSource(Strategy.class)
  void hotChangeBecomesSearchable(Strategy strategy) throws Exception {
    start(strategy);
    try (KafkaEventSink sink = new KafkaEventSink(Stack.kafka(), strategy)) {
      sink.send(Lane.BULK, TestProducts.product("p1", 1_000, 1, Lane.BULK));
      sink.flush();
      Stack.awaitVersion(strategy, "p1", 1, TIMEOUT);

      sink.send(Lane.HOT, TestProducts.product("p1", 1_234, 2, Lane.HOT));
      sink.flush();
      Visible visible = Stack.awaitVersion(strategy, "p1", 2, TIMEOUT);

      assertThat(visible.priceCents()).isEqualTo(1_234);
    }
  }

  @ParameterizedTest
  @EnumSource(Strategy.class)
  void outOfOrderEventIsDropped(Strategy strategy) throws Exception {
    start(strategy);
    try (KafkaEventSink sink = new KafkaEventSink(Stack.kafka(), strategy)) {
      sink.send(Lane.HOT, TestProducts.product("p1", 2_000, 200, Lane.HOT));
      sink.send(Lane.HOT, TestProducts.product("p1", 1_000, 100, Lane.HOT));
      // The marker goes on the same lane after the stale event, so once it is visible the stale
      // event has been processed too.
      sink.send(Lane.HOT, TestProducts.product("marker", 1, 1, Lane.HOT));
      sink.flush();

      Stack.awaitVersion(strategy, "marker", 1, TIMEOUT);
      Visible p1 = Stack.lookup(strategy, "p1");

      assertThat(p1.version()).isEqualTo(200);
      assertThat(p1.priceCents()).isEqualTo(2_000);
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Strategy.class,
      names = {"PUSH_PARTIAL", "PULL_LANES"})
  void staleBulkResendDoesNotOverwriteNewerHotChange(Strategy strategy) throws Exception {
    start(strategy);
    try (KafkaEventSink sink = new KafkaEventSink(Stack.kafka(), strategy)) {
      sink.send(Lane.HOT, TestProducts.product("p1", 2_000, 200, Lane.HOT));
      sink.flush();
      Stack.awaitVersion(strategy, "p1", 200, TIMEOUT);

      sink.send(Lane.BULK, TestProducts.product("p1", 1_000, 100, Lane.BULK));
      sink.send(Lane.BULK, TestProducts.product("marker", 1, 1, Lane.BULK));
      sink.flush();
      Stack.awaitVersion(strategy, "marker", 1, TIMEOUT);

      assertThat(Stack.lookup(strategy, "p1").priceCents()).isEqualTo(2_000);
    }
  }
}
