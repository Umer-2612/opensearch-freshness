package io.github.umer2612.freshness.pushindexer;

import io.github.umer2612.freshness.core.Strategy;
import io.github.umer2612.freshness.core.opensearch.OpenSearchHttp;
import io.github.umer2612.freshness.core.push.PushIndexer;
import io.github.umer2612.freshness.core.trace.ChangeTracing;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.concurrent.TimeUnit;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/** Runs the indexer on its own thread and stops it cleanly on shutdown. */
@Component
class IndexerLifecycle implements SmartLifecycle {
  private static final long JOIN_TIMEOUT_MS = 10_000;
  private final PushIndexer indexer;
  private Thread thread;

  IndexerLifecycle(IndexerProperties props, MeterRegistry registry) {
    Timer bulkTimer =
        Timer.builder("push.bulk.duration").publishPercentiles(0.5, 0.99).register(registry);
    Counter applied = registry.counter("push.items", "outcome", "applied");
    Counter stale = registry.counter("push.items", "outcome", "stale");
    Counter failed = registry.counter("push.items", "outcome", "failed");
    this.indexer =
        new PushIndexer(
            Strategy.parse(props.strategy()),
            props.kafkaBootstrap(),
            new OpenSearchHttp(props.opensearchUrl()),
            props.maxPollRecords(),
            (nanos, result) -> {
              bulkTimer.record(nanos, TimeUnit.NANOSECONDS);
              applied.increment(result.applied());
              stale.increment(result.stale());
              failed.increment(result.failed());
            },
            ChangeTracing.global());
  }

  @Override
  public void start() {
    thread = Thread.ofPlatform().name("push-indexer").start(indexer);
  }

  @Override
  public void stop() {
    indexer.stop();
    try {
      thread.join(JOIN_TIMEOUT_MS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public boolean isRunning() {
    return thread != null && thread.isAlive();
  }
}
