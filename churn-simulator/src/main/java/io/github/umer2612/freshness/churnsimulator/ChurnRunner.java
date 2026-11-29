package io.github.umer2612.freshness.churnsimulator;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.umer2612.freshness.core.Catalog;
import io.github.umer2612.freshness.core.Strategy;
import io.github.umer2612.freshness.core.VersionClock;
import io.github.umer2612.freshness.core.sim.ChurnEngine;
import io.github.umer2612.freshness.core.sim.KafkaEventSink;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

@Component
class ChurnRunner implements CommandLineRunner {
  private final SimulatorProperties props;
  private final MeterRegistry registry;

  ChurnRunner(SimulatorProperties props, MeterRegistry registry) {
    this.props = props;
    this.registry = registry;
  }

  @Override
  public void run(String... args) throws InterruptedException, IOException {
    Strategy strategy = Strategy.parse(props.strategy());
    try (KafkaEventSink sink = new KafkaEventSink(props.kafkaBootstrap(), strategy)) {
      ChurnEngine engine =
          new ChurnEngine(
              Catalog.load(Path.of(props.catalogPath()), props.limit()),
              props.zipfExponent(),
              props.seed(),
              sink,
              VersionClock.system(),
              System::currentTimeMillis);
      FunctionCounter.builder("churn.events", engine, ChurnEngine::hotSent)
          .tag("lane", "hot")
          .register(registry);
      FunctionCounter.builder("churn.events", engine, ChurnEngine::bulkSent)
          .tag("lane", "bulk")
          .register(registry);
      FunctionCounter.builder("churn.send.failures", sink, KafkaEventSink::failures)
          .register(registry);
      engine.run(props.hotRate(), props.bulkRate(), props.duration());
      if (sink.failures() > 0) {
        throw new IllegalStateException(
            sink.failures() + " events failed to send", sink.lastFailure());
      }
      writeSummary(engine);
    }
  }

  private void writeSummary(ChurnEngine engine) throws IOException {
    Path out = Path.of(props.output());
    if (out.getParent() != null) {
      Files.createDirectories(out.getParent());
    }
    new ObjectMapper()
        .writeValue(
            out.toFile(),
            Map.of(
                "hot_sent", engine.hotSent(),
                "bulk_sent", engine.bulkSent(),
                "hot_rate", props.hotRate(),
                "bulk_rate", props.bulkRate(),
                "zipf_exponent", props.zipfExponent()));
  }
}
