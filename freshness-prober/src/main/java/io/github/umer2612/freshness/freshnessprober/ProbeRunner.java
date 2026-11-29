package io.github.umer2612.freshness.freshnessprober;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Strategy;
import io.github.umer2612.freshness.core.opensearch.OpenSearchHttp;
import io.github.umer2612.freshness.core.probe.FreshnessProbe;
import io.github.umer2612.freshness.core.probe.FreshnessTracker;
import io.github.umer2612.freshness.core.probe.ProbeSettings;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

@Component
class ProbeRunner implements CommandLineRunner {
  private static final Logger LOG = LoggerFactory.getLogger(ProbeRunner.class);
  private final ProberProperties props;
  private final MeterRegistry registry;

  ProbeRunner(ProberProperties props, MeterRegistry registry) {
    this.props = props;
    this.registry = registry;
  }

  @Override
  public void run(String... args) throws InterruptedException, IOException {
    ProbeSettings settings =
        new ProbeSettings(
            props.pollIntervalMs(),
            props.hotSampleRate(),
            props.bulkSampleRate(),
            props.maxPending(),
            props.timeoutMs(),
            props.staleIntervalMs(),
            props.staleBatch());
    FreshnessProbe probe =
        new FreshnessProbe(
            Strategy.parse(props.strategy()),
            props.kafkaBootstrap(),
            new OpenSearchHttp(props.opensearchUrl()),
            settings,
            System::currentTimeMillis,
            metricsListener());
    FunctionCounter.builder("freshness.stale.checked", probe.staleHits(), s -> s.checked())
        .register(registry);
    FunctionCounter.builder("freshness.stale.hits", probe.staleHits(), s -> s.stale())
        .register(registry);
    FreshnessProbe.Result result = probe.run(props.duration());
    write(result);
  }

  private FreshnessTracker.LagListener metricsListener() {
    Map<Lane, Timer> timers = new EnumMap<>(Lane.class);
    Map<Lane, Counter> timeouts = new EnumMap<>(Lane.class);
    for (Lane lane : Lane.values()) {
      String tag = lane.name().toLowerCase(Locale.ROOT);
      timers.put(
          lane,
          Timer.builder("freshness.lag")
              .tag("lane", tag)
              .publishPercentileHistogram()
              .minimumExpectedValue(Duration.ofMillis(1))
              .maximumExpectedValue(Duration.ofMinutes(2))
              .register(registry));
      timeouts.put(lane, registry.counter("freshness.timeouts", "lane", tag));
    }
    return new FreshnessTracker.LagListener() {
      @Override
      public void onLag(Lane lane, long lagMs) {
        timers.get(lane).record(Duration.ofMillis(Math.max(0, lagMs)));
      }

      @Override
      public void onTimeout(Lane lane) {
        timeouts.get(lane).increment();
      }
    };
  }

  private void write(FreshnessProbe.Result result) throws IOException {
    Path out = Path.of(props.output());
    if (out.getParent() != null) {
      Files.createDirectories(out.getParent());
    }
    new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT).writeValue(out.toFile(), result);
    LOG.info("probe summary written to {}: {}", out, result);
  }
}
