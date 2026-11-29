package io.github.umer2612.freshness.catalogloader;

import io.github.umer2612.freshness.core.BenchConfig;
import io.github.umer2612.freshness.core.Catalog;
import io.github.umer2612.freshness.core.KafkaTopics;
import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Product;
import io.github.umer2612.freshness.core.Strategy;
import io.github.umer2612.freshness.core.opensearch.IndexAdmin;
import io.github.umer2612.freshness.core.opensearch.OpenSearchHttp;
import io.github.umer2612.freshness.core.sim.KafkaEventSink;
import java.nio.file.Path;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

@Component
class CatalogLoadRunner implements CommandLineRunner {
  private static final Logger LOG = LoggerFactory.getLogger(CatalogLoadRunner.class);
  private final LoaderProperties props;

  CatalogLoadRunner(LoaderProperties props) {
    this.props = props;
  }

  @Override
  public void run(String... args) {
    Strategy strategy = Strategy.parse(props.strategy());
    List<Product> catalog = Catalog.load(Path.of(props.catalogPath()), props.limit());
    if (props.reset()) {
      reset(strategy);
    }
    if (!props.load()) {
      return;
    }
    long start = System.nanoTime();
    try (KafkaEventSink sink = new KafkaEventSink(props.kafkaBootstrap(), strategy)) {
      for (Product p : catalog) {
        sink.send(Lane.BULK, p);
      }
      sink.flush();
      if (sink.failures() > 0) {
        throw new IllegalStateException(
            sink.failures() + " catalog messages failed to send", sink.lastFailure());
      }
    }
    LOG.info(
        "loaded {} products into {} in {} ms",
        catalog.size(),
        strategy.bulkTopic(),
        (System.nanoTime() - start) / 1_000_000);
  }

  private void reset(Strategy strategy) {
    BenchConfig config =
        new BenchConfig(
            strategy,
            props.refreshInterval(),
            BenchConfig.Replication.parse(props.replication()),
            props.kafkaBootstrapForOpensearch());
    IndexAdmin admin = new IndexAdmin(new OpenSearchHttp(props.opensearchUrl()));
    admin.dropAll();
    KafkaTopics.recreate(props.kafkaBootstrap(), 1);
    admin.create(config);
    LOG.info("reset done: {}", config);
  }
}
