package io.github.umer2612.freshness.core.it;

import io.github.umer2612.freshness.core.BenchConfig;
import io.github.umer2612.freshness.core.KafkaTopics;
import io.github.umer2612.freshness.core.Strategy;
import io.github.umer2612.freshness.core.opensearch.IndexAdmin;
import io.github.umer2612.freshness.core.opensearch.OpenSearchHttp;
import io.github.umer2612.freshness.core.opensearch.ReadQueries;
import io.github.umer2612.freshness.core.opensearch.ReadQueries.Visible;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.opensearch.testcontainers.OpenSearchContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * One Kafka and one OpenSearch container shared by every integration test in the JVM.
 *
 * <p>The OpenSearch image is built from {@code docker/opensearch/Dockerfile}, the same image that
 * {@code docker compose} runs, so the tests exercise the real {@code ingestion-kafka} plugin.
 */
final class Stack {
  static final String KAFKA_ALIAS_BOOTSTRAP = "kafka:19092";
  private static final Network NETWORK = Network.newNetwork();
  static final KafkaContainer KAFKA =
      new KafkaContainer(DockerImageName.parse("apache/kafka:4.1.1"))
          .withNetwork(NETWORK)
          .withNetworkAliases("kafka")
          .withListener(KAFKA_ALIAS_BOOTSTRAP);
  static final OpenSearchContainer<?> OPENSEARCH;

  static {
    String image =
        new ImageFromDockerfile("opensearch-freshness/opensearch-it", false)
            .withFileFromPath(".", Path.of("..", "docker", "opensearch").toAbsolutePath())
            .get();
    OPENSEARCH =
        new OpenSearchContainer<>(
                DockerImageName.parse(image)
                    .asCompatibleSubstituteFor("opensearchproject/opensearch"))
            .withNetwork(NETWORK)
            .withEnv("OPENSEARCH_JAVA_OPTS", "-Xms1g -Xmx1g")
            .withStartupTimeout(Duration.ofMinutes(3));
    KAFKA.start();
    OPENSEARCH.start();
  }

  private Stack() {}

  static String kafka() {
    return KAFKA.getBootstrapServers();
  }

  static OpenSearchHttp client() {
    return new OpenSearchHttp(OPENSEARCH.getHttpHostAddress());
  }

  /** Drops indices, recreates topics, and creates the indices for the strategy. */
  static void reset(Strategy strategy, String refresh) {
    IndexAdmin admin = new IndexAdmin(client());
    admin.dropAll();
    KafkaTopics.recreate(kafka(), 1);
    admin.create(
        new BenchConfig(strategy, refresh, BenchConfig.Replication.SEGMENT, KAFKA_ALIAS_BOOTSTRAP));
  }

  static Visible lookup(Strategy strategy, String id) {
    Map<String, Visible> visible =
        ReadQueries.parse(
            client().post(ReadQueries.searchPath(), ReadQueries.byIds(strategy, List.of(id))));
    return visible.get(id);
  }

  /** Polls search until the product shows at least {@code version}, or fails after a timeout. */
  static Visible awaitVersion(Strategy strategy, String id, long version, Duration timeout)
      throws InterruptedException {
    long deadline = System.nanoTime() + timeout.toNanos();
    Visible last = null;
    while (System.nanoTime() < deadline) {
      last = lookup(strategy, id);
      if (last != null && last.version() >= version) {
        return last;
      }
      Thread.sleep(50);
    }
    throw new AssertionError(
        strategy + ": " + id + " not visible at version " + version + ", last seen " + last);
  }
}
