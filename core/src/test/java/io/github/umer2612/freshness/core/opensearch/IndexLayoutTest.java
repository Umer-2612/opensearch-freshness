package io.github.umer2612.freshness.core.opensearch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.umer2612.freshness.core.BenchConfig;
import io.github.umer2612.freshness.core.BenchConfig.Replication;
import io.github.umer2612.freshness.core.IndexLayout;
import io.github.umer2612.freshness.core.Strategy;
import io.github.umer2612.freshness.core.Topics;
import java.util.List;
import org.junit.jupiter.api.Test;

class IndexLayoutTest {

  private static BenchConfig config(Strategy s, Replication r) {
    return new BenchConfig(s, "1s", r, "kafka:29092");
  }

  @Test
  void pushIndicesHaveNoIngestionSource() {
    List<IndexLayout.IndexSpec> specs =
        IndexLayout.indicesFor(config(Strategy.PUSH_FULL, Replication.DOCUMENT));

    assertThat(specs).extracting(IndexLayout.IndexSpec::name).containsExactly("products");
    JsonNode settings = specs.get(0).body().path("settings");
    assertThat(settings.has("ingestion_source")).isFalse();
    assertThat(settings.path("index.refresh_interval").asText()).isEqualTo("1s");
    assertThat(settings.path("index.replication.type").asText()).isEqualTo("DOCUMENT");
  }

  @Test
  void pullLanesCreatesOneIndexPerTopic() {
    List<IndexLayout.IndexSpec> specs =
        IndexLayout.indicesFor(config(Strategy.PULL_LANES, Replication.SEGMENT));

    assertThat(specs)
        .extracting(IndexLayout.IndexSpec::name)
        .containsExactly("products", "products_hot");
    assertThat(topic(specs.get(0))).isEqualTo(Topics.CATALOG_BULK);
    assertThat(topic(specs.get(1))).isEqualTo(Topics.PRICE_HOT);
    assertThat(specs.get(0).body().path("settings").path("ingestion_source").has("all_active"))
        .isFalse();
  }

  @Test
  void pullWithDocumentReplicationTurnsOnAllActive() {
    JsonNode source =
        IndexLayout.indicesFor(config(Strategy.PULL_FULL, Replication.DOCUMENT))
            .get(0)
            .body()
            .path("settings")
            .path("ingestion_source");

    assertThat(source.path("all_active").asBoolean()).isTrue();
    assertThat(source.path("param").path("bootstrap_servers").asText()).isEqualTo("kafka:29092");
  }

  @Test
  void mappingsAreExplicitBecausePullIngestionHasNoDynamicMapping() {
    JsonNode mappings =
        IndexLayout.indicesFor(config(Strategy.PULL_FULL, Replication.SEGMENT))
            .get(0)
            .body()
            .path("mappings");

    assertThat(mappings.path("dynamic").asText()).isEqualTo("false");
    assertThat(mappings.path("properties").path("product_id").path("type").asText())
        .isEqualTo("keyword");
    assertThat(mappings.path("properties").path("version").path("type").asText()).isEqualTo("long");
  }

  @Test
  void benchConfigValidatesInput() {
    assertThatThrownBy(() -> new BenchConfig(Strategy.PUSH_FULL, "soon", Replication.SEGMENT, null))
        .hasMessageContaining("refreshInterval");
    assertThatThrownBy(() -> new BenchConfig(Strategy.PULL_FULL, "1s", Replication.SEGMENT, ""))
        .hasMessageContaining("kafkaBootstrap");
    assertThat(new BenchConfig(Strategy.PUSH_FULL, "-1", Replication.parse("segment"), null))
        .isNotNull();
  }

  private static String topic(IndexLayout.IndexSpec spec) {
    return spec.body()
        .path("settings")
        .path("ingestion_source")
        .path("param")
        .path("topic")
        .asText();
  }
}
