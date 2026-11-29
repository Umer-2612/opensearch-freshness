package io.github.umer2612.freshness.core.push;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Strategy;
import io.github.umer2612.freshness.core.TestProducts;
import java.util.List;
import org.junit.jupiter.api.Test;

class BulkActionsTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void fullReindexUsesExternalVersioning() throws Exception {
    String ndjson =
        BulkActions.build(Strategy.PUSH_FULL, List.of(TestProducts.product("a", 100, 7, Lane.HOT)));
    String[] lines = ndjson.split("\n");

    JsonNode meta = JSON.readTree(lines[0]).path("index");
    assertThat(lines).hasSize(2);
    assertThat(meta.path("version").asLong()).isEqualTo(7);
    assertThat(meta.path("version_type").asText()).isEqualTo("external");
    assertThat(JSON.readTree(lines[1]).path("title").asText()).isEqualTo("Title a");
  }

  @Test
  void partialUpdateOfAHotChangeSendsOnlyPriceAndStockFields() throws Exception {
    String[] lines =
        BulkActions.build(
                Strategy.PUSH_PARTIAL, List.of(TestProducts.product("a", 100, 7, Lane.HOT)))
            .split("\n");

    JsonNode body = JSON.readTree(lines[1]);
    JsonNode fields = body.path("script").path("params").path("fields");
    assertThat(JSON.readTree(lines[0]).has("update")).isTrue();
    assertThat(fields.has("title")).isFalse();
    assertThat(fields.path("price_cents").asLong()).isEqualTo(100);
    assertThat(body.path("script").path("params").path("version").asLong()).isEqualTo(7);
    assertThat(body.path("upsert").path("title").asText()).isEqualTo("Title a");
  }

  @Test
  void partialUpdateOfABulkChangeSendsTheWholeDocument() throws Exception {
    String[] lines =
        BulkActions.build(
                Strategy.PUSH_PARTIAL, List.of(TestProducts.product("a", 100, 7, Lane.BULK)))
            .split("\n");

    assertThat(JSON.readTree(lines[1]).path("script").path("params").path("fields").has("title"))
        .isTrue();
  }

  @Test
  void pullStrategiesHaveNoBulkActions() {
    assertThatThrownBy(() -> BulkActions.build(Strategy.PULL_FULL, List.of()))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void bulkResultSeparatesStaleFromFailed() throws Exception {
    String response =
        """
        {"items":[
          {"index":{"status":201,"result":"created"}},
          {"index":{"status":409,"error":{"type":"version_conflict_engine_exception"}}},
          {"update":{"status":200,"result":"noop"}},
          {"index":{"status":400,"error":{"type":"mapper_parsing_exception"}}}
        ]}
        """;

    BulkResult result = BulkResult.parse(JSON.readTree(response));

    assertThat(result.applied()).isEqualTo(1);
    assertThat(result.stale()).isEqualTo(2);
    assertThat(result.failed()).isEqualTo(1);
    assertThat(result.firstError()).contains("mapper_parsing_exception");
  }
}
