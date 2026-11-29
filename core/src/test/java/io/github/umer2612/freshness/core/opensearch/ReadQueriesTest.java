package io.github.umer2612.freshness.core.opensearch;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.umer2612.freshness.core.Strategy;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ReadQueriesTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void singleIndexStrategiesUseAPlainTermsQuery() {
    JsonNode body = ReadQueries.byIds(Strategy.PULL_FULL, List.of("a", "b"));

    assertThat(body.path("size").asInt()).isEqualTo(2);
    assertThat(body.path("query").path("terms").path("product_id")).hasSize(2);
    assertThat(body.has("collapse")).isFalse();
  }

  @Test
  void pullLanesCollapsesAndSortsInnerHitsByVersion() {
    JsonNode body = ReadQueries.byIds(Strategy.PULL_LANES, List.of("a"));

    assertThat(body.path("collapse").path("field").asText()).isEqualTo("product_id");
    assertThat(
            body.path("collapse")
                .path("inner_hits")
                .path("sort")
                .get(0)
                .path("version")
                .path("order")
                .asText())
        .isEqualTo("desc");
  }

  @Test
  void parseTakesInnerHitWhenPresentAndKeepsHighestVersion() throws Exception {
    String response =
        """
        {"hits":{"hits":[
          {"_source":{"product_id":"a","version":1,"price_cents":100},
           "inner_hits":{"latest":{"hits":{"hits":[
             {"_source":{"product_id":"a","version":9,"price_cents":150}}]}}}},
          {"_source":{"product_id":"b","version":3,"price_cents":200}},
          {"_source":{"product_id":"b","version":2,"price_cents":210}}
        ]}}
        """;

    Map<String, ReadQueries.Visible> visible = ReadQueries.parse(JSON.readTree(response));

    assertThat(visible.get("a").version()).isEqualTo(9);
    assertThat(visible.get("a").priceCents()).isEqualTo(150);
    assertThat(visible.get("b").version()).isEqualTo(3);
  }
}
