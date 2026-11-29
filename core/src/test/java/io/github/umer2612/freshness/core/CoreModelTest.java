package io.github.umer2612.freshness.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CoreModelTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void strategyParsesKebabAndSnakeCase() {
    assertThat(Strategy.parse("pull-lanes")).isEqualTo(Strategy.PULL_LANES);
    assertThat(Strategy.parse(" PUSH_partial ")).isEqualTo(Strategy.PUSH_PARTIAL);
    assertThatThrownBy(() -> Strategy.parse("pull")).hasMessageContaining("unknown strategy");
    assertThatThrownBy(() -> Strategy.parse(" ")).hasMessageContaining("must be set");
  }

  @Test
  void onlyPullLanesSplitsTheHotLaneIntoItsOwnTopicAndIndex() {
    assertThat(Strategy.PULL_FULL.topicFor(Lane.HOT)).isEqualTo(Topics.CATALOG_BULK);
    assertThat(Strategy.PULL_LANES.topicFor(Lane.HOT)).isEqualTo(Topics.PRICE_HOT);
    assertThat(Strategy.PUSH_FULL.topicFor(Lane.HOT)).isEqualTo(Topics.PRICE_HOT);
    assertThat(Strategy.PULL_LANES.hasSeparateHotIndex()).isTrue();
    assertThat(Strategy.PULL_FULL.hasSeparateHotIndex()).isFalse();
  }

  @Test
  void versionClockIsStrictlyIncreasingEvenWhenTimeStandsStill() {
    AtomicLong now = new AtomicLong(5);
    VersionClock clock = new VersionClock(now::get);

    long a = clock.next();
    long b = clock.next();
    now.set(6);
    long c = clock.next();

    assertThat(a).isEqualTo(5_000);
    assertThat(b).isEqualTo(5_001);
    assertThat(c).isEqualTo(6_000);
  }

  @Test
  void ingestionMessageMatchesThePullBasedFormatAndRoundTrips() throws IOException {
    Product p = TestProducts.product("B01", 1999, 42, Lane.HOT);

    byte[] bytes = IngestionMessages.encode(p);
    JsonNode root = JSON.readTree(bytes);

    assertThat(root.path("_id").asText()).isEqualTo("B01");
    assertThat(root.path("_version").asText()).isEqualTo("42");
    assertThat(root.path("_op_type").asText()).isEqualTo("index");
    assertThat(root.path("_source").path("price").asDouble()).isEqualTo(19.99);
    assertThat(root.path("_source").path("lane").asText()).isEqualTo("hot");
    assertThat(IngestionMessages.decode(bytes)).isEqualTo(p);
  }

  @Test
  void decodeRejectsMessagesWithoutSource() {
    assertThatThrownBy(() -> IngestionMessages.decode("{\"_id\":\"1\"}".getBytes()))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void productRejectsNegativeValues() {
    assertThatThrownBy(() -> TestProducts.product("x", -1, 1, Lane.HOT))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void catalogDerivesStablePricesFromProductIds(@TempDir Path dir) throws IOException {
    Path file = dir.resolve("p.jsonl");
    Files.write(
        file,
        List.of(
            "{\"product_id\":\"A1\",\"product_title\":\"Lamp\",\"product_brand\":null}",
            "",
            "{\"product_id\":\"A2\",\"product_title\":\"Desk\"}",
            "{\"product_id\":\"A3\",\"product_title\":\"Chair\"}"));

    List<Product> products = Catalog.load(file, 2);

    assertThat(products).extracting(Product::productId).containsExactly("A1", "A2");
    assertThat(products.get(0).brand()).isEmpty();
    assertThat(products.get(0).priceCents()).isEqualTo(Catalog.basePriceCents("A1"));
    assertThat(products.get(0).version()).isEqualTo(Catalog.INITIAL_VERSION);
    assertThat(Catalog.basePriceCents("A1")).isBetween(199L, 20_199L);
    assertThat(Catalog.baseStock("A1")).isBetween(0, 500);
  }

  @Test
  void catalogFailsClearlyOnBadInput(@TempDir Path dir) throws IOException {
    Path empty = dir.resolve("empty.jsonl");
    Files.writeString(empty, "\n");
    Path noId = dir.resolve("noid.jsonl");
    Files.writeString(noId, "{\"product_title\":\"x\"}\n");

    assertThatThrownBy(() -> Catalog.load(empty, 10)).hasMessageContaining("no products");
    assertThatThrownBy(() -> Catalog.load(noId, 10)).hasMessageContaining("without product_id");
    assertThatThrownBy(() -> Catalog.load(dir.resolve("missing"), 10))
        .hasMessageContaining("could not read");
    assertThatThrownBy(() -> Catalog.load(empty, 0)).hasMessageContaining("positive");
  }
}
