package io.github.umer2612.freshness.core;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;

/**
 * Encodes products in the message format that OpenSearch pull-based ingestion reads.
 *
 * <p>Every lane and every strategy uses this one format, so the push indexer and the pull consumer
 * see identical bytes. The format is documented at
 * https://docs.opensearch.org/latest/im-plugin/pull-based-ingestion/ under "Message format".
 */
public final class IngestionMessages {
  private static final ObjectMapper JSON = new ObjectMapper();

  private IngestionMessages() {}

  public static byte[] encode(Product p) {
    ObjectNode root = JSON.createObjectNode();
    root.put("_id", p.productId());
    root.put("_version", Long.toString(p.version()));
    root.put("_op_type", "index");
    root.set("_source", source(p));
    try {
      return JSON.writeValueAsBytes(root);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("could not encode product " + p.productId(), e);
    }
  }

  /** The document body as stored in OpenSearch. */
  public static ObjectNode source(Product p) {
    ObjectNode src = JSON.createObjectNode();
    src.put("product_id", p.productId());
    src.put("title", p.title());
    src.put("brand", p.brand());
    src.put("color", p.color());
    src.put("description", p.description());
    src.put("bullets", p.bullets());
    src.put("price", p.priceCents() / 100.0);
    src.put("price_cents", p.priceCents());
    src.put("stock", p.stock());
    src.put("version", p.version());
    src.put("event_ts", p.eventTsMs());
    src.put("lane", p.lane().wireName());
    return src;
  }

  public static Product decode(byte[] bytes) {
    try {
      JsonNode root = JSON.readTree(bytes);
      JsonNode src = root.path("_source");
      if (!src.isObject()) {
        throw new IllegalArgumentException(
            "message has no _source object: " + new String(bytes, StandardCharsets.UTF_8));
      }
      return fromSource(src);
    } catch (IOException e) {
      throw new UncheckedIOException("could not decode ingestion message", e);
    }
  }

  public static Product fromSource(JsonNode src) {
    return new Product(
        src.path("product_id").asText(),
        src.path("title").asText(""),
        src.path("brand").asText(""),
        src.path("color").asText(""),
        src.path("description").asText(""),
        src.path("bullets").asText(""),
        src.path("price_cents").asLong(),
        src.path("stock").asInt(),
        src.path("version").asLong(),
        src.path("event_ts").asLong(),
        Lane.fromWire(src.path("lane").asText("bulk")));
  }
}
