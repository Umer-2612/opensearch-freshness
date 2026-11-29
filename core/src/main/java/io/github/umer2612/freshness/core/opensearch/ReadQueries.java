package io.github.umer2612.freshness.core.opensearch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.umer2612.freshness.core.IndexLayout;
import io.github.umer2612.freshness.core.Strategy;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

/**
 * Builds the searches that decide whether a change is visible.
 *
 * <p>These go through {@code _search}, never {@code GET _doc}: a realtime get reads the translog
 * and would report a change as visible before a refresh makes it searchable.
 *
 * <p>With {@link Strategy#PULL_LANES} a product can exist in both indices, so the query collapses
 * on {@code product_id} and takes the highest {@code version} from inner hits.
 */
public final class ReadQueries {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String LATEST = "latest";

  private ReadQueries() {}

  /** The newest version of a product that search can currently see. */
  public record Visible(String productId, long version, long priceCents) {}

  public static String searchPath() {
    return IndexLayout.READ_ALIAS + "/_search";
  }

  public static ObjectNode byIds(Strategy strategy, Collection<String> ids) {
    ObjectNode body = JSON.createObjectNode();
    body.put("size", ids.size());
    body.put("track_total_hits", false);
    ArrayNode terms = body.putObject("query").putObject("terms").putArray("product_id");
    ids.forEach(terms::add);
    ArrayNode fields = body.putArray("_source");
    fields.add("product_id").add("version").add("price_cents");
    if (strategy.hasSeparateHotIndex()) {
      ObjectNode collapse = body.putObject("collapse");
      collapse.put("field", "product_id");
      ObjectNode inner = collapse.putObject("inner_hits");
      inner.put("name", LATEST);
      inner.put("size", 1);
      inner.putArray("sort").addObject().putObject("version").put("order", "desc");
      inner.putArray("_source").add("product_id").add("version").add("price_cents");
    }
    return body;
  }

  /** Parses a {@link #byIds} response, keeping the highest visible version per product. */
  public static Map<String, Visible> parse(JsonNode response) {
    Map<String, Visible> out = new HashMap<>();
    for (JsonNode hit : response.path("hits").path("hits")) {
      JsonNode latest = hit.path("inner_hits").path(LATEST).path("hits").path("hits");
      JsonNode src =
          latest.isArray() && latest.size() > 0
              ? latest.get(0).path("_source")
              : hit.path("_source");
      Visible v =
          new Visible(
              src.path("product_id").asText(),
              src.path("version").asLong(),
              src.path("price_cents").asLong());
      out.merge(v.productId(), v, (a, b) -> a.version() >= b.version() ? a : b);
    }
    return out;
  }
}
