package io.github.umer2612.freshness.core.push;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.umer2612.freshness.core.IndexLayout;
import io.github.umer2612.freshness.core.IngestionMessages;
import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Product;
import io.github.umer2612.freshness.core.Strategy;
import java.util.List;

/**
 * Turns decoded ingestion messages into {@code _bulk} actions for the push strategies.
 *
 * <p>{@link Strategy#PUSH_FULL} uses {@code version_type=external}, the same ordering rule that
 * pull-based ingestion applies. {@code _update} does not accept external versions, so {@link
 * Strategy#PUSH_PARTIAL} guards each update with a script that compares the stored {@code version}
 * field and turns stale updates into no-ops.
 */
public final class BulkActions {
  static final String GUARDED_UPDATE_SCRIPT =
      "if (ctx._source.version == null || params.version > ctx._source.version) {"
          + " for (def e : params.fields.entrySet()) { ctx._source[e.getKey()] = e.getValue(); }"
          + " } else { ctx.op = 'noop'; }";
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final List<String> HOT_FIELDS =
      List.of("price", "price_cents", "stock", "version", "event_ts", "lane");

  private BulkActions() {}

  public static String build(Strategy strategy, List<Product> products) {
    if (strategy.isPull()) {
      throw new IllegalArgumentException(strategy + " is pull-based and has no push actions");
    }
    StringBuilder ndjson = new StringBuilder(products.size() * 512);
    for (Product p : products) {
      if (strategy == Strategy.PUSH_FULL) {
        appendFull(ndjson, p);
      } else {
        appendPartial(ndjson, p);
      }
    }
    return ndjson.toString();
  }

  private static void appendFull(StringBuilder out, Product p) {
    ObjectNode meta = JSON.createObjectNode();
    ObjectNode index = meta.putObject("index");
    index.put("_index", IndexLayout.CATALOG_INDEX);
    index.put("_id", p.productId());
    index.put("version", p.version());
    index.put("version_type", "external");
    line(out, meta);
    line(out, IngestionMessages.source(p));
  }

  private static void appendPartial(StringBuilder out, Product p) {
    ObjectNode meta = JSON.createObjectNode();
    ObjectNode update = meta.putObject("update");
    update.put("_index", IndexLayout.CATALOG_INDEX);
    update.put("_id", p.productId());
    update.put("retry_on_conflict", 3);
    line(out, meta);

    ObjectNode full = IngestionMessages.source(p);
    ObjectNode fields;
    if (p.lane() == Lane.HOT) {
      fields = JSON.createObjectNode();
      for (String f : HOT_FIELDS) {
        fields.set(f, full.get(f));
      }
    } else {
      fields = full;
    }
    ObjectNode body = JSON.createObjectNode();
    ObjectNode script = body.putObject("script");
    script.put("lang", "painless");
    script.put("source", GUARDED_UPDATE_SCRIPT);
    ObjectNode params = script.putObject("params");
    params.put("version", p.version());
    params.set("fields", fields);
    body.set("upsert", full);
    line(out, body);
  }

  private static void line(StringBuilder out, ObjectNode node) {
    try {
      out.append(JSON.writeValueAsString(node)).append('\n');
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("could not encode bulk line", e);
    }
  }
}
