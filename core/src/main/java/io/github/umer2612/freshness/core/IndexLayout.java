package io.github.umer2612.freshness.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;

/**
 * Index names and index-creation bodies for each strategy.
 *
 * <p>Reads always go through the {@link #READ_ALIAS} alias. For {@link Strategy#PULL_LANES} the
 * alias covers both the catalog index and the hot index.
 */
public final class IndexLayout {
  public static final String CATALOG_INDEX = "products";
  public static final String HOT_INDEX = "products_hot";
  public static final String READ_ALIAS = "products_read";
  private static final ObjectMapper JSON = new ObjectMapper();

  private IndexLayout() {}

  /** One index to create, with the Kafka topic it pulls from when the strategy is pull-based. */
  public record IndexSpec(String name, ObjectNode body) {}

  public static List<IndexSpec> indicesFor(BenchConfig config) {
    List<IndexSpec> specs = new ArrayList<>();
    Strategy s = config.strategy();
    specs.add(new IndexSpec(CATALOG_INDEX, body(config, s.bulkTopic())));
    if (s.hasSeparateHotIndex()) {
      specs.add(new IndexSpec(HOT_INDEX, body(config, s.hotTopic())));
    }
    return List.copyOf(specs);
  }

  static ObjectNode body(BenchConfig config, String topic) {
    ObjectNode root = JSON.createObjectNode();
    ObjectNode settings = root.putObject("settings");
    settings.put("index.number_of_shards", 1);
    settings.put("index.number_of_replicas", 0);
    settings.put("index.refresh_interval", config.refreshInterval());
    settings.put("index.replication.type", config.replication().name());
    if (config.strategy().isPull()) {
      ObjectNode source = settings.putObject("ingestion_source");
      source.put("type", "kafka");
      source.put("pointer.init.reset", "earliest");
      // Pull-based ingestion refuses DOCUMENT replication unless every shard copy ingests itself.
      if (config.replication() == BenchConfig.Replication.DOCUMENT) {
        source.put("all_active", true);
      }
      ObjectNode param = source.putObject("param");
      param.put("topic", topic);
      param.put("bootstrap_servers", config.kafkaBootstrapForOpenSearch());
    }
    root.set("mappings", mappings());
    return root;
  }

  static ObjectNode mappings() {
    ObjectNode mappings = JSON.createObjectNode();
    mappings.put("dynamic", "false");
    ObjectNode props = mappings.putObject("properties");
    props.putObject("product_id").put("type", "keyword");
    props.putObject("title").put("type", "text");
    props.putObject("brand").put("type", "keyword");
    props.putObject("color").put("type", "keyword");
    props.putObject("description").put("type", "text");
    props.putObject("bullets").put("type", "text");
    props.putObject("price").put("type", "double");
    props.putObject("price_cents").put("type", "long");
    props.putObject("stock").put("type", "integer");
    props.putObject("version").put("type", "long");
    props.putObject("event_ts").put("type", "date").put("format", "epoch_millis");
    props.putObject("lane").put("type", "keyword");
    return mappings;
  }
}
