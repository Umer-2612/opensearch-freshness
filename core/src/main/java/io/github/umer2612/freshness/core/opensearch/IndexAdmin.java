package io.github.umer2612.freshness.core.opensearch;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.umer2612.freshness.core.BenchConfig;
import io.github.umer2612.freshness.core.IndexLayout;
import java.util.List;

/** Creates and drops the indices and the read alias for one strategy. */
public final class IndexAdmin {
  private static final ObjectMapper JSON = new ObjectMapper();
  private final OpenSearchHttp client;

  public IndexAdmin(OpenSearchHttp client) {
    this.client = client;
  }

  public void dropAll() {
    client.deleteIfExists(IndexLayout.CATALOG_INDEX);
    client.deleteIfExists(IndexLayout.HOT_INDEX);
  }

  public void create(BenchConfig config) {
    List<IndexLayout.IndexSpec> specs = IndexLayout.indicesFor(config);
    ObjectNode aliases = JSON.createObjectNode();
    ArrayNode actions = aliases.putArray("actions");
    for (IndexLayout.IndexSpec spec : specs) {
      client.put(spec.name(), spec.body());
      ObjectNode add = actions.addObject().putObject("add");
      add.put("index", spec.name());
      add.put("alias", IndexLayout.READ_ALIAS);
    }
    client.post("_aliases", aliases);
  }

  public long count(String index) {
    return client.get(index + "/_count").path("count").asLong();
  }

  public void refresh(String index) {
    client.post(index + "/_refresh", null);
  }
}
