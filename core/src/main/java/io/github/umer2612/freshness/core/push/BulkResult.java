package io.github.umer2612.freshness.core.push;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * Outcome of one {@code _bulk} call.
 *
 * @param applied items that changed the index
 * @param stale items skipped because a newer version was already indexed (409 or noop)
 * @param failed items rejected for any other reason
 */
public record BulkResult(int applied, int stale, int failed, String firstError) {

  public static BulkResult parse(JsonNode response) {
    int applied = 0;
    int stale = 0;
    int failed = 0;
    String firstError = null;
    for (JsonNode item : response.path("items")) {
      JsonNode result = item.elements().next();
      int status = result.path("status").asInt();
      String outcome = result.path("result").asText("");
      if (status == 409 || "noop".equals(outcome)) {
        stale++;
      } else if (status >= 300) {
        failed++;
        if (firstError == null) {
          firstError = result.path("error").toString();
        }
      } else {
        applied++;
      }
    }
    return new BulkResult(applied, stale, failed, firstError);
  }
}
