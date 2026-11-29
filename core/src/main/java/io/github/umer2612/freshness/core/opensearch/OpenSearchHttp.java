package io.github.umer2612.freshness.core.opensearch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * A small OpenSearch REST client on top of the JDK HTTP client.
 *
 * <p>The project only needs a handful of endpoints, and a thin client keeps every request visible
 * and avoids client-library version drift across OpenSearch releases.
 */
public final class OpenSearchHttp {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final Duration TIMEOUT = Duration.ofSeconds(30);
  private final HttpClient http;
  private final URI base;

  public OpenSearchHttp(String baseUrl) {
    this.base = URI.create(baseUrl.endsWith("/") ? baseUrl : baseUrl + "/");
    this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
  }

  public JsonNode get(String path) {
    return send("GET", path, null, "application/json", false);
  }

  public JsonNode put(String path, Object body) {
    return send("PUT", path, body, "application/json", false);
  }

  public JsonNode post(String path, Object body) {
    return send("POST", path, body, "application/json", false);
  }

  /** DELETE that treats a missing resource as success. */
  public void deleteIfExists(String path) {
    send("DELETE", path, null, "application/json", true);
  }

  /** Sends newline-delimited bulk actions and returns the parsed response. */
  public JsonNode bulk(String ndjson) {
    return send("POST", "_bulk", ndjson, "application/x-ndjson", false);
  }

  private JsonNode send(String method, String path, Object body, String type, boolean allow404) {
    try {
      String payload =
          body == null ? null : body instanceof String s ? s : JSON.writeValueAsString(body);
      HttpRequest.BodyPublisher publisher =
          payload == null
              ? HttpRequest.BodyPublishers.noBody()
              : HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8);
      HttpRequest request =
          HttpRequest.newBuilder(base.resolve(path))
              .timeout(TIMEOUT)
              .header("Content-Type", type)
              .method(method, publisher)
              .build();
      HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
      int status = response.statusCode();
      if (status == 404 && allow404) {
        return JSON.createObjectNode();
      }
      if (status >= 300) {
        throw new OpenSearchException(
            method + " " + path + " returned " + status, status, response.body());
      }
      String text = response.body();
      return text == null || text.isBlank() ? JSON.createObjectNode() : JSON.readTree(text);
    } catch (IOException e) {
      throw new OpenSearchException(method + " " + path + " failed: " + e.getMessage(), -1, "", e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new OpenSearchException(method + " " + path + " interrupted", -1, "", e);
    }
  }
}
