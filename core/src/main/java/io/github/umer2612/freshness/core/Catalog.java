package io.github.umer2612.freshness.core;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Reads the ESCI product slice written by {@code scripts/esci_extract.py}.
 *
 * <p>ESCI has no price or stock, so both are derived from a hash of the product id. The same id
 * always gets the same starting price, which keeps the loader and the simulator in agreement.
 */
public final class Catalog {
  public static final long INITIAL_VERSION = 1L;
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final long MIN_PRICE_CENTS = 199;
  private static final long PRICE_SPREAD_CENTS = 20_000;
  private static final int MAX_STOCK = 500;

  private Catalog() {}

  public static List<Product> load(Path path, int limit) {
    if (limit <= 0) {
      throw new IllegalArgumentException("limit must be positive");
    }
    List<Product> products = new ArrayList<>();
    try (BufferedReader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
      String line;
      while ((line = reader.readLine()) != null && products.size() < limit) {
        if (!line.isBlank()) {
          products.add(parse(JSON.readTree(line)));
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("could not read catalog " + path, e);
    }
    if (products.isEmpty()) {
      throw new IllegalStateException("catalog " + path + " has no products");
    }
    return List.copyOf(products);
  }

  static Product parse(JsonNode node) {
    String id = text(node, "product_id");
    if (id.isEmpty()) {
      throw new IllegalArgumentException("catalog row without product_id: " + node);
    }
    return new Product(
        id,
        text(node, "product_title"),
        text(node, "product_brand"),
        text(node, "product_color"),
        text(node, "product_description"),
        text(node, "product_bullet_point"),
        basePriceCents(id),
        baseStock(id),
        INITIAL_VERSION,
        0L,
        Lane.BULK);
  }

  public static long basePriceCents(String productId) {
    return MIN_PRICE_CENTS + Math.floorMod(mix(productId.hashCode()), PRICE_SPREAD_CENTS);
  }

  public static int baseStock(String productId) {
    return Math.floorMod(mix(productId.hashCode() * 31 + 7), MAX_STOCK + 1);
  }

  private static long mix(long x) {
    x ^= x >>> 33;
    x *= 0xff51afd7ed558ccdL;
    x ^= x >>> 33;
    return x;
  }

  private static String text(JsonNode node, String field) {
    JsonNode value = node.get(field);
    return value == null || value.isNull() ? "" : value.asText();
  }
}
