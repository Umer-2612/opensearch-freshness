package io.github.umer2612.freshness.core;

import java.util.Objects;

/**
 * One catalog item as it is indexed. Instances are immutable; changes return a new copy.
 *
 * @param priceCents price in cents, so equality checks are exact
 * @param version external version, strictly increasing per product
 * @param eventTsMs wall-clock time the change was produced, used to measure lag
 */
public record Product(
    String productId,
    String title,
    String brand,
    String color,
    String description,
    String bullets,
    long priceCents,
    int stock,
    long version,
    long eventTsMs,
    Lane lane) {

  public Product {
    Objects.requireNonNull(productId, "productId");
    Objects.requireNonNull(lane, "lane");
    if (priceCents < 0) {
      throw new IllegalArgumentException("priceCents must not be negative");
    }
    if (stock < 0) {
      throw new IllegalArgumentException("stock must not be negative");
    }
  }

  public Product withChange(long newPriceCents, int newStock, long newVersion, long tsMs, Lane l) {
    return new Product(
        productId,
        title,
        brand,
        color,
        description,
        bullets,
        newPriceCents,
        newStock,
        newVersion,
        tsMs,
        l);
  }

  public Product restamped(long newVersion, long tsMs, Lane l) {
    return withChange(priceCents, stock, newVersion, tsMs, l);
  }
}
