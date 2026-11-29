package io.github.umer2612.freshness.core;

import java.util.ArrayList;
import java.util.List;

/** Small fixtures shared by unit and integration tests. */
public final class TestProducts {
  private TestProducts() {}

  public static Product product(String id, long priceCents, long version, Lane lane) {
    return new Product(
        id,
        "Title " + id,
        "Brand",
        "Black",
        "Description",
        "Bullets",
        priceCents,
        10,
        version,
        System.currentTimeMillis(),
        lane);
  }

  public static List<Product> catalog(int n) {
    List<Product> out = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      out.add(product("P" + i, 1_000 + i, Catalog.INITIAL_VERSION, Lane.BULK));
    }
    return List.copyOf(out);
  }
}
