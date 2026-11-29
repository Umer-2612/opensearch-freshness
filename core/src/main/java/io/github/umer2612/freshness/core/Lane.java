package io.github.umer2612.freshness.core;

import java.util.Locale;

/** Which stream a change travels on: urgent price/stock changes or background catalog loads. */
public enum Lane {
  HOT,
  BULK;

  public String wireName() {
    return name().toLowerCase(Locale.ROOT);
  }

  public static Lane fromWire(String value) {
    return Lane.valueOf(value.toUpperCase(Locale.ROOT));
  }
}
