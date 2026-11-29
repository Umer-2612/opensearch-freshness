package io.github.umer2612.freshness.core.sim;

import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Product;

/** Where produced changes go. Kafka in the real run, a list in tests. */
public interface EventSink extends AutoCloseable {
  void send(Lane lane, Product product);

  default void flush() {}

  @Override
  default void close() {}
}
