package io.github.umer2612.freshness.core.sim;

import io.github.umer2612.freshness.core.IngestionMessages;
import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Product;
import io.github.umer2612.freshness.core.Strategy;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Sends ingestion messages to the topic that the strategy assigns to each lane. */
public final class KafkaEventSink implements EventSink {
  private final KafkaProducer<String, byte[]> producer;
  private final Strategy strategy;
  private final AtomicLong failures = new AtomicLong();
  private final AtomicReference<Exception> lastFailure = new AtomicReference<>();

  public KafkaEventSink(String bootstrap, Strategy strategy) {
    this.strategy = strategy;
    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    props.put(ProducerConfig.ACKS_CONFIG, "1");
    props.put(ProducerConfig.LINGER_MS_CONFIG, "2");
    // No compression: the ingestion-kafka plugin in 3.10.1 bundles no lz4 or zstd codec, so a
    // compressed batch pauses pull-based ingestion. See docs/adr/0003.
    props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "none");
    this.producer = new KafkaProducer<>(props);
  }

  @Override
  public void send(Lane lane, Product product) {
    ProducerRecord<String, byte[]> record =
        new ProducerRecord<>(
            strategy.topicFor(lane), product.productId(), IngestionMessages.encode(product));
    producer.send(
        record,
        (meta, error) -> {
          if (error != null) {
            failures.incrementAndGet();
            lastFailure.set(error);
          }
        });
  }

  public long failures() {
    return failures.get();
  }

  public Exception lastFailure() {
    return lastFailure.get();
  }

  @Override
  public void flush() {
    producer.flush();
  }

  @Override
  public void close() {
    producer.close();
  }
}
