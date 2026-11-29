package io.github.umer2612.freshness.pushindexer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/** Consumes both lanes from Kafka and writes them to OpenSearch until stopped. */
@SpringBootApplication
@ConfigurationPropertiesScan
public class PushIndexerApplication {
  public static void main(String[] args) {
    SpringApplication.run(PushIndexerApplication.class, args);
  }
}
