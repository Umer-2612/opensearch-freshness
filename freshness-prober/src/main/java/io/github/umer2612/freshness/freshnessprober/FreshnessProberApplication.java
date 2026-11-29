package io.github.umer2612.freshness.freshnessprober;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/** Measures event-to-searchable lag and stale hits for a fixed duration, then writes a summary. */
@SpringBootApplication
@ConfigurationPropertiesScan
public class FreshnessProberApplication {
  public static void main(String[] args) {
    System.exit(
        SpringApplication.exit(SpringApplication.run(FreshnessProberApplication.class, args)));
  }
}
