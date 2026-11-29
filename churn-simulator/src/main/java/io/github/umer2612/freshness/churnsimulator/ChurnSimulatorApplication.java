package io.github.umer2612.freshness.churnsimulator;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/** Produces hot-lane price/stock changes and bulk-lane catalog refreshes for a fixed duration. */
@SpringBootApplication
@ConfigurationPropertiesScan
public class ChurnSimulatorApplication {
  public static void main(String[] args) {
    System.exit(
        SpringApplication.exit(SpringApplication.run(ChurnSimulatorApplication.class, args)));
  }
}
