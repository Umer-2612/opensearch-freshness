package io.github.umer2612.freshness.catalogloader;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/** Loads the ESCI catalog slice into the bulk topic once, then exits. */
@SpringBootApplication
@ConfigurationPropertiesScan
public class CatalogLoaderApplication {
  public static void main(String[] args) {
    System.exit(
        SpringApplication.exit(SpringApplication.run(CatalogLoaderApplication.class, args)));
  }
}
