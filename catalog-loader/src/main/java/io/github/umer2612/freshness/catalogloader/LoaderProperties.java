package io.github.umer2612.freshness.catalogloader;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param strategy decides the bulk topic and the index layout
 * @param catalogPath JSON Lines file written by {@code scripts/esci_extract.py}
 * @param limit maximum number of products to load
 * @param load send the catalog to Kafka; false with reset=true only prepares the stack
 * @param reset drop indices, recreate topics and create indices before loading
 * @param kafkaBootstrapForOpensearch Kafka address as OpenSearch sees it (pull strategies)
 */
@ConfigurationProperties("freshness")
public record LoaderProperties(
    String strategy,
    String kafkaBootstrap,
    String kafkaBootstrapForOpensearch,
    String opensearchUrl,
    String catalogPath,
    int limit,
    boolean reset,
    boolean load,
    String refreshInterval,
    String replication) {}
