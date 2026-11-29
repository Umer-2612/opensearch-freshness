package io.github.umer2612.freshness.pushindexer;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param maxPollRecords upper bound on documents per bulk request
 */
@ConfigurationProperties("freshness")
public record IndexerProperties(
    String strategy, String kafkaBootstrap, String opensearchUrl, int maxPollRecords) {}
