package io.github.umer2612.freshness.freshnessprober;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param output where the JSON summary is written when the run ends
 * @param pollIntervalMs search interval for pending changes; bounds lag resolution
 * @param sloThresholdMs hot-lane changes slower than this count against the freshness SLO
 */
@ConfigurationProperties("freshness")
public record ProberProperties(
    String strategy,
    String kafkaBootstrap,
    String opensearchUrl,
    Duration duration,
    String output,
    long pollIntervalMs,
    double hotSampleRate,
    double bulkSampleRate,
    int maxPending,
    long timeoutMs,
    long staleIntervalMs,
    int staleBatch,
    long sloThresholdMs) {}
