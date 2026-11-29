package io.github.umer2612.freshness.churnsimulator;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param hotRate hot-lane events per second
 * @param bulkRate bulk-lane documents per second, 0 to disable
 * @param zipfExponent skew of the hot lane; 1.0 is classic Zipf
 * @param duration how long to produce
 * @param output where the produced counts are written when the run ends
 */
@ConfigurationProperties("freshness")
public record SimulatorProperties(
    String strategy,
    String kafkaBootstrap,
    String catalogPath,
    int limit,
    double hotRate,
    double bulkRate,
    double zipfExponent,
    long seed,
    Duration duration,
    String output) {}
