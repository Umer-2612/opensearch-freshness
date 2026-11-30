package io.github.umer2612.freshness.core.trace;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Product;
import io.github.umer2612.freshness.core.opensearch.ReadQueries.Visible;
import io.github.umer2612.freshness.core.probe.FreshnessTracker;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class ChangeTracingTest {
  private static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
  private static final String PARENT_ID = "00f067aa0ba902b7";
  private final InMemorySpanExporter exporter = InMemorySpanExporter.create();
  private final SdkTracerProvider provider =
      SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build();
  private final ChangeTracing tracing =
      new ChangeTracing(
          OpenTelemetrySdk.builder()
              .setTracerProvider(provider)
              .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
              .build());

  @AfterEach
  void close() {
    provider.close();
  }

  private static RecordHeaders traceparent(String flags) {
    RecordHeaders headers = new RecordHeaders();
    headers.add(
        "traceparent",
        ("00-" + TRACE_ID + "-" + PARENT_ID + "-" + flags).getBytes(StandardCharsets.UTF_8));
    return headers;
  }

  @Test
  void extractsTheProducerContextFromRecordHeaders() {
    Context ctx = tracing.extract(traceparent("01"));

    assertThat(Span.fromContext(ctx).getSpanContext().getTraceId()).isEqualTo(TRACE_ID);
    assertThat(Span.fromContext(ctx).getSpanContext().getSpanId()).isEqualTo(PARENT_ID);
  }

  @Test
  void recordsASpanWithExplicitTimesUnderTheProducerSpan() {
    tracing.record(
        "index change",
        tracing.extract(traceparent("01")),
        1_000,
        1_250,
        Attributes.of(AttributeKey.stringKey("product.id"), "p1"));

    SpanData span = exporter.getFinishedSpanItems().getFirst();
    assertThat(span.getName()).isEqualTo("index change");
    assertThat(span.getTraceId()).isEqualTo(TRACE_ID);
    assertThat(span.getParentSpanId()).isEqualTo(PARENT_ID);
    assertThat(span.getStartEpochNanos()).isEqualTo(TimeUnit.MILLISECONDS.toNanos(1_000));
    assertThat(span.getEndEpochNanos()).isEqualTo(TimeUnit.MILLISECONDS.toNanos(1_250));
    assertThat(span.getAttributes().get(AttributeKey.stringKey("product.id"))).isEqualTo("p1");
  }

  @Test
  void skipsRecordsWithoutATraceAndUnsampledParents() {
    tracing.record("x", tracing.extract(new RecordHeaders()), 0, 1, Attributes.empty());
    tracing.record("x", null, 0, 1, Attributes.empty());
    tracing.record("x", tracing.extract(traceparent("00")), 0, 1, Attributes.empty());

    assertThat(exporter.getFinishedSpanItems()).isEmpty();
  }

  @Test
  void trackerRecordsTheSearchableSpanWhenAChangeResolves() {
    long[] now = {2_000};
    FreshnessTracker tracker =
        new FreshnessTracker(
            () -> now[0], 10_000, 1_000, FreshnessTracker.LagListener.NONE, tracing);
    tracker.track(
        new Product("p1", "", "", "", "", "", 100, 1, 7, 500, Lane.HOT),
        tracing.extract(traceparent("01")));

    tracker.observe(Map.of("p1", new Visible("p1", 7, 100)));

    List<SpanData> spans = exporter.getFinishedSpanItems();
    assertThat(spans).hasSize(1);
    SpanData span = spans.getFirst();
    assertThat(span.getName()).isEqualTo("searchable");
    assertThat(span.getParentSpanId()).isEqualTo(PARENT_ID);
    assertThat(span.getAttributes().get(AttributeKey.longKey("freshness.lag_ms"))).isEqualTo(1_500);
    assertThat(span.getAttributes().get(AttributeKey.booleanKey("freshness.late"))).isTrue();
  }
}
