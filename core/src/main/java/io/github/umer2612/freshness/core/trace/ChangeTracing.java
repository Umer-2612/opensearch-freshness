package io.github.umer2612.freshness.core.trace;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

/**
 * Follows one change from the Kafka message that carried it to the moment it became searchable.
 *
 * <p>The producer side needs no code: the OpenTelemetry Java agent writes a {@code traceparent}
 * header on every record it sends. The push indexer and the prober read that header back and record
 * a span under it, so one trace shows when the change was published, when it was indexed and when
 * search first returned it. Batches make the agent's own consumer spans short-lived, so these spans
 * are recorded after the fact with explicit start and end times.
 *
 * <p>Without the agent, {@link #global()} is a no-op and costs one header lookup per record.
 */
public final class ChangeTracing {
  public static final ChangeTracing NONE = new ChangeTracing(OpenTelemetry.noop());
  private static final String SCOPE = "io.github.umer2612.freshness";

  private static final TextMapGetter<Headers> HEADERS =
      new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(Headers carrier) {
          List<String> keys = new ArrayList<>();
          for (Header h : carrier) {
            keys.add(h.key());
          }
          return keys;
        }

        @Override
        public String get(Headers carrier, String key) {
          if (carrier == null) {
            return null;
          }
          Header h = carrier.lastHeader(key);
          return h == null || h.value() == null
              ? null
              : new String(h.value(), StandardCharsets.UTF_8);
        }
      };

  private final Tracer tracer;
  private final TextMapPropagator propagator;

  public ChangeTracing(OpenTelemetry openTelemetry) {
    this.tracer = openTelemetry.getTracer(SCOPE);
    this.propagator = openTelemetry.getPropagators().getTextMapPropagator();
  }

  /** Uses whatever the OpenTelemetry agent registered, or a no-op when it is not attached. */
  public static ChangeTracing global() {
    return new ChangeTracing(GlobalOpenTelemetry.get());
  }

  /** The trace context the producer wrote into the record headers, or the root context. */
  public Context extract(Headers headers) {
    return propagator.extract(Context.root(), headers, HEADERS);
  }

  /**
   * Records a finished span under {@code parent}. Does nothing when the parent carries no trace, so
   * untraced records do not start traces of their own.
   */
  public void record(String name, Context parent, long startMs, long endMs, Attributes attrs) {
    if (parent == null || !Span.fromContext(parent).getSpanContext().isValid()) {
      return;
    }
    tracer
        .spanBuilder(name)
        .setParent(parent)
        .setStartTimestamp(startMs, TimeUnit.MILLISECONDS)
        .setAllAttributes(attrs)
        .startSpan()
        .end(Math.max(startMs, endMs), TimeUnit.MILLISECONDS);
  }
}
