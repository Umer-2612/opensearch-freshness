package io.github.umer2612.freshness.core.probe;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Product;
import io.github.umer2612.freshness.core.opensearch.ReadQueries.Visible;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class FreshnessTrackerTest {
  private final AtomicLong clock = new AtomicLong();
  private final List<String> events = new ArrayList<>();
  private final FreshnessTracker tracker =
      new FreshnessTracker(
          clock::get,
          5_000,
          new FreshnessTracker.LagListener() {
            @Override
            public void onLag(Lane lane, long lagMs) {
              events.add(lane + ":" + lagMs);
            }

            @Override
            public void onTimeout(Lane lane) {
              events.add(lane + ":timeout");
            }
          });

  private static Product change(String id, long version, long ts, Lane lane) {
    return new Product(id, "", "", "", "", "", 100, 1, version, ts, lane);
  }

  private static Map<String, Visible> visible(String id, long version) {
    return Map.of(id, new Visible(id, version, 100));
  }

  @Test
  void lagIsProbeClockMinusEventTimestamp() {
    tracker.track(change("a", 10, 1_000, Lane.HOT));
    clock.set(1_750);

    int resolved = tracker.observe(visible("a", 10));

    assertThat(resolved).isEqualTo(1);
    assertThat(events).containsExactly("HOT:750");
    assertThat(tracker.summary(Lane.HOT).p50()).isEqualTo(750);
    assertThat(tracker.pendingCount()).isZero();
  }

  @Test
  void olderVisibleVersionDoesNotResolveButNewerDoes() {
    tracker.track(change("a", 10, 0, Lane.BULK));
    clock.set(100);
    assertThat(tracker.observe(visible("a", 9))).isZero();

    clock.set(300);
    assertThat(tracker.observe(visible("a", 11))).isEqualTo(1);
    assertThat(tracker.summary(Lane.BULK).max()).isEqualTo(300);
  }

  @Test
  void keepsTheOlderPendingChangeForTheSameProduct() {
    assertThat(tracker.track(change("a", 10, 0, Lane.HOT))).isTrue();
    assertThat(tracker.track(change("a", 11, 50, Lane.HOT))).isFalse();
    clock.set(200);

    tracker.observe(visible("a", 11));

    assertThat(events).containsExactly("HOT:200");
  }

  @Test
  void changesThatNeverShowUpTimeOut() {
    tracker.track(change("a", 10, 0, Lane.HOT));
    clock.set(5_000);
    assertThat(tracker.expire()).isZero();

    clock.set(5_001);
    assertThat(tracker.expire()).isEqualTo(1);
    assertThat(tracker.summary(Lane.HOT).timeouts()).isEqualTo(1);
    assertThat(tracker.summary(Lane.HOT).count()).isZero();
    assertThat(tracker.summary(Lane.HOT).p99()).isNull();
    assertThat(events).containsExactly("HOT:timeout");
  }

  @Test
  void rejectsNonPositiveTimeout() {
    assertThatThrownBy(() -> new FreshnessTracker(clock::get, 0, FreshnessTracker.LagListener.NONE))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void percentilesUseNearestRank() {
    LagStats stats = new LagStats();
    for (long i = 1; i <= 100; i++) {
      stats.record(i);
    }
    stats.record(-5);

    LagStats.Summary s = stats.summary();

    assertThat(s.count()).isEqualTo(101);
    assertThat(s.p50()).isEqualTo(50);
    assertThat(s.p99()).isEqualTo(99);
    assertThat(s.max()).isEqualTo(100);
    assertThat(LagStats.percentile(new long[] {7}, 99)).isEqualTo(7);
  }
}
