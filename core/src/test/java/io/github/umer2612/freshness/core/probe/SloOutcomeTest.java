package io.github.umer2612.freshness.core.probe;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.umer2612.freshness.core.Lane;
import io.github.umer2612.freshness.core.Product;
import io.github.umer2612.freshness.core.opensearch.ReadQueries.Visible;
import io.github.umer2612.freshness.core.trace.ChangeTracing;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class SloOutcomeTest {
  private static final long THRESHOLD_MS = 1_000;
  private final AtomicLong clock = new AtomicLong();
  private final List<String> outcomes = new ArrayList<>();
  private final FreshnessTracker tracker =
      new FreshnessTracker(
          clock::get,
          5_000,
          THRESHOLD_MS,
          new FreshnessTracker.LagListener() {
            @Override
            public void onLag(Lane lane, long lagMs) {}

            @Override
            public void onTimeout(Lane lane) {}

            @Override
            public void onSloOutcome(Lane lane, boolean within) {
              outcomes.add(lane + ":" + (within ? "within" : "late"));
            }
          },
          ChangeTracing.NONE);

  private static Product change(String id, long ts) {
    return new Product(id, "", "", "", "", "", 100, 1, 1, ts, Lane.HOT);
  }

  private static Map<String, Visible> visible(String id) {
    return Map.of(id, new Visible(id, 1, 100));
  }

  @Test
  void changeVisibleAtTheThresholdIsWithinSlo() {
    tracker.track(change("a", 0));
    clock.set(THRESHOLD_MS);

    tracker.observe(visible("a"));

    assertThat(outcomes).containsExactly("HOT:within");
    assertThat(tracker.slo(Lane.HOT)).isEqualTo(new FreshnessTracker.SloCounts(1, 0));
  }

  @Test
  void stalledChangeCountsAsLateBeforeItResolves() {
    tracker.track(change("a", 0));
    clock.set(THRESHOLD_MS + 1);

    tracker.expire();

    assertThat(outcomes).containsExactly("HOT:late");
    assertThat(tracker.pendingCount()).isEqualTo(1);
  }

  @Test
  void lateChangeIsCountedOnceEvenAfterItResolvesOrTimesOut() {
    tracker.track(change("a", 0));
    tracker.track(change("b", 0));
    clock.set(2_000);
    tracker.expire();
    tracker.expire();

    tracker.observe(visible("a"));
    clock.set(6_000);
    tracker.expire();

    assertThat(outcomes).containsExactly("HOT:late", "HOT:late");
    assertThat(tracker.slo(Lane.HOT)).isEqualTo(new FreshnessTracker.SloCounts(0, 2));
    assertThat(tracker.summary(Lane.HOT).count()).isEqualTo(1);
    assertThat(tracker.summary(Lane.HOT).timeouts()).isEqualTo(1);
  }

  @Test
  void changeResolvedPastTheThresholdBeforeAnExpireTickIsLate() {
    tracker.track(change("a", 0));
    clock.set(1_500);

    tracker.observe(visible("a"));

    assertThat(outcomes).containsExactly("HOT:late");
  }

  @Test
  void timeoutWithoutAnEarlierTickStillCountsLateOnce() {
    tracker.track(change("a", 0));
    clock.set(5_001);

    assertThat(tracker.expire()).isEqualTo(1);
    assertThat(outcomes).containsExactly("HOT:late");
  }

  @Test
  void rejectsThresholdAboveTimeout() {
    assertThatThrownBy(() ->
            new FreshnessTracker(
                clock::get, 1_000, 1_001, FreshnessTracker.LagListener.NONE, ChangeTracing.NONE))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ProbeSettings(25, 0.2, 0.02, 10, 1_000, 200, 25, 0))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(new ProbeSettings(25, 0.2, 0.02, 10, 1_000, 200, 25).sloThresholdMs())
        .isEqualTo(1_000);
  }
}
