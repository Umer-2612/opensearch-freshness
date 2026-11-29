package io.github.umer2612.freshness.core.sim;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class PacerTest {

  @Test
  void intervalFollowsRate() {
    assertThat(new Pacer(1_000, System::nanoTime).intervalNanos()).isEqualTo(1_000_000);
  }

  @Test
  void catchesUpWithoutWaitingAfterAStall() {
    AtomicLong now = new AtomicLong(0);
    Pacer pacer = new Pacer(10, now::get);

    pacer.awaitNext();
    now.set(1_000_000_000L);

    // One second behind at 10/s means the next ten slots are already due.
    for (int i = 0; i < 9; i++) {
      assertThat(pacer.awaitNext()).isZero();
    }
  }

  @Test
  void rejectsNonPositiveRate() {
    assertThatThrownBy(() -> new Pacer(0, System::nanoTime))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
