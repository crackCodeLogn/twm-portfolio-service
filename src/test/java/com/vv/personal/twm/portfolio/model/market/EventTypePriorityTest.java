package com.vv.personal.twm.portfolio.model.market;

import static org.assertj.core.api.Assertions.assertThat;

import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;
import org.junit.jupiter.api.Test;

/**
 * Tight coupling on the priority - any change in source will trigger a build failure as its crucial
 *
 * @author Vivek
 * @since 2026-12-27
 */
class EventTypePriorityTest {

  @Test
  void getPriority_Valid() {
    assertThat(EventTypePriority.getPriority(MarketDataProto.EventType.ET_BUY)).isEqualTo(0);
    assertThat(EventTypePriority.getPriority(MarketDataProto.EventType.ET_DERIVED_BUY))
        .isEqualTo(1);
    assertThat(EventTypePriority.getPriority(MarketDataProto.EventType.ET_SPLIT)).isEqualTo(2);
    assertThat(EventTypePriority.getPriority(MarketDataProto.EventType.ET_ROC)).isEqualTo(2);
    assertThat(EventTypePriority.getPriority(MarketDataProto.EventType.ET_SPINOFF_FMV))
        .isEqualTo(3);
    assertThat(EventTypePriority.getPriority(MarketDataProto.EventType.ET_SPINOFF_PCT))
        .isEqualTo(3);
    assertThat(EventTypePriority.getPriority(MarketDataProto.EventType.ET_SELL)).isEqualTo(4);
    assertThat(EventTypePriority.getPriority(MarketDataProto.EventType.ET_MANUAL_DISPOSITION))
        .isEqualTo(5);
  }

  @Test
  void getPriority_Invalid() {
    assertThat(EventTypePriority.getPriority(MarketDataProto.EventType.UNRECOGNIZED))
        .isEqualTo(99999);
  }
}
