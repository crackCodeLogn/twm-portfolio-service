package com.vv.personal.twm.portfolio.model.market;

import com.google.common.collect.ImmutableMap;
import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;
import java.util.Map;

/**
 * @author Vivek
 * @since 2026-12-27
 */
public final class EventTypePriority {
  private static final int DEFAULT_PRIORITY = 99999;
  private static final Map<MarketDataProto.EventType, Integer> EVENT_TYPE_PRIORITY_MAP =
      ImmutableMap.<MarketDataProto.EventType, Integer>builder()
          .put(MarketDataProto.EventType.ET_BUY, 0)
          .put(MarketDataProto.EventType.ET_DERIVED_BUY, 1)
          .put(MarketDataProto.EventType.ET_SPLIT, 2)
          .put(MarketDataProto.EventType.ET_ROC, 2)
          .put(MarketDataProto.EventType.ET_SPINOFF_FMV, 3)
          .put(MarketDataProto.EventType.ET_SPINOFF_PCT, 3)
          .put(MarketDataProto.EventType.ET_SELL, 4)
          .put(MarketDataProto.EventType.ET_MANUAL_DISPOSITION, 5)
          .build();

  private EventTypePriority() {}

  public static Integer getPriority(MarketDataProto.EventType eventType) {
    return EVENT_TYPE_PRIORITY_MAP.getOrDefault(eventType, DEFAULT_PRIORITY);
  }
}
