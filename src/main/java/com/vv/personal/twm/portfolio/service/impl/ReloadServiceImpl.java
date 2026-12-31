package com.vv.personal.twm.portfolio.service.impl;

import com.vv.personal.twm.portfolio.remote.market.max_weight.InstrumentMaxWeight;
import com.vv.personal.twm.portfolio.service.CompleteBankDataService;
import com.vv.personal.twm.portfolio.service.CompleteMarketDataService;
import com.vv.personal.twm.portfolio.service.InstrumentMetaDataService;
import com.vv.personal.twm.portfolio.service.ReloadService;
import com.vv.personal.twm.portfolio.service.ShutdownManager;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.time.StopWatch;
import org.springframework.stereotype.Service;

/**
 * @author Vivek
 * @since 2025-03-22
 */
@Slf4j
@RequiredArgsConstructor
@Service
public class ReloadServiceImpl implements ReloadService {
  private final CompleteMarketDataService completeMarketDataService;
  private final CompleteBankDataService completeBankDataService;
  private final InstrumentMetaDataService instrumentMetaDataService;
  private final InstrumentMaxWeight instrumentMaxWeight;
  private final ShutdownManager shutdownManager;

  @Override
  public boolean initialFullLoad() {
    return reload(true, false);
  }

  @Override
  public boolean reload(boolean hardRefresh) {
    return reload(false, hardRefresh);
  }

  boolean reload(boolean firstTimeLoad, boolean hardRefresh) {
    if (!firstTimeLoad) {
      log.warn("Clearing bank data service and market data service!");
      completeBankDataService.clear();
      completeMarketDataService.clear();
      completeMarketDataService.setReloadInProgress(true);
      instrumentMetaDataService.clear();
    }

    log.info("Starting reload...");
    StopWatch loadTimer = StopWatch.createStarted();
    try {
      instrumentMaxWeight.reload();
      completeBankDataService.load();
      completeMarketDataService.load();
      completeMarketDataService.setReloadInProgress(false);
      instrumentMetaDataService.load(
          completeMarketDataService.getBenchMarkCurrentDate(), !firstTimeLoad && hardRefresh);
      loadTimer.stop();
      log.info("Reload completed in {} s", loadTimer.getTime(TimeUnit.SECONDS));
      return true;
    } catch (Exception e) {
      log.error("Reload failed", e);
      shutdownManager.shutdown(-2);
    } finally {
      if (!loadTimer.isStopped()) loadTimer.stop();
      loadTimer = null;
    }
    return false;
  }

  @Override
  public boolean reload(String uid) {
    throw new NotImplementedException("future task, not implemented yet");
  }
}
