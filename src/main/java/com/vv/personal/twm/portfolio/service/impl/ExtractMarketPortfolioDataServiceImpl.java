package com.vv.personal.twm.portfolio.service.impl;

import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;
import com.vv.personal.twm.portfolio.config.FileLocationConfig;
import com.vv.personal.twm.portfolio.model.market.warehouse.PortfolioData;
import com.vv.personal.twm.portfolio.remote.feign.MarketDataCrdbServiceFeign;
import com.vv.personal.twm.portfolio.remote.market.transactions.DownloadMarketTransactions;
import com.vv.personal.twm.portfolio.service.ExtractMarketPortfolioDataService;
import com.vv.personal.twm.portfolio.service.ShutdownManager;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.time.StopWatch;
import org.springframework.stereotype.Service;

/**
 * @author Vivek
 * @since 2025-03-22
 */
@Slf4j
@RequiredArgsConstructor
@Service
public class ExtractMarketPortfolioDataServiceImpl implements ExtractMarketPortfolioDataService {

  private final MarketDataCrdbServiceFeign marketDataCrdbServiceFeign;
  private final FileLocationConfig fileLocationConfig;
  private final ShutdownManager shutdownManager;

  @Override
  public PortfolioData extractMarketPortfolioData(MarketDataProto.EventType eventType) {
    log.info("Initiating extraction of market portfolio data for eventType {}", eventType);
    StopWatch stopwatch = StopWatch.createStarted();

    MarketDataProto.Portfolio dbPortfolio =
        marketDataCrdbServiceFeign
            .getTransactions(eventType.name())
            .orElse(MarketDataProto.Portfolio.newBuilder().build());
    MarketDataProto.Portfolio actualPortfolio =
        DownloadMarketTransactions.downloadMarketTransactions(
            getFileLocationConfig(eventType), eventType);

    Map<String, MarketDataProto.Instrument> dbTransactions = getTransactionsMap(dbPortfolio);
    Map<String, MarketDataProto.Instrument> actualTransactions =
        getTransactionsMap(actualPortfolio);
    dbTransactions.keySet().forEach(actualTransactions::remove);
    MarketDataProto.Portfolio.Builder newTransactions = MarketDataProto.Portfolio.newBuilder();
    actualTransactions.values().forEach(newTransactions::addInstruments);

    if (newTransactions.getInstrumentsCount() > 0) {
      log.info(
          "Pushing {} new {} transactions to db", newTransactions.getInstrumentsCount(), eventType);
      String result = marketDataCrdbServiceFeign.postTransactions(newTransactions.build());
      if ("done".equalsIgnoreCase(result)) {
        log.info(
            "Result of posting {} {} transactions to db: {}",
            newTransactions.getInstrumentsCount(),
            eventType,
            result);
      } else {
        log.error(
            "Failed to post {} {} transactions to db",
            newTransactions.getInstrumentsCount(),
            eventType);
        shutdownManager.shutdown(131);
      }
    } else {
      log.info("No new {} transactions to push to db", eventType);
    }

    stopwatch.stop();
    log.info(
        "Loaded portfolio of {} {} stocks in {}s",
        actualPortfolio.getInstrumentsCount(),
        eventType,
        stopwatch.getTime(TimeUnit.SECONDS));
    return new PortfolioData(actualPortfolio);
  }

  @Override
  public PortfolioData extractMarketPortfolioDataForCorporateActionsImpactingAcb() {
    log.info("Initiating extraction of market portfolio data for corporate actions");
    StopWatch stopwatch = StopWatch.createStarted();

    MarketDataProto.Portfolio dbPortfolio =
        marketDataCrdbServiceFeign
            .getCorporateActions()
            .orElse(MarketDataProto.Portfolio.newBuilder().build());
    MarketDataProto.Portfolio actualPortfolio;
    try {
      actualPortfolio =
          DownloadMarketTransactions.downloadMarketCorporateActions(
              getFileLocationConfigForCorporateActionsImpactingAcb());
    } catch (Exception e) {
      log.error("Error while downloading market corp actions", e);
      shutdownManager.shutdown(133);
      return null; // unreachable but required
    }

    Map<String, MarketDataProto.Instrument> dbTransactions = getTransactionsMap(dbPortfolio);
    Map<String, MarketDataProto.Instrument> actualTransactions =
        getTransactionsMap(actualPortfolio);
    dbTransactions.keySet().forEach(actualTransactions::remove);
    MarketDataProto.Portfolio.Builder newTransactions = MarketDataProto.Portfolio.newBuilder();
    actualTransactions.values().forEach(newTransactions::addInstruments);

    if (newTransactions.getInstrumentsCount() > 0) {
      log.info("Pushing {} new corporate actions to db", newTransactions.getInstrumentsCount());
      String result = marketDataCrdbServiceFeign.postCorporateActions(newTransactions.build());
      if ("done".equalsIgnoreCase(result)) {
        log.info(
            "Result of posting {} corporate actions to db: {}",
            newTransactions.getInstrumentsCount(),
            result);
      } else {
        log.error(
            "Failed to post {} corporate actions to db", newTransactions.getInstrumentsCount());
        shutdownManager.shutdown(132);
      }
    } else {
      log.info("No new corporate actions to push to db");
    }

    stopwatch.stop();
    log.info(
        "Loaded portfolio of {} corporate actions in {}s",
        actualPortfolio.getInstrumentsCount(),
        stopwatch.getTime(TimeUnit.SECONDS));
    return new PortfolioData(actualPortfolio);
  }

  @Override
  public PortfolioData extractMarketPortfolioDividendData(MarketDataProto.AccountType accountType) {
    return extractPortfolioData(accountType, getFileLocationConfig(accountType));
  }

  @Override
  public PortfolioData extractRegisteredContributionsData(MarketDataProto.AccountType accountType) {
    return extractRegisteredContributionsData(accountType, getFileLocationConfig(accountType));
  }

  private String getFileLocationConfig(MarketDataProto.EventType eventType) {
    return switch (eventType) {
      case ET_BUY -> fileLocationConfig.getMarketTransactionsBuy();
      case ET_SELL -> fileLocationConfig.getMarketTransactionsSell();
      default -> StringUtils.EMPTY;
    };
  }

  private String getFileLocationConfigForCorporateActionsImpactingAcb() {
    return fileLocationConfig.getMarketCorporateActionsImpactingAcb();
  }

  private String getFileLocationConfig(MarketDataProto.AccountType accountType) {
    return switch (accountType) {
      case TFSA -> fileLocationConfig.getMarketTransactionsDivTfsa();
      case NR -> fileLocationConfig.getMarketTransactionsDivNr();
      case FHSA -> fileLocationConfig.getMarketTransactionsDivFhsa();
      default -> StringUtils.EMPTY;
    };
  }

  private Map<String, MarketDataProto.Instrument> getTransactionsMap(
      MarketDataProto.Portfolio portfolio) {
    Map<String, MarketDataProto.Instrument> transactions = new HashMap<>();
    portfolio
        .getInstrumentsList()
        .forEach(instrument -> {
          String orderId = instrument.getMetaDataOrDefault("orderId", "");
          if (StringUtils.isEmpty(orderId)) {
            log.warn("Did not find orderId for {}", instrument);
          } else {
            if (transactions.containsKey(orderId)) {
              log.error(
                  "OrderId {} already present in transactions. This should not happen, check data source",
                  orderId);
              shutdownManager.shutdown(-11);
            } else {
              transactions.put(orderId, instrument);
            }
          }
        });

    return transactions;
  }

  private PortfolioData extractPortfolioData(
      MarketDataProto.AccountType accountType, String fileLocation) {
    String accountTypeStr = accountType.name();
    StopWatch stopwatch = StopWatch.createStarted();
    MarketDataProto.Portfolio dbPortfolio =
        marketDataCrdbServiceFeign
            .getDividends(accountTypeStr)
            .orElse(MarketDataProto.Portfolio.newBuilder().build());
    MarketDataProto.Portfolio dividends =
        DownloadMarketTransactions.downloadMarketDividendTransactions(fileLocation, accountType);
    Map<String, MarketDataProto.Instrument> dbTransactions = getTransactionsMap(dbPortfolio);
    Map<String, MarketDataProto.Instrument> actualTransactions = getTransactionsMap(dividends);

    dbTransactions.keySet().forEach(actualTransactions::remove);
    MarketDataProto.Portfolio.Builder newTransactions = MarketDataProto.Portfolio.newBuilder();
    actualTransactions.values().forEach(newTransactions::addInstruments);
    if (newTransactions.getInstrumentsCount() > 0) {
      log.info(
          "Pushing {} new {} dividends to db",
          newTransactions.getInstrumentsCount(),
          accountTypeStr);
      String result = marketDataCrdbServiceFeign.postTransactions(newTransactions.build());
      if ("done".equalsIgnoreCase(result)) {
        log.info(
            "Result of posting {} {} dividends to db: {}",
            newTransactions.getInstrumentsCount(),
            accountTypeStr,
            result);
      } else {
        log.error(
            "Failed to post {} {} dividends to db",
            newTransactions.getInstrumentsCount(),
            accountTypeStr);
        shutdownManager.shutdown(132);
      }
    } else {
      log.info("No new {} dividends to push to db", accountTypeStr);
    }

    stopwatch.stop();
    log.info(
        "Loaded portfolio of {} {} dividends in {}s",
        dividends.getInstrumentsCount(),
        accountTypeStr,
        stopwatch.getTime(TimeUnit.SECONDS));
    return new PortfolioData(dividends);
  }

  private PortfolioData extractRegisteredContributionsData(
      MarketDataProto.AccountType accountType, String fileLocation) {
    MarketDataProto.Portfolio contributions =
        DownloadMarketTransactions.downloadMarketRegisteredAccountContributions(
            fileLocation, accountType);
    return new PortfolioData(contributions);
  }
}
