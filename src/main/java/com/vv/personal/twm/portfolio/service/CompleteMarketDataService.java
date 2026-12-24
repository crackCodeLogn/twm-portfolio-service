package com.vv.personal.twm.portfolio.service;

import com.google.common.collect.Table;
import com.vv.personal.twm.artifactory.generated.data.DataPacketProto;
import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;
import com.vv.personal.twm.portfolio.remote.market.outdated.OutdatedSymbols;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.TreeMap;

/**
 * @author Vivek
 * @since 2025-03-22
 */
public interface CompleteMarketDataService {

  void load();

  void clear();

  double getLatestCombinedCumulativePnL();

  double getLatestTotalInvestmentAmount();

  TreeMap<Integer, Map<MarketDataProto.AccountType, Double>> getCombinedDatePnLCumulativeMap();

  Map<String, Map<MarketDataProto.AccountType, Double>> getCumulativeImntAccountTypeDividendMap();

  Map<String, Double> getSectorLevelAggrDataMap(MarketDataProto.AccountType accountType);

  Map<String, String> getSectorLevelImntAggrDataMap(MarketDataProto.AccountType accountType);

  Map<String, String> getBestAndWorstPerformers(
      MarketDataProto.AccountType accountType, int n, boolean includeDividends);

  List<String> getMarketValuations(boolean includeDividends);

  Map<String, String> getMarketValuation(String imnt, MarketDataProto.AccountType accountType);

  Map<String, String> getAllImntsSector();

  Map<String, Double> getNetMarketValuations(
      Optional<MarketDataProto.AccountType> optionalAccountType, boolean includeDividends);

  void setReloadInProgress(boolean reloadInProgress);

  void shutdown();

  void setOutdatedSymbols(OutdatedSymbols outdatedSymbols);

  int forceDownloadMarketDataForDates(String imnt, String startDate, String endDate);

  Optional<Table<String, String, Double>> getCorrelationMatrix();

  Optional<Table<String, String, Double>> getCorrelationMatrix(List<String> targetInstruments);

  OptionalDouble getCorrelation(String imnt1, String imnt2);

  Optional<Table<String, String, Double>> getCorrelationMatrix(MarketDataProto.AccountType accType);

  Optional<Table<String, String, Double>> getCorrelationMatrixForSectors();

  Optional<Double> fetchLatestPrice(String imnt, int tDate);

  Optional<Double> fetchLatestPrice(String imnt); // default to T-date

  int getBenchMarkCurrentDate();

  DataPacketProto.DataPacket getHeadingAtAGlance();

  Optional<Double> getLatestRiskFreeReturn(MarketDataProto.Country country);

  Optional<Double> getLatestMarketReturn(MarketDataProto.Country country);

  void testInfo();

  MarketDataProto.Portfolio invokePortfolioOptimizer(
      MarketDataProto.AccountType accountType,
      double targetBeta,
      double maxVol,
      double maxPe,
      double maxWeight,
      double minYield,
      double newCash,
      double forceCash,
      String objectiveMode,
      String ignoreImnts,
      String forceImnts,
      String imntsScope);

  List<Integer> getMarketDates();

  MarketDataProto.Portfolio getSellPnl();

  MarketDataProto.Portfolio getSellPnl(MarketDataProto.AccountType accType);

  MarketDataProto.Portfolio getAllDividendsReceived();

  MarketDataProto.Portfolio getRegisteredAccountUsage(MarketDataProto.AccountType accType);

  List<String> getActiveMarketInstruments();

  String exportUnrealizedMarketData();
}
