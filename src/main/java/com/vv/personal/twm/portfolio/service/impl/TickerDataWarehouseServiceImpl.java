package com.vv.personal.twm.portfolio.service.impl;

import static com.vv.personal.twm.portfolio.constants.GlobalConstants.MARKET_DATA_PYTHON_ENGINE_FEIGN_NAME;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;
import com.vv.personal.twm.portfolio.config.TickerDataWarehouseConfig;
import com.vv.personal.twm.portfolio.model.market.OutdatedSymbol;
import com.vv.personal.twm.portfolio.remote.feign.MarketDataCrdbServiceFeign;
import com.vv.personal.twm.portfolio.remote.feign.MarketDataPythonEngineFeign;
import com.vv.personal.twm.portfolio.remote.market.outdated.OutdatedSymbols;
import com.vv.personal.twm.portfolio.service.DiscoveryClientService;
import com.vv.personal.twm.portfolio.service.ExecutorProviderService;
import com.vv.personal.twm.portfolio.service.TickerDataWarehouseService;
import com.vv.personal.twm.portfolio.util.DateFormatUtil;
import com.vv.personal.twm.portfolio.warehouse.market.TickerDataWarehouse;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.time.StopWatch;
import org.apache.commons.lang3.tuple.Pair;
import org.springframework.stereotype.Service;

/**
 * @author Vivek
 * @since 2024-11-11
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class TickerDataWarehouseServiceImpl implements TickerDataWarehouseService {
  private static final String EXECUTOR_NAME = "ticker-data-warehouse-service";

  private final TickerDataWarehouseConfig tickerDataWarehouseConfig;
  private final MarketDataPythonEngineFeign marketDataPythonEngineFeign;
  private final MarketDataCrdbServiceFeign marketDataCrdbServiceFeign;
  private final TickerDataWarehouse tickerDataWarehouse;
  private final OutdatedSymbols outdatedSymbols;
  private final ExecutorProviderService executorProviderService;
  private final DiscoveryClientService discoveryClientService;

  private final List<Integer> marketDates = new ArrayList<>(100000);
  private final LocalDate endDate = LocalDate.now().plusDays(1);

  @Override
  public void loadBenchmarkData() {
    String benchmarkTicker = tickerDataWarehouseConfig.getBenchmarkTicker();
    //    LocalDate lookBackDate =
    //        LocalDate.now().minusYears(tickerDataWarehouseConfig.getLookBackYears());
    LocalDate lookBackDate =
        DateFormatUtil.getLocalDate(tickerDataWarehouseConfig.getBenchmarkStartDate());

    MarketDataProto.Ticker benchmarkTickerData =
        marketDataPythonEngineFeign.getTickerDataWithoutCountryCode(
            benchmarkTicker, lookBackDate.toString(), endDate.toString());
    populateMarketDates(benchmarkTickerData);

    loadAnalysisDataForInstruments(Sets.newHashSet(benchmarkTicker), false);
  }

  @Override
  public void loadFx(List<String> frontLoadFx) {
    for (String fx : frontLoadFx) {
      loadAnalysisDataForInstruments(Sets.newHashSet(fx), false);
    }
  }

  @Override
  public void loadAnalysisDataForInstruments(Set<String> instruments, boolean isReloadInProgress) {
    // starting gradual parallelize, accounting for pressure on py flask
    List<Callable<Void>> tasks = Lists.newArrayList();

    StopWatch stopWatch = StopWatch.createStarted();
    for (String instrument : instruments) {
      tasks.add(() -> {
        log.info("Loading analysis data for {}", instrument);
        if (isReloadInProgress) {
          LocalDate now = LocalDate.now();
          int currentDateForMarketDataRemoval = DateFormatUtil.getDate(now);
          log.info(
              "Forcing removal of market data for {} x {}",
              instrument,
              currentDateForMarketDataRemoval);

          marketDataCrdbServiceFeign.deleteMarketData(instrument, currentDateForMarketDataRemoval);
          tickerDataWarehouse.delete(now, instrument);
        }

        MarketDataProto.Ticker tickerDataFromDb =
            marketDataCrdbServiceFeign.getMarketDataByTicker(instrument);
        fillAnalysisWarehouse(tickerDataFromDb);

        List<Pair<LocalDate, LocalDate>> missingDbDataDates =
            identifyMissingDbDates(tickerDataFromDb, marketDates);
        missingDbDataDates.forEach(inputDates -> {
          List<Pair<LocalDate, LocalDate>> dateList = new ArrayList<>();
          if (outdatedSymbols.contains(instrument)) {
            dateList =
                identifyMissingDatesDueToOutdated(
                    outdatedSymbols, instrument, inputDates, marketDates);

            if (dateList.isEmpty()) {
              log.info(
                  "Skipping outdated symbol {} from {} to {}",
                  instrument,
                  inputDates.getLeft(),
                  inputDates.getRight());
            }
          } else { // imnt not in outdated list
            dateList.add(inputDates);
          }
          for (Pair<LocalDate, LocalDate> dates : dateList) {
            log.info(
                "Downloading missing data for {} from {} -> {}",
                instrument,
                dates.getLeft(),
                dates.getRight());
            MarketDataProto.Ticker missingTickerDataRange =
                marketDataPythonEngineFeign.getTickerDataWithoutCountryCode(
                    instrument, dates.getLeft().toString(), dates.getRight().toString());

            if (missingTickerDataRange == null || missingTickerDataRange.getDataCount() == 0) {
              log.warn(
                  "No data found for {} from {} -> {}",
                  instrument,
                  dates.getLeft(),
                  dates.getRight());
            } else {
              fillAnalysisWarehouse(missingTickerDataRange);
              log.info(
                  "Adding market data to db for {} from {} -> {}",
                  instrument,
                  missingTickerDataRange.getData(0).getDate(),
                  missingTickerDataRange
                      .getData(missingTickerDataRange.getDataCount() - 1)
                      .getDate());
              marketDataCrdbServiceFeign.addMarketDataForSingleTicker(missingTickerDataRange);
            }
          }
        });
        return null;
      });
    }
    try {
      int executorThreads =
          Math.max(
              1, discoveryClientService.getAppInstanceCount(MARKET_DATA_PYTHON_ENGINE_FEIGN_NAME));
      executorProviderService.procure(EXECUTOR_NAME, executorThreads).invokeAll(tasks);
    } catch (Exception e) {
      log.error("Failed to execute tasks", e);
    } finally {
      stopWatch.stop();
      log.info(
          "loadAnalysisDataForInstruments took {}s for {} imnts",
          stopWatch.getTime(TimeUnit.SECONDS),
          instruments.size());
      executorProviderService.shutdown(EXECUTOR_NAME);
    }
  }

  @Override
  public void loadAnalysisDataForInstrumentsViaDbOnly(
      Set<String> instruments, boolean isReloadInProgress) {
    instruments.forEach(instrument -> {
      log.info("Loading direct db analysis data for {}", instrument);
      if (isReloadInProgress) {
        LocalDate now = LocalDate.now();
        int currentDateForMarketDataRemoval = DateFormatUtil.getDate(now);
        log.info(
            "Forcing removal of direct db read market data for {} x {}",
            instrument,
            currentDateForMarketDataRemoval);
        tickerDataWarehouse.delete(now, instrument);
        // not removing data from db because these imnts are manually updated in db
      }

      MarketDataProto.Ticker tickerDataFromDb =
          marketDataCrdbServiceFeign.getMarketDataByTicker(instrument);
      fillAnalysisWarehouse(tickerDataFromDb);
    });
  }

  @Override
  public Set<String> loadAnalysisDataForInstrumentsNotInPortfolio(
      Set<String> instrumentsInPortfolio,
      boolean isReloadInProgress,
      Set<String> imntsNotInPortfolio) {
    Set<String> allUniqueInstruments = new HashSet<>();
    try {
      List<String> allUniqueTickers = marketDataCrdbServiceFeign.getAllUniqueTickers();
      allUniqueInstruments = new HashSet<>(allUniqueTickers);
    } catch (Exception e) {
      log.error("Failed to load analysis data for instruments not in portfolio", e);
    }

    if (allUniqueInstruments.isEmpty()) {
      log.warn(
          "No unique tickers found for instruments in portfolio, which is a bad state, cannot proceed");
    } else {
      allUniqueInstruments.removeAll(instrumentsInPortfolio);
      allUniqueInstruments.addAll(
          imntsNotInPortfolio); // forcing a reload for the initially not in portf imnts
      if (!allUniqueInstruments.isEmpty()) {
        log.info(
            "Loading analysis data for {} instruments not in portfolio",
            allUniqueInstruments.size());
        loadAnalysisDataForInstruments(allUniqueInstruments, isReloadInProgress);
      }
    }
    return allUniqueInstruments;
  }

  List<Pair<LocalDate, LocalDate>> identifyMissingDatesDueToOutdated(
      OutdatedSymbols outdatedSymbols,
      String imnt,
      Pair<LocalDate, LocalDate> inputDates,
      List<Integer> marketDates) {
    if (outdatedSymbols.get(imnt).isEmpty()) return Collections.emptyList();

    if (outdatedSymbols.get(imnt).get().size() == 1)
      return identifyMissingDatesDueToOutdated(outdatedSymbols.get(imnt).get().first(), inputDates);

    Optional<Integer> startDateIndex =
        locateIndexInMarketDates(inputDates.getLeft(), marketDates, true);
    if (startDateIndex.isEmpty()) {
      log.warn(
          "Could not find start date [{}] for corresponding index in market dates",
          inputDates.getLeft());
      return Collections.emptyList();
    }
    Optional<Integer> endDateIndex =
        locateIndexInMarketDates(inputDates.getRight(), marketDates, false);
    if (endDateIndex.isEmpty()) {
      log.warn(
          "Could not find end date [{}] for corresponding index in market dates",
          inputDates.getLeft());
      return Collections.emptyList();
    }

    List<Pair<LocalDate, LocalDate>> missingDateList = new ArrayList<>();
    LocalDate placeholder = null;
    for (int i = startDateIndex.get(); i <= endDateIndex.get(); i++) {
      int date = marketDates.get(i);

      if (!outdatedSymbols.isCurrentDateOutdated(imnt, date)) { // found a genuine missing date
        if (placeholder == null) {
          placeholder = DateFormatUtil.getLocalDate(date);
        }
      } else {
        if (placeholder != null) {
          missingDateList.add(Pair.of(placeholder, DateFormatUtil.getLocalDate(date)));
          placeholder = null;
        }
      }
    }
    if (placeholder != null) {
      missingDateList.add(
          Pair.of(
              placeholder,
              DateFormatUtil.getLocalDate(marketDates.get(endDateIndex.get())).plusDays(1)));
    }
    return missingDateList;
  }

  /** assumption: marketDates is sorted, log(n) look up */
  Optional<Integer> locateIndexInMarketDates(
      LocalDate localDate, List<Integer> marketDates, boolean forwardSearch) {
    Optional<Integer> targetIndex = Optional.empty();
    int counter = forwardSearch ? 1 : -1;
    int range = 11;

    while (range-- > 0) {
      int date = DateFormatUtil.getDate(localDate);
      int searchResult = Collections.binarySearch(marketDates, date);
      if (searchResult >= 0) return Optional.of(searchResult);
      localDate = localDate.plusDays(counter);
    }
    return targetIndex;
  }

  List<Pair<LocalDate, LocalDate>> identifyMissingDatesDueToOutdated(
      OutdatedSymbol outdatedSymbol, Pair<LocalDate, LocalDate> inputDates) {
    List<Pair<LocalDate, LocalDate>> missingDateList = new ArrayList<>();
    int odStart = outdatedSymbol.outdateStartDate(), odEnd = outdatedSymbol.outdateEndDate();
    int start = DateFormatUtil.getDate(inputDates.getLeft()),
        end = DateFormatUtil.getDate(inputDates.getRight());

    // 11 cases handled
    if (start >= odStart && end <= odEnd) { // date range lies in complete outdate range
      return missingDateList;
    } else if (start < odStart && end > odEnd) {
      missingDateList.add(Pair.of(inputDates.getLeft(), DateFormatUtil.getLocalDate(odStart)));
      missingDateList.add(
          Pair.of(DateFormatUtil.getLocalDate(odEnd).plusDays(1), inputDates.getRight()));
    } else if (start == odEnd) {
      missingDateList.add(
          Pair.of(DateFormatUtil.getLocalDate(odEnd).plusDays(1), inputDates.getRight()));
    } else if (end <= odStart || start >= odEnd) { // current date range outside outdate range
      missingDateList.add(inputDates);
    } else if (start < odStart) {
      missingDateList.add(Pair.of(inputDates.getLeft(), DateFormatUtil.getLocalDate(odStart)));
    }

    return missingDateList;
  }

  @Override
  public Double getMarketData(String imnt, int date) {
    return getMarketData(imnt, convertDate(date));
  }

  @Override
  public Double getMarketData(String imnt, LocalDate date) {
    return tickerDataWarehouse.get(date, imnt);
  }

  @Override
  public List<String> getImntsForDate(int date) {
    LocalDate localDate = DateFormatUtil.getLocalDate(date);

    List<String> imnts = new ArrayList<>();
    for (String imnt : tickerDataWarehouse.getInstruments()) {
      Double value = tickerDataWarehouse.get(localDate, imnt);
      if (value != null) imnts.add(imnt);
    }
    return imnts;
  }

  @Override
  public boolean containsMarketData(String imnt, LocalDate date) {
    return tickerDataWarehouse.contains(date, imnt);
  }

  @Override
  public List<Pair<LocalDate, LocalDate>> identifyMissingDbDates(
      MarketDataProto.Ticker benchmarkTickerDataFromDb, List<Integer> marketDates) {
    Set<Integer> dates = new HashSet<>();
    if (benchmarkTickerDataFromDb != null)
      benchmarkTickerDataFromDb.getDataList().forEach(value -> dates.add(value.getDate()));
    Integer startDate = -1;
    List<Pair<LocalDate, LocalDate>> targetRanges = new ArrayList<>();
    int date = 0;

    for (Integer marketDate : marketDates) {
      date = marketDate;

      if (!dates.contains(date)) {
        if (startDate == -1) startDate = date;

      } else if (startDate != -1) {
        targetRanges.add(Pair.of(convertDate(startDate), convertDate(date)));
        startDate = -1;
      }
    }
    if (startDate != -1) targetRanges.add(Pair.of(convertDate(startDate), convertDate(date)));

    for (int i = 0;
        i < targetRanges.size() - 1;
        i++) { // handle any same left and right days, except last
      Pair<LocalDate, LocalDate> targetRange = targetRanges.get(i);
      if (targetRange.getRight().equals(targetRange.getLeft()))
        targetRanges.set(i, Pair.of(targetRange.getLeft(), targetRange.getRight().plusDays(1)));
    }
    if (!targetRanges.isEmpty() && !dates.contains(marketDates.get(marketDates.size() - 1))) {
      int lastIndex = targetRanges.size() - 1;
      targetRanges.set(
          lastIndex,
          Pair.of(
              targetRanges.get(lastIndex).getLeft(),
              targetRanges.get(lastIndex).getRight().plusDays(1)));
    }
    return targetRanges;
  }

  @Override
  public LocalDate convertDate(int date) {
    // return DateFormatUtil.getLocalDate(date); // can be used as an alternate as well, but may be
    // less optimal? test it out

    int year = date / 10000;
    date %= 10000;
    int month = date / 100;
    date %= 100;
    return LocalDate.of(year, month, date);
  }

  @Override
  public List<LocalDate> getDates() {
    return tickerDataWarehouse.getDates();
  }

  @Override
  public void fillAnalysisWarehouse(MarketDataProto.Ticker tickerData) {
    if (tickerData == null) return;

    String ticker = tickerData.getSymbol();
    // #SPECIAL-PROVISION-101
    if ("BEP-UN.TO".equals(ticker)) ticker = "BEP.TO";

    for (MarketDataProto.Value value : tickerData.getDataList()) {
      LocalDate date = DateFormatUtil.getLocalDate(value.getDate());
      tickerDataWarehouse.put(date, ticker, value.getPrice());
    }
  }

  private void populateMarketDates(MarketDataProto.Ticker benchmarkTickerData) {
    benchmarkTickerData.getDataList().forEach(value -> marketDates.add(value.getDate()));
    Collections.sort(marketDates);
  }

  /*
  public void generateTickerDataWarehouse(PortfolioData portfolioData) {
    LocalDate firstStartDate = LocalDate.of(2999, 12, 31);
    TreeSet<String> instruments = new TreeSet<>();

    for (MarketDataProto.Instrument instrument :
        portfolioData.getPortfolio().getInstrumentsList()) {
      instruments.add(instrument.getTicker().getSymbol());

      LocalDate date = DateFormatUtil.getLocalDate(instrument.getTicker().getData(0).getDate());
      if (date.isBefore(firstStartDate)) {
        firstStartDate = date;
      }
    }
    LocalDate endDate = LocalDate.now().plusDays(1);
    LocalDate startDateForAnalysis = endDate.minusYears(7);

    if (tickerDataWarehouseConfig.isLoad()) {
      generateData(instruments, startDateForAnalysis, endDate);
    }

    // warehouse.setPortfolioData(portfolioData);
    // return warehouse;
  }

  public void generateData(
      TreeSet<String> instruments, LocalDate startDateForAnalysis, LocalDate endDate) {
    instruments.forEach(
        imnt -> {
          log.info("Downloading data for {} from {} to {}", imnt, startDateOfInvestment, endDate);
          MarketDataProto.Ticker tickerData =
              marketDataPythonEngineFeign.getTickerDataWithoutCountryCode(
                  imnt, startDateForAnalysis.toString(), endDate.toString());

          tickerData
              .getDataList()
              .forEach(
                  data -> {
                    LocalDate date = DateFormatUtil.getLocalDate(data.getDate());
                    adjustedClosePriceTableForAnalysis.put(date, imnt, data.getPrice());
                    if (!date.isBefore(startDateOfInvestment))
                      adjustedClosePriceTable.put(date, imnt, data.getPrice());
                  });
        });
    log.debug(adjustedClosePriceTable.toString());
  }*/

}
