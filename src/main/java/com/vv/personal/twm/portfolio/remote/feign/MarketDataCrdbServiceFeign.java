package com.vv.personal.twm.portfolio.remote.feign;

import static com.vv.personal.twm.portfolio.constants.GlobalConstants.MARKET_DATA_CRDB_SERVICE_FEIGN_NAME;

import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;
import com.vv.personal.twm.ping.remote.feign.PingFeign;
import java.util.List;
import java.util.Optional;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;

/**
 * @author Vivek
 * @since 2024-08-11
 */
@FeignClient(MARKET_DATA_CRDB_SERVICE_FEIGN_NAME)
public interface MarketDataCrdbServiceFeign extends PingFeign {

  // market-data

  @GetMapping("/crdb/mkt/data/{ticker}")
  MarketDataProto.Ticker getMarketDataByTicker(@PathVariable("ticker") String ticker);

  @GetMapping("/crdb/mkt/data/")
  MarketDataProto.Ticker getEntireMarketData();

  @GetMapping("/crdb/mkt/data/{ticker}/{limit}")
  Optional<MarketDataProto.Portfolio> getLimitedDataByTicker(
      @PathVariable("ticker") String ticker, @PathVariable("limit") int limit);

  @GetMapping("/crdb/mkt/data/unique/tickers")
  List<String> getAllUniqueTickers();

  @PostMapping("/crdb/mkt/data-single-ticker/")
  String addMarketDataForSingleTicker(@RequestBody MarketDataProto.Ticker ticker);

  @PostMapping("/crdb/mkt/data/")
  String addMarketData(@RequestBody MarketDataProto.Portfolio portfolio);

  @DeleteMapping("/crdb/mkt/data/{ticker}/{date}")
  String deleteMarketData(@PathVariable("ticker") String ticker, @PathVariable("date") int date);

  @PostMapping("/crdb/mkt/data/{ticker}/dates")
  String deleteMarketData(@PathVariable("ticker") String ticker, @RequestBody List<Integer> dates);

  // market-transactions

  @GetMapping("/crdb/mkt/transactions/{eventType}")
  Optional<MarketDataProto.Portfolio> getTransactions(@PathVariable("eventType") String eventType);

  @GetMapping("/crdb/mkt/transactions/dividends/{accountType}")
  Optional<MarketDataProto.Portfolio> getDividends(@PathVariable("accountType") String accountType);

  @PostMapping("/crdb/mkt/transactions/")
  String postTransactions(MarketDataProto.Portfolio portfolio);

  // market-corp-actions

  @GetMapping("/crdb/mkt/corp-actions/acb/{eventType}")
  Optional<MarketDataProto.Portfolio> getCorporateActions(
      @PathVariable("eventType") String eventType);

  @GetMapping("/crdb/mkt/corp-actions/acb/")
  Optional<MarketDataProto.Portfolio> getCorporateActions();

  @PostMapping("/crdb/mkt/corp-actions/acb/")
  String postCorporateActions(MarketDataProto.Portfolio portfolio);

  // market-metadata

  @PostMapping("/crdb/mkt/metadata/data-single-imnt")
  String addMarketMetaDataForSingleInstrument(@RequestBody MarketDataProto.Instrument instrument);

  @PostMapping("/crdb/mkt/metadata/data/")
  String addMarketMetaDataForPortfolio(
      @RequestParam("truncate") boolean truncateFirst,
      @RequestBody MarketDataProto.Portfolio portfolio);

  @GetMapping("/crdb/mkt/metadata/data/{ticker}")
  MarketDataProto.Instrument getMarketMetaDataByTicker(@PathVariable("ticker") String ticker);

  @GetMapping("/crdb/mkt/metadata/data/")
  MarketDataProto.Portfolio getEntireMarketMetaData();

  @DeleteMapping("/crdb/mkt/metadata/data/{ticker}")
  String deleteMarketMetaDataByTicker(@PathVariable("ticker") String ticker);

  @PostMapping("/crdb/mkt/metadata/data/{ticker}/upsert")
  String upsertMarketMetaDataForSingleTicker(
      @PathVariable("ticker") String ticker, @RequestBody MarketDataProto.Instrument instrument);

  @DeleteMapping("/crdb/mkt/metadata/data/")
  String truncateMetaData();
}
