package com.vv.personal.twm.portfolio.remote.market.transactions;

import static com.vv.personal.twm.portfolio.constants.GlobalConstants.DELIMITER_PIPE;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_CHILD_ACB_PCT;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_CHILD_RATIO_QTY;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_CHILD_TICKER;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_FMV_PER_CHILD;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_PARENT_ACB_PCT;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_REDUCES_PARENT_ACB;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_ROC_PER_SHARE;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_ROC_TOTAL_AMOUNT;
import static com.vv.personal.twm.portfolio.util.SanitizerUtil.*;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Sets;
import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;
import com.vv.personal.twm.portfolio.util.CountryUtil;
import com.vv.personal.twm.portfolio.util.CsvDownloaderUtil;
import com.vv.personal.twm.portfolio.util.CurrencyUtil;
import com.vv.personal.twm.portfolio.util.DateFormatUtil;
import com.vv.personal.twm.portfolio.util.TextReaderUtil;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

/**
 * @author Vivek
 * @since 2024-12-07
 */
@Slf4j
public class DownloadMarketTransactions {

  private static final Set<MarketDataProto.EventType>
      EVENT_TYPES_TO_IGNORE_ACCOUNT_TYPE_IN_ORDER_ID =
          Sets.newHashSet(
              MarketDataProto.EventType.ET_BUY,
              MarketDataProto.EventType.ET_SELL,
              MarketDataProto.EventType.ET_DIV);

  private static final Map<String, String> CUSTOM_TICKER_SYMBOL_MAP =
      ImmutableMap.<String, String>builder()
          .put("BEP.UN", "BEP-UN")
          .put("BIP.UN", "BIP-UN")
          .put("CAR.UN", "CAR-UN")
          .put("CHP.UN", "CHP-UN")
          .put("CRT.UN", "CRT-UN")
          .put("GIB.A", "GIB-A")
          .put("GRT.UN", "GRT-UN")
          .put("QBR.B", "QBR-B")
          .put("RCI.B", "RCI-B")
          .put("REI.UN", "REI-UN")
          .put("SRU.UN", "SRU-UN")
          .put("TECK.B", "TECK-B")
          .build();

  private static final Map<String, String> STK_EXCHANGE_MAP =
      ImmutableMap.<String, String>builder().put("ALV", "V").put("AFM", "V").build();

  public static MarketDataProto.Portfolio downloadMarketTransactions(
      String fileLocation, MarketDataProto.EventType eventType) {
    MarketDataProto.Portfolio.Builder portfolio = MarketDataProto.Portfolio.newBuilder();

    List<String> lines = TextReaderUtil.readTextLines(fileLocation);
    if (lines.isEmpty()) {
      log.error("Empty file {}", fileLocation);
      return portfolio.build();
    }

    String link = lines.get(0).strip();
    String downloadLocation =
        CsvDownloaderUtil.downloadCsv(link, "transactions-" + eventType.name());
    if (StringUtils.isEmpty(downloadLocation)) {
      log.error("Empty / Missing download location {}", link);
      return portfolio.build();
    }

    List<List<String>> transactionsLines = TextReaderUtil.readCsvLines(downloadLocation);
    if (transactionsLines.isEmpty()) {
      log.error("Empty / Missing transactions file {}", downloadLocation);
      return portfolio.build();
    }

    return extractMarketTransactions(portfolio, transactionsLines, eventType);
  }

  public static MarketDataProto.Portfolio downloadMarketCorporateActions(String fileLocation) {
    MarketDataProto.Portfolio.Builder portfolio = MarketDataProto.Portfolio.newBuilder();

    List<String> lines = TextReaderUtil.readTextLines(fileLocation);
    if (lines.isEmpty()) {
      log.error("Empty file {}", fileLocation);
      return portfolio.build();
    }

    String link = lines.get(0).strip();
    String downloadLocation = CsvDownloaderUtil.downloadCsv(link, "corp-actions");
    if (StringUtils.isEmpty(downloadLocation)) {
      log.error("Empty / Missing download location {}", link);
      return portfolio.build();
    }

    List<List<String>> transactionsLines = TextReaderUtil.readCsvLines(downloadLocation);
    if (transactionsLines.isEmpty()) {
      log.error("Empty / Missing corp-actions file {}", downloadLocation);
      return portfolio.build();
    }

    return extractMarketCorporateActions(portfolio, transactionsLines);
  }

  public static MarketDataProto.Portfolio downloadMarketDividendTransactions(
      String fileLocation, MarketDataProto.AccountType accountType) {
    MarketDataProto.Portfolio.Builder portfolio = MarketDataProto.Portfolio.newBuilder();

    List<String> lines = TextReaderUtil.readTextLines(fileLocation);
    if (lines.isEmpty()) {
      log.error("Empty file {}", fileLocation);
      return portfolio.build();
    }

    String link = lines.get(0).strip();
    String downloadLocation =
        CsvDownloaderUtil.downloadCsv(link, "dividends-" + accountType.name());
    if (StringUtils.isEmpty(downloadLocation)) {
      log.error("Empty / Missing download location {}", link);
      return portfolio.build();
    }

    List<List<String>> transactionsLines = TextReaderUtil.readCsvLines(downloadLocation);
    if (transactionsLines.isEmpty()) {
      log.error("Empty / Missing dividends transactions file {}", downloadLocation);
      return portfolio.build();
    }

    return extractMarketTransactions(portfolio, transactionsLines, accountType);
  }

  public static MarketDataProto.Portfolio downloadMarketRegisteredAccountContributions(
      String fileLocation, MarketDataProto.AccountType accountType) {
    MarketDataProto.Portfolio.Builder portfolio = MarketDataProto.Portfolio.newBuilder();

    List<String> lines = TextReaderUtil.readTextLines(fileLocation);
    if (lines.isEmpty()) {
      log.error("Empty file {}", fileLocation);
      return portfolio.build();
    }

    String link = lines.get(0).strip();
    String downloadLocation =
        CsvDownloaderUtil.downloadCsv(link, "contributions-" + accountType.name());
    if (StringUtils.isEmpty(downloadLocation)) {
      log.error("Empty / Missing download location {}", link);
      return portfolio.build();
    }

    List<List<String>> transactionsLines = TextReaderUtil.readCsvLines(downloadLocation);
    if (transactionsLines.isEmpty()) {
      log.error("Empty / Missing registered account transactions file {}", downloadLocation);
      return portfolio.build();
    }

    return extractMarketRegisteredAccountTransactions(portfolio, transactionsLines, accountType);
  }

  private static MarketDataProto.Portfolio extractMarketTransactions(
      MarketDataProto.Portfolio.Builder portfolio,
      List<List<String>> transactionsLines,
      MarketDataProto.EventType eventType) {

    for (int i = 1; i < transactionsLines.size(); i++) { // skipping the first line as header
      List<String> parts = transactionsLines.get(i);
      if (parts.size() < 14) {
        log.warn("Failed to parse market transaction {}", parts);
        continue;
      }

      String imntCode = parts.get(0);
      if (imntCode.isBlank()) continue;

      double qty = Double.parseDouble(parts.get(1));
      double price = Double.parseDouble(parts.get(2));
      double pricerPerShare = Double.parseDouble(parts.get(3));
      int tradeDate = DateFormatUtil.getDate(parts.get(4));
      int settlementDate = DateFormatUtil.getDate(parts.get(5));
      String sector = parts.get(6);
      MarketDataProto.AccountType accountType =
          MarketDataProto.AccountType.valueOf(parts.get(7).strip().toUpperCase());
      String orderId = parts.get(8);
      String cusip = parts.get(9);
      String accountNumber = parts.get(10);
      String transactionType = parts.get(11).toLowerCase();
      String imntName = parts.get(12);
      MarketDataProto.Country countryCode = MarketDataProto.Country.valueOf(parts.get(13));
      // String directionFromSheet = parts.get(14); // not reqd
      double commissionOrFxFee = Double.parseDouble(parts.get(15)); // always in CAD
      String notes = parts.get(16);

      String symbol = getSymbol(imntCode, countryCode);

      MarketDataProto.Value value =
          MarketDataProto.Value.newBuilder().setDate(tradeDate).setPrice(price).build();
      MarketDataProto.Ticker ticker =
          MarketDataProto.Ticker.newBuilder()
              .setSymbol(symbol)
              .setName(imntName)
              .setSector(sector)
              .setType(determineImntType(sector))
              .addData(value)
              .build();
      MarketDataProto.Instrument instrument =
          MarketDataProto.Instrument.newBuilder()
              .setTicker(ticker)
              .setQty(qty)
              .setAccountType(accountType)
              .setEventType(eventType)
              .setCcy(CurrencyUtil.getMktCcyForCountry(countryCode))
              .setIssueCountry(countryCode) // skipping origin country for now
              .putMetaData("pricePerShare", String.valueOf(pricerPerShare))
              .putMetaData("settlementDate", String.valueOf(settlementDate))
              .putMetaData("orderId", orderId)
              .putMetaData("cusip", cusip)
              .putMetaData("accountNumber", accountNumber)
              .putMetaData("transactionType", transactionType)
              .putMetaData("countryCode", countryCode.name())
              .putMetaData("commissionOrFxFee", String.valueOf(commissionOrFxFee))
              .putMetaData("notes", notes)
              .build();
      portfolio.addInstruments(instrument);
    }

    return portfolio.build();
  }

  private static MarketDataProto.Portfolio extractMarketCorporateActions(
      MarketDataProto.Portfolio.Builder portfolio, List<List<String>> transactionsLines) {

    Map<String, Integer> columnIndexMap = new HashMap<>(transactionsLines.get(0).size());
    for (int i = 0; i < transactionsLines.get(0).size(); i++)
      columnIndexMap.put(transactionsLines.get(0).get(i), i);

    for (int i = 1; i < transactionsLines.size(); i++) { // skipping the first line as header
      List<String> parts = transactionsLines.get(i);
      if (parts.size() < 16) {
        log.warn("Failed to parse market corp-actions {}", parts);
        continue;
      }
      String parentTicker = getNullableString(parts, "ParentTicker", columnIndexMap);
      String orderId = getNullableString(parts, "OrderId", columnIndexMap);
      String eventTypeStr = getNullableString(parts, "EventType", columnIndexMap);
      Integer effectiveDate = getNullableInteger(parts, "EffectiveDate", columnIndexMap);

      if (StringUtils.isEmpty(parentTicker)
          || StringUtils.isEmpty(orderId)
          || StringUtils.isEmpty(eventTypeStr)
          || effectiveDate == null) {
        throw new IllegalStateException(
            "Either of the 4 essential fields are empty in corp action data record from upstream");
      }

      MarketDataProto.EventType eventType;
      try {
        eventType = MarketDataProto.EventType.valueOf(eventTypeStr);
      } catch (Exception e) {
        throw new IllegalArgumentException(
            "Unsupported event type of corp action: " + eventTypeStr);
      }

      String countryCodeStr = parts.get(columnIndexMap.get("CountryCode"));
      MarketDataProto.Country ccd = MarketDataProto.Country.valueOf(countryCodeStr);

      parentTicker = getSymbol(parentTicker, ccd);

      String accountType = getNullableString(parts, "AccountType", columnIndexMap);
      String childTicker = getNullableString(parts, "ChildTicker", columnIndexMap);
      if (!StringUtils.isEmpty(childTicker)) childTicker = getSymbol(childTicker, ccd);

      String ratio = getNullableString(parts, "Ratio", columnIndexMap);
      String rocPerShare = getNullableString(parts, "RocPerShare", columnIndexMap);
      String rocTotalAmount = getNullableString(parts, "RocTotalAmount", columnIndexMap);
      String parentAcbPct = getNullableString(parts, "ParentAcbPct", columnIndexMap);
      String childAcbPct = getNullableString(parts, "ChildAcbPct", columnIndexMap);
      String fmvPerChild = getNullableString(parts, "FmvPerChild", columnIndexMap);
      String reducesParentAcb = getNullableString(parts, "ReducesParentAcb", columnIndexMap);
      String priorityOverride = getNullableString(parts, "PriorityOverride", columnIndexMap);
      String notes = parts.get(columnIndexMap.get("Notes"));

      if (StringUtils.isEmpty(accountType)) {
        throw new IllegalArgumentException("AccountType cannot be empty, violating: " + orderId);
      }
      List<MarketDataProto.AccountType> accountTypes =
          Arrays.stream(StringUtils.split(accountType, DELIMITER_PIPE))
              .map(MarketDataProto.AccountType::valueOf)
              .toList();

      for (MarketDataProto.AccountType type : accountTypes) {
        if (!EVENT_TYPES_TO_IGNORE_ACCOUNT_TYPE_IN_ORDER_ID.contains(eventType)) {
          orderId = String.format("%s-%s", orderId, type);
        }

        MarketDataProto.Instrument.Builder builder =
            MarketDataProto.Instrument.newBuilder()
                .setEventType(eventType)
                .setNotes(notes)
                .putMetaData("orderId", orderId)
                .setCcy(CurrencyUtil.getMktCcyForCountry(ccd))
                .setOriginCountry(ccd)
                .setAccountType(type)
                .setTicker(
                    MarketDataProto.Ticker.newBuilder()
                        .setSymbol(parentTicker)
                        .addData(MarketDataProto.Value.newBuilder().setDate(effectiveDate).build())
                        .build());

        putIfNotNull(builder, KEY_CHILD_TICKER, childTicker);
        putIfNotNull(builder, KEY_CHILD_RATIO_QTY, ratio); // parsed to double on compute
        putIfNotNull(builder, KEY_ROC_PER_SHARE, rocPerShare);
        putIfNotNull(builder, KEY_ROC_TOTAL_AMOUNT, rocTotalAmount);
        putIfNotNull(builder, KEY_PARENT_ACB_PCT, parentAcbPct);
        putIfNotNull(builder, KEY_CHILD_ACB_PCT, childAcbPct);
        putIfNotNull(builder, KEY_FMV_PER_CHILD, fmvPerChild);
        putIfNotNull(builder, KEY_REDUCES_PARENT_ACB, reducesParentAcb);
        putIfNotNull(builder, "priorityOverride", priorityOverride);

        portfolio.addInstruments(builder.build());
      }
    }

    return portfolio.build();
  }

  private static MarketDataProto.Portfolio extractMarketTransactions(
      MarketDataProto.Portfolio.Builder portfolio,
      List<List<String>> transactionsLines,
      MarketDataProto.AccountType accountType) {
    if (accountType == MarketDataProto.AccountType.NR)
      return extractNrDividends(portfolio, transactionsLines);
    else if (accountType == MarketDataProto.AccountType.TFSA)
      return extractTfsaDividends(portfolio, transactionsLines);
    else if (accountType == MarketDataProto.AccountType.FHSA)
      return extractFhsaDividends(portfolio, transactionsLines);
    return portfolio.build();
  }

  private static MarketDataProto.Portfolio extractNrDividends(
      MarketDataProto.Portfolio.Builder portfolio, List<List<String>> transactionsLines) {

    for (int i = 1; i < transactionsLines.size(); i++) { // skipping the first line as header
      List<String> parts = transactionsLines.get(i);
      if (parts.size() < 4) {
        log.warn("Failed to parse nr dividend transaction {}", parts);
        continue;
      }

      String date = sanitizeString(parts.get(0));
      double dividend = sanitizeDouble(parts.get(1));
      String purposeTicker = sanitizeString(parts.get(2));
      String type = sanitizeString(parts.get(3)).toLowerCase();
      boolean isManufactured = purposeTicker.endsWith("-m");
      if (!"div".equals(type)) continue;
      if (isManufactured) purposeTicker = purposeTicker.substring(0, purposeTicker.length() - 2);

      String symbol =
          getSymbol(
              purposeTicker, MarketDataProto.Country.CA); // nr is strictly canadian at this point
      int divDate = DateFormatUtil.getDate(date);

      MarketDataProto.Instrument instrument =
          generateDividendInstrument(
              symbol, divDate, dividend, MarketDataProto.AccountType.NR, isManufactured);
      portfolio.addInstruments(instrument);
    }
    return portfolio.build();
  }

  private static MarketDataProto.Portfolio extractTfsaDividends(
      MarketDataProto.Portfolio.Builder portfolio, List<List<String>> transactionsLines) {
    for (int i = 1; i < transactionsLines.size(); i++) { // skipping the first line as header
      List<String> parts = transactionsLines.get(i);
      if (parts.size() < 7) {
        log.warn("Failed to parse tfsa dividend transaction {}", parts);
        continue;
      }

      String date = sanitizeString(parts.get(0));
      double dividend = sanitizeDouble(parts.get(1));
      String purposeTicker = sanitizeString(parts.get(5));
      String type = sanitizeString(parts.get(6)).toLowerCase();
      boolean isManufactured = purposeTicker.endsWith("-m");
      if (!"div".equals(type)) continue;
      if (isManufactured) purposeTicker = purposeTicker.substring(0, purposeTicker.length() - 2);

      String symbol =
          getSymbol(
              purposeTicker, MarketDataProto.Country.CA); // nr is strictly canadian at this point
      int divDate = DateFormatUtil.getDate(date);

      MarketDataProto.Instrument instrument =
          generateDividendInstrument(
              symbol, divDate, dividend, MarketDataProto.AccountType.TFSA, isManufactured);
      portfolio.addInstruments(instrument);
    }
    return portfolio.build();
  }

  private static MarketDataProto.Portfolio extractFhsaDividends(
      MarketDataProto.Portfolio.Builder portfolio, List<List<String>> transactionsLines) {
    for (int i = 1; i < transactionsLines.size(); i++) { // skipping the first line as header
      List<String> parts = transactionsLines.get(i);
      if (parts.size() < 7) {
        log.warn("Failed to parse fhsa dividend transaction {}", parts);
        continue;
      }

      String date = sanitizeString(parts.get(0));
      double dividend = sanitizeDouble(parts.get(1));
      String purposeTicker = sanitizeString(parts.get(5));
      String type = sanitizeString(parts.get(6)).toLowerCase();
      boolean isManufactured = purposeTicker.endsWith("-m");
      if (!"div".equals(type)) continue;
      if (isManufactured) purposeTicker = purposeTicker.substring(0, purposeTicker.length() - 2);

      String symbol =
          getSymbol(
              purposeTicker, MarketDataProto.Country.CA); // nr is strictly canadian at this point
      int divDate = DateFormatUtil.getDate(date);

      MarketDataProto.Instrument instrument =
          generateDividendInstrument(
              symbol, divDate, dividend, MarketDataProto.AccountType.FHSA, isManufactured);
      portfolio.addInstruments(instrument);
    }
    return portfolio.build();
  }

  private static MarketDataProto.Portfolio extractMarketRegisteredAccountTransactions(
      MarketDataProto.Portfolio.Builder portfolio,
      List<List<String>> transactionsLines,
      MarketDataProto.AccountType accountType) {
    if (accountType != MarketDataProto.AccountType.TFSA
        && accountType != MarketDataProto.AccountType.FHSA)
      throw new IllegalStateException("Not supported as selected account type is Non-Registered");

    return extractRegisteredTransactions(portfolio, transactionsLines, accountType);
  }

  private static MarketDataProto.Portfolio extractRegisteredTransactions(
      MarketDataProto.Portfolio.Builder portfolio,
      List<List<String>> transactionsLines,
      MarketDataProto.AccountType accountType) {
    double maxContributionLimit = 0.0;
    for (int i = 1; i < transactionsLines.size(); i++) { // skipping the first line as header
      List<String> parts = transactionsLines.get(i);
      if (parts.size() < 7) {
        log.warn("Failed to parse {} registered transactions {}", accountType, parts);
        continue;
      }

      String date = sanitizeString(parts.get(0));
      double contributionAmount = sanitizeDouble(parts.get(1));
      String type = sanitizeString(parts.get(6)).toLowerCase();
      // maxContributionLimit = Math.max(contributionAmount, sanitizeDouble(parts.get(3)));
      maxContributionLimit =
          sanitizeDouble(parts.get(3)); // keep on overwriting until last active record

      if (!"push".equals(type) && !"gic".equals(type)) continue;
      // 2 types of contributions -> push::to WS, gic::to GIC

      int contributionDate = DateFormatUtil.getDate(date);
      boolean isGic = "gic".equals(type);

      MarketDataProto.Instrument instrument =
          generateRegisteredContributionInstrument(
              contributionDate, contributionAmount, accountType, isGic);
      portfolio.addInstruments(instrument);
    }
    portfolio.addInstruments(
        generateRegisteredContributionInstrument(-1, maxContributionLimit, accountType, false));
    return portfolio.build();
  }

  private static MarketDataProto.Instrument generateDividendInstrument(
      String symbol,
      int date,
      double dividend,
      MarketDataProto.AccountType accountType,
      boolean isManufactured) {
    return MarketDataProto.Instrument.newBuilder()
        .setAccountType(accountType)
        .setEventType(MarketDataProto.EventType.ET_DIV)
        .setTicker(
            MarketDataProto.Ticker.newBuilder()
                .setSymbol(symbol)
                .addData(
                    MarketDataProto.Value.newBuilder().setDate(date).setPrice(dividend).build())
                .build())
        .putMetaData("orderId", generateDividendOrderId(symbol, date, accountType, isManufactured))
        .putMetaData("isManufactured", String.valueOf(isManufactured))
        .build();
  }

  private static MarketDataProto.Instrument generateRegisteredContributionInstrument(
      int date, double amount, MarketDataProto.AccountType accountType, boolean isGic) {
    return MarketDataProto.Instrument.newBuilder()
        .setAccountType(accountType)
        .setTicker(
            MarketDataProto.Ticker.newBuilder()
                .addData(MarketDataProto.Value.newBuilder().setDate(date).setPrice(amount).build())
                .build())
        .putMetaData("isGic", String.valueOf(isGic))
        .build();
  }

  private static String generateDividendOrderId(
      String symbol, int date, MarketDataProto.AccountType accountType, boolean isManufactured) {
    return String.format("DIVIDEND_%d-%s-%d-%s", date, accountType, isManufactured ? 1 : 0, symbol);
  }

  private static String getSymbol(String imntCode, MarketDataProto.Country country) {
    imntCode = imntCode.strip();
    // custom ticker symbol mapping
    if (CUSTOM_TICKER_SYMBOL_MAP.containsKey(imntCode)) {
      imntCode = CUSTOM_TICKER_SYMBOL_MAP.get(imntCode);
    }

    String tickerExtension =
        STK_EXCHANGE_MAP.containsKey(imntCode)
            ? STK_EXCHANGE_MAP.get(imntCode)
            : CountryUtil.getExtension(country);
    return tickerExtension.isEmpty() ? imntCode : String.format("%s.%s", imntCode, tickerExtension);
  }

  private static MarketDataProto.InstrumentType determineImntType(String sector) {
    sector = sector.toLowerCase();
    if (sector.contains("etf")) return MarketDataProto.InstrumentType.ETF;
    return MarketDataProto.InstrumentType.EQUITY; // improve later if more types come in
  }

  static void main() {
    MarketDataProto.Portfolio portfolio;
    /*portfolio = downloadMarketTransactions("/var/mkt-data-b.txt", MarketDataProto.EventType.ET_BUY);
    System.out.println(portfolio);

    portfolio =
        downloadMarketDividendTransactions(
            "/var/mkt-data-div-t.txt", MarketDataProto.AccountType.TFSA);
    System.out.println(portfolio);
    double totalDividend = 0.0;
    for (MarketDataProto.Instrument instrument : portfolio.getInstrumentsList()) {
      totalDividend += instrument.getTicker().getData(0).getPrice();
    }
    System.out.println("totalDividend for t => $" + totalDividend);

    portfolio =
        downloadMarketDividendTransactions(
            "/var/mkt-data-div-n.txt", MarketDataProto.AccountType.NR);
    System.out.println(portfolio);
    totalDividend = 0.0;
    for (MarketDataProto.Instrument instrument : portfolio.getInstrumentsList()) {
      totalDividend += instrument.getTicker().getData(0).getPrice();
    }
    System.out.println("totalDividend for n => $" + totalDividend);*/

    portfolio = downloadMarketCorporateActions("/var/mkt-data-corp-actions-acb.txt");
    System.out.println(portfolio);
  }

  private static void putIfNotNull(
      MarketDataProto.Instrument.Builder builder, String key, String val) {
    if (val != null) builder.putMetaData(key, val);
  }

  private static String getNullableString(
      List<String> parts, String key, Map<String, Integer> colIdxMap) {
    String val = parts.get(colIdxMap.get(key));
    return StringUtils.isEmpty(val) ? null : val;
  }

  private static Integer getNullableInteger(
      List<String> parts, String key, Map<String, Integer> colIdxMap) {
    String val = getNullableString(parts, key, colIdxMap);
    return val == null ? null : Integer.parseInt(val);
  }
}
