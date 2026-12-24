package com.vv.personal.twm.portfolio.util;

import static org.apache.commons.lang3.StringUtils.EMPTY;

import com.google.common.collect.BiMap;
import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.vv.personal.twm.artifactory.generated.bank.BankProto;
import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;
import com.vv.personal.twm.portfolio.constants.CurrencyConstants;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * todo - write tests
 *
 * @author Vivek
 * @since 2026-12-22
 */
public final class CountryUtil {

  private static final Map<MarketDataProto.Country, String> COUNTRY_MARKET_RETURN_SYMBOL_MAP =
      ImmutableMap.<MarketDataProto.Country, String>builder()
          .put(MarketDataProto.Country.CA, "^GSPTSE") // S&P/TSX Composite Index
          .put(MarketDataProto.Country.US, "^GSPC") // S&P 500 Index
          .put(MarketDataProto.Country.IN, "^NSEI") // Nifty 50 Index
          .build();

  private static final Map<MarketDataProto.Country, String>
      COUNTRY_RISK_FREE_RETURN_CUSTOM_SYMBOL_MAP =
          ImmutableMap.<MarketDataProto.Country, String>builder() // 10 year treasury bonds
              .put(MarketDataProto.Country.CA, "^RF-CA") // BD.CDN.10YR.DQ.YLD
              .put(MarketDataProto.Country.US, "^RF-US") // 10 YR
              .build();

  private static final Map<MarketDataProto.Country, List<MarketDataProto.AccountType>>
      COUNTRY_MARKET_ACCOUNT_TYPES =
          ImmutableMap.<MarketDataProto.Country, List<MarketDataProto.AccountType>>builder()
              .put(
                  MarketDataProto.Country.CA,
                  Lists.newArrayList(
                      MarketDataProto.AccountType.TFSA,
                      MarketDataProto.AccountType.NR,
                      MarketDataProto.AccountType.FHSA,
                      MarketDataProto.AccountType.RRSP))
              .put(MarketDataProto.Country.IN, Lists.newArrayList(MarketDataProto.AccountType.NR))
              .put(MarketDataProto.Country.US, Lists.newArrayList(MarketDataProto.AccountType.NR))
              .build();

  private static final BiMap<MarketDataProto.Country, BankProto.CountryCode> MKT_COUNTRY_CCD_MAP =
      ImmutableBiMap.<MarketDataProto.Country, BankProto.CountryCode>builder()
          .put(MarketDataProto.Country.CA, BankProto.CountryCode.CA)
          .put(MarketDataProto.Country.US, BankProto.CountryCode.US)
          .put(MarketDataProto.Country.IN, BankProto.CountryCode.IN)
          .build();

  private static final Map<MarketDataProto.Country, String> COUNTRY_YFINANCE_EXTENSION_MAP =
      ImmutableMap.<MarketDataProto.Country, String>builder()
          .put(MarketDataProto.Country.CA, "TO")
          .put(MarketDataProto.Country.US, "")
          .put(MarketDataProto.Country.IN, "NS") // nifty-50
          .build();

  private static final Map<MarketDataProto.Country, String> FX_TO_CAD_MAP =
      ImmutableMap.<MarketDataProto.Country, String>builder()
          .put(MarketDataProto.Country.US, CurrencyConstants.FX_USD_CAD)
          .put(MarketDataProto.Country.IN, CurrencyConstants.FX_INR_CAD)
          .build();

  private CountryUtil() {}

  public static Optional<String> getIndexForCountry(MarketDataProto.Country country) {
    return Optional.ofNullable(COUNTRY_MARKET_RETURN_SYMBOL_MAP.get(country));
  }

  public static Set<String> getRiskFreeReturnBondMarkers() {
    return Sets.newHashSet(COUNTRY_RISK_FREE_RETURN_CUSTOM_SYMBOL_MAP.values());
  }

  public static Optional<String> getRiskFreeReturnBondMarker(MarketDataProto.Country country) {
    return Optional.ofNullable(COUNTRY_RISK_FREE_RETURN_CUSTOM_SYMBOL_MAP.get(country));
  }

  public static List<MarketDataProto.AccountType> getAccountTypesForCountry(
      MarketDataProto.Country country) {
    return COUNTRY_MARKET_ACCOUNT_TYPES.getOrDefault(country, List.of());
  }

  public static Optional<BankProto.CountryCode> getCcd(MarketDataProto.Country country) {
    return MKT_COUNTRY_CCD_MAP.containsKey(country)
        ? Optional.of(MKT_COUNTRY_CCD_MAP.get(country))
        : Optional.empty();
  }

  public static Optional<MarketDataProto.Country> getCountry(BankProto.CountryCode ccd) {
    return MKT_COUNTRY_CCD_MAP.inverse().containsKey(ccd)
        ? Optional.of(MKT_COUNTRY_CCD_MAP.inverse().get(ccd))
        : Optional.empty();
  }

  public static String getExtension(MarketDataProto.Country country) {
    return COUNTRY_YFINANCE_EXTENSION_MAP.getOrDefault(country, EMPTY);
  }

  public static String getFxToCadTicker(MarketDataProto.Country country) {
    return FX_TO_CAD_MAP.getOrDefault(country, EMPTY);
  }
}
