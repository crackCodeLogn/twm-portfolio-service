package com.vv.personal.twm.portfolio.util;

import com.google.common.collect.BiMap;
import com.google.common.collect.ImmutableBiMap;
import com.vv.personal.twm.artifactory.generated.bank.BankProto;
import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;

/**
 * todo - write tests
 *
 * @author Vivek
 * @since 2026-12-22
 */
public final class CurrencyUtil {

  private static final BiMap<BankProto.CountryCode, BankProto.CurrencyCode> CCD_CCY_MAP =
      ImmutableBiMap.<BankProto.CountryCode, BankProto.CurrencyCode>builder()
          .put(BankProto.CountryCode.CA, BankProto.CurrencyCode.CAD)
          .put(BankProto.CountryCode.IN, BankProto.CurrencyCode.INR)
          .put(BankProto.CountryCode.US, BankProto.CurrencyCode.USD)
          .build();

  private static final BiMap<BankProto.CurrencyCode, MarketDataProto.CurrencyCode>
      CCY_BANK_CCY_MKT_MAP =
          ImmutableBiMap.<BankProto.CurrencyCode, MarketDataProto.CurrencyCode>builder()
              .put(BankProto.CurrencyCode.CAD, MarketDataProto.CurrencyCode.CAD)
              .put(BankProto.CurrencyCode.USD, MarketDataProto.CurrencyCode.USD)
              .put(BankProto.CurrencyCode.INR, MarketDataProto.CurrencyCode.INR)
              .build();

  private CurrencyUtil() {}

  public static BankProto.CurrencyCode getCcyForCcd(BankProto.CountryCode ccd) {
    return CCD_CCY_MAP.get(ccd);
  }

  /** Direct translation currently, between Country of MarketData to CurrencyCode of Bank */
  public static BankProto.CurrencyCode getCcyForCountry(MarketDataProto.Country cty) {
    BankProto.CountryCode ccd = CountryUtil.getCcd(cty).orElseThrow(IllegalStateException::new);
    return getCcyForCcd(ccd);
  }

  /**
   * Direct translation currently, between Country of MarketData to CurrencyCode of Bank, and
   * CurrencyCode!
   */
  public static MarketDataProto.CurrencyCode getMktCcyForCountry(MarketDataProto.Country cty) {
    BankProto.CountryCode ccd = CountryUtil.getCcd(cty).orElseThrow(IllegalStateException::new);
    return CCY_BANK_CCY_MKT_MAP.get(getCcyForCcd(ccd));
  }

  public static BankProto.CountryCode getCcdForCcy(BankProto.CurrencyCode ccy) {
    return CCD_CCY_MAP.inverse().get(ccy);
  }

  // test
  public static MarketDataProto.Country getMktCcdForMktCcy(MarketDataProto.CurrencyCode ccy) {
    return CountryUtil.getCountry(
            CCD_CCY_MAP.inverse().get(CCY_BANK_CCY_MKT_MAP.inverse().get(ccy)))
        .orElseThrow(IllegalStateException::new);
  }
}
