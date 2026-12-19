package com.vv.personal.twm.portfolio.constants;

import com.google.common.collect.BiMap;
import com.google.common.collect.ImmutableBiMap;
import com.vv.personal.twm.artifactory.generated.bank.BankProto;

public final class CurrencyConstants {
  public static final String FX_CAD_INR = "CADINR=X";
  public static final BankProto.CurrencyCode CURRENT_CCY =
      BankProto.CurrencyCode.CAD; // fixed for now

  public static final BiMap<BankProto.CountryCode, BankProto.CurrencyCode> CCD_CCY_MAP =
      ImmutableBiMap.of(
          BankProto.CountryCode.CA, BankProto.CurrencyCode.CAD,
          BankProto.CountryCode.IN, BankProto.CurrencyCode.INR,
          BankProto.CountryCode.US, BankProto.CurrencyCode.USD);

  private CurrencyConstants() {}
}
