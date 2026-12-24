package com.vv.personal.twm.portfolio.constants;

import com.vv.personal.twm.artifactory.generated.bank.BankProto;

public final class CurrencyConstants {
  public static final String FX_CAD_INR = "CADINR=X";
  public static final String FX_INR_CAD = "INRCAD=X";
  public static final String FX_USD_CAD = "USDCAD=X";

  public static final BankProto.CurrencyCode CURRENT_CCY =
      BankProto.CurrencyCode.CAD; // fixed for now

  private CurrencyConstants() {}
}
