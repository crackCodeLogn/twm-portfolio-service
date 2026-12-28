package com.vv.personal.twm.portfolio.constants;

/**
 * @author Vivek
 * @since 2026-03-28
 */
public final class GlobalConstants {
  public static final String BANK_CRDB_SERVICE_FEIGN_NAME = "twm-bank-crdb-service";
  public static final String CALC_PYTHON_FEIGN_NAME = "twm-calc-py-engine";
  public static final String CALC_SERVICE_FEIGN_NAME = "twm-calc-service";
  public static final String MARKET_DATA_CRDB_SERVICE_FEIGN_NAME = "twm-market-data-crdb-service";
  public static final String MARKET_DATA_PYTHON_ENGINE_FEIGN_NAME = "twm-market-data-engine";

  // corp action related
  public static final String KEY_ROC_TOTAL_AMOUNT = "ROC_TOTAL_AMOUNT";
  public static final String KEY_ROC_PER_SHARE = "ROC_PER_SHARE";

  public static final String KEY_SPINOFF_PCT_PARENT_ACB_PCT = "SPCT_PARENT_ACB_PCT";
  public static final String KEY_SPINOFF_PCT_CHILD_ACB_PCT = "SPCT_CHILD_ACB_PCT";

  public static final String KEY_SPINOFF_FMV_CHILD_PER = "SFMV_CHILD_PER";
  public static final String KEY_SPINOFF_FMV_PARENT_ACB_REDUCES = "SFMV_PARENT_ACB_REDUCES";

  public static final String KEY_SPINOFF_CHILD_RATIO_QTY = "SPINOFF_CHILD_RATIO_QTY";
  public static final String KEY_SPINOFF_CHILD_TICKER = "SPINOFF_CHILD_TICKER";

  private GlobalConstants() {}
}
