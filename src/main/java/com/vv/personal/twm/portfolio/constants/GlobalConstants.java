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
  public static final String KEY_ROC_TOTAL_AMOUNT = "rocTotalAmount";
  public static final String KEY_ROC_PER_SHARE = "rocPerShare";

  public static final String KEY_PARENT_ACB_PCT = "parentAcbPct";
  public static final String KEY_CHILD_ACB_PCT = "childAcbPct";

  public static final String KEY_FMV_PER_CHILD = "fmvPerChild";
  public static final String KEY_REDUCES_PARENT_ACB = "reducesParentAcb";

  public static final String KEY_CHILD_RATIO_QTY = "ratio";
  public static final String KEY_CHILD_TICKER = "childTicker";

  // string constants
  public static final String DELIMITER_PIPE = "|";

  private GlobalConstants() {}
}
