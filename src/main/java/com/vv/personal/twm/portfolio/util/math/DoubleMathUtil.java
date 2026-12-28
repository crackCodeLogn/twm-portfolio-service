package com.vv.personal.twm.portfolio.util.math;

/**
 * @author Vivek
 * @since 2026-12-27
 */
public final class DoubleMathUtil {
  private static final double DELTA_PRECISION = Math.pow(10, -6);

  private DoubleMathUtil() {}

  public static boolean eq(double a, double b) {
    return Math.abs(a - b) <= DELTA_PRECISION;
  }

  public static boolean gt(double a, double b) {
    return (a - b) > DELTA_PRECISION;
  }

  public static boolean gte(double a, double b) {
    return (a - b) >= -DELTA_PRECISION;
  }

  public static boolean lt(double a, double b) {
    return (b - a) > DELTA_PRECISION;
  }

  public static boolean lte(double a, double b) {
    return (b - a) >= -DELTA_PRECISION;
  }
}
