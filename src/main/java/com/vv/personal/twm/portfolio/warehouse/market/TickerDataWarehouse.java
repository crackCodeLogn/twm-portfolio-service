package com.vv.personal.twm.portfolio.warehouse.market;

import java.time.LocalDate;
import java.util.List;
import java.util.TreeSet;

/**
 * @author Vivek
 * @since 2023-11-24
 */
public interface TickerDataWarehouse {

  void put(LocalDate date, String imnt, Double price);

  Double get(LocalDate date, String imnt);

  void delete(LocalDate date, String imnt);

  boolean contains(LocalDate date, String imnt);

  List<LocalDate> getDates();

  TreeSet<String> getInstruments();
}
