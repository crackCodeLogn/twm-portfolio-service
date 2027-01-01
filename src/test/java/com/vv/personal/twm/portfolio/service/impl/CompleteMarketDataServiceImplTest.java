package com.vv.personal.twm.portfolio.service.impl;

import static com.vv.personal.twm.portfolio.TestConstants.DELTA_PRECISION;
import static com.vv.personal.twm.portfolio.TestConstants.DELTA_PRECISION2;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_CHILD_RATIO_QTY;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_CHILD_TICKER;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_FMV_PER_CHILD;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_REDUCES_PARENT_ACB;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;
import com.vv.personal.twm.portfolio.cache.DateLocalDateCache;
import com.vv.personal.twm.portfolio.cache.KeyInstrumentValueCache;
import com.vv.personal.twm.portfolio.model.market.DataList;
import com.vv.personal.twm.portfolio.model.market.DividendRecord;
import com.vv.personal.twm.portfolio.model.market.SellRecord;
import com.vv.personal.twm.portfolio.model.tracking.ProgressTracker;
import com.vv.personal.twm.portfolio.remote.feign.CalcPythonEngine;
import com.vv.personal.twm.portfolio.remote.feign.MarketDataCrdbServiceFeign;
import com.vv.personal.twm.portfolio.remote.feign.MarketDataPythonEngineFeign;
import com.vv.personal.twm.portfolio.service.*;
import com.vv.personal.twm.portfolio.util.DateFormatUtil;
import com.vv.personal.twm.portfolio.util.TestInstrument;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * @author Vivek
 * @since 2024-09-13
 */
@ExtendWith(MockitoExtension.class)
class CompleteMarketDataServiceImplTest {

  @Mock private TickerDataWarehouseService tickerDataWarehouseService;
  @Mock private MarketDataPythonEngineFeign marketDataPythonEngineFeign;
  @Mock private CalcPythonEngine calcPythonEngine;
  @Mock private ProgressTrackerService progressTrackerService;
  @Mock private ComputeMarketStatisticsService computeMarketStatisticsService;
  @Mock private MarketDataCrdbServiceFeign marketDataCrdbServiceFeign;
  @Mock private InstrumentMetaDataService instrumentMetaDataService;
  @Mock private ShutdownManager shutdownManager;

  private CompleteMarketDataServiceImpl completeMarketDataService;

  @BeforeEach
  void setUp() {
    completeMarketDataService =
        new CompleteMarketDataServiceImpl(
            new DateLocalDateCache(),
            new KeyInstrumentValueCache(),
            instrumentMetaDataService,
            null,
            tickerDataWarehouseService,
            marketDataPythonEngineFeign,
            calcPythonEngine,
            progressTrackerService,
            computeMarketStatisticsService,
            marketDataCrdbServiceFeign,
            shutdownManager);
    clearInvocations(progressTrackerService);
    clearInvocations(tickerDataWarehouseService);
  }

  @Test
  public void populateMap() {
    MarketDataProto.Portfolio portfolio =
        MarketDataProto.Portfolio.newBuilder().addAllInstruments(generateTestInstruments()).build();
    System.out.println(portfolio);

    completeMarketDataService.populate(portfolio);
    completeMarketDataService.computeAcb();
    Map<String, Map<MarketDataProto.AccountType, DataList>> result =
        completeMarketDataService.getMarketData();

    assertFalse(result.isEmpty());
    assertTrue(result.containsKey("CM.TO"));
    DataList cibcTfsaList = result.get("CM.TO").get(MarketDataProto.AccountType.TFSA);
    assertNotNull(cibcTfsaList);
    assertEquals(3, cibcTfsaList.getBlocks());
    assertEquals(50.1, cibcTfsaList.getHead().getAcb().getTotalAcb());
    assertEquals(
        25.05, cibcTfsaList.getHead().getNext().getAcb().getTotalAcb(), DELTA_PRECISION2); // 25.05
    assertEquals(175.05, cibcTfsaList.getTail().getAcb().getTotalAcb());

    DataList cmNrList = result.get("CM.TO").get(MarketDataProto.AccountType.NR);
    assertNotNull(cmNrList);
    assertEquals(1, cmNrList.getBlocks());
    assertEquals(150, cmNrList.getHead().getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(15, cmNrList.getHead().getAcb().getAcbPerUnit(), DELTA_PRECISION);

    assertTrue(result.containsKey("BNS.TO"));
    DataList bnsTfsaList = result.get("BNS.TO").get(MarketDataProto.AccountType.TFSA);
    assertNotNull(bnsTfsaList);
    assertEquals(2, bnsTfsaList.getBlocks());
    assertEquals(200, bnsTfsaList.getHead().getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(2, bnsTfsaList.getHead().getAcb().getAcbPerUnit(), DELTA_PRECISION);
  }

  @Test
  public void testComputePnLWithNoDividends() {
    MarketDataProto.Portfolio portfolio =
        MarketDataProto.Portfolio.newBuilder()
            .addAllInstruments(generateTestInstruments3())
            .build();
    System.out.println(portfolio);
    completeMarketDataService.populate(portfolio);
    completeMarketDataService
        .computeAcb(); // at this point, assumption is that acb compute is accurate

    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240909)).thenReturn(5.01);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240910)).thenReturn(5.3);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240911)).thenReturn(5.5);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240912)).thenReturn(7.0);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240913)).thenReturn(9.0);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240916)).thenReturn(9.0);
    when(tickerDataWarehouseService.getDates())
        .thenReturn(
            Lists.newArrayList(
                DateFormatUtil.getLocalDate(20240905),
                DateFormatUtil.getLocalDate(20240906),
                DateFormatUtil.getLocalDate(20240909),
                DateFormatUtil.getLocalDate(20240910),
                DateFormatUtil.getLocalDate(20240911),
                DateFormatUtil.getLocalDate(20240912),
                DateFormatUtil.getLocalDate(20240913),
                DateFormatUtil.getLocalDate(20240916)));

    // completeMarketDataService.setTickerDataWarehouseService(tickerDataWarehouseService);
    completeMarketDataService.computePnL();
    Map<Integer, Map<MarketDataProto.AccountType, Double>> unrealizedPnLMap =
        completeMarketDataService.getUnrealizedDatePnLMap();
    System.out.println("unrealizedPnLMap => " + unrealizedPnLMap);
    assertFalse(unrealizedPnLMap.isEmpty());
    assertFalse(unrealizedPnLMap.containsKey(20240905));
    assertFalse(unrealizedPnLMap.containsKey(20240906));
    assertEquals(
        0.0, unrealizedPnLMap.get(20240909).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        5.6, unrealizedPnLMap.get(20240910).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        9.6, unrealizedPnLMap.get(20240911).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        29.7,
        unrealizedPnLMap.get(20240912).get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION); // should be 74.61 though
    assertEquals(
        59.7,
        unrealizedPnLMap.get(20240913).get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION);
    assertEquals(
        59.7,
        unrealizedPnLMap.get(20240916).get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION);

    Map<String, Map<MarketDataProto.AccountType, TreeMap<Integer, Double>>> unrealizedImntPnLMap =
        completeMarketDataService.getUnrealizedImntPnLMap();
    System.out.println("unrealizedImntPnLMap = " + unrealizedImntPnLMap);
    assertFalse(unrealizedImntPnLMap.isEmpty());
    assertTrue(unrealizedImntPnLMap.containsKey("CM.TO"));
    Map<Integer, Double> unrealizedImntPnLCibcMap =
        unrealizedImntPnLMap.get("CM.TO").get(MarketDataProto.AccountType.TFSA);
    assertEquals(0.0, unrealizedImntPnLCibcMap.get(20240909), DELTA_PRECISION);
    assertEquals(5.6, unrealizedImntPnLCibcMap.get(20240910), DELTA_PRECISION);
    assertEquals(9.6, unrealizedImntPnLCibcMap.get(20240911), DELTA_PRECISION);
    assertEquals(29.7, unrealizedImntPnLCibcMap.get(20240912), DELTA_PRECISION);
    assertEquals(59.7, unrealizedImntPnLCibcMap.get(20240913), DELTA_PRECISION);
    assertEquals(59.7, unrealizedImntPnLCibcMap.get(20240916), DELTA_PRECISION);

    Map<Integer, Map<MarketDataProto.AccountType, Double>> realizedPnLMap =
        completeMarketDataService.getRealizedDatePnLMap();
    System.out.println("realizedPnLMap => " + realizedPnLMap);
    assertFalse(realizedPnLMap.isEmpty());
    assertFalse(realizedPnLMap.containsKey(20240905));
    assertFalse(realizedPnLMap.containsKey(20240906));
    assertFalse(realizedPnLMap.containsKey(20240909));
    assertFalse(realizedPnLMap.containsKey(20240910));
    assertNull(realizedPnLMap.get(20240911));
    assertEquals(
        44.9, realizedPnLMap.get(20240912).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertFalse(realizedPnLMap.containsKey(20240913));
    assertFalse(realizedPnLMap.containsKey(20240916));

    Map<String, Map<MarketDataProto.AccountType, Map<Integer, Double>>> realizedImntPnLMap =
        completeMarketDataService.getRealizedImntPnLMap();
    System.out.println("realizedImntPnLMap = " + realizedImntPnLMap);
    assertFalse(realizedImntPnLMap.isEmpty());
    assertTrue(realizedImntPnLMap.containsKey("CM.TO"));
    Map<Integer, Double> realizedImntPnLCibcMap =
        realizedImntPnLMap.get("CM.TO").get(MarketDataProto.AccountType.TFSA);
    assertEquals(44.9, realizedImntPnLCibcMap.get(20240912), DELTA_PRECISION);

    Map<Integer, Map<MarketDataProto.AccountType, Double>> combinedPnLMap =
        completeMarketDataService.getCombinedDatePnLMap();
    System.out.println("combinedPnLMap => " + combinedPnLMap);
    assertFalse(combinedPnLMap.isEmpty());
    assertFalse(combinedPnLMap.containsKey(20240905));
    assertFalse(combinedPnLMap.containsKey(20240906));
    assertEquals(
        0.0, combinedPnLMap.get(20240909).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        5.6, combinedPnLMap.get(20240910).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        9.6, combinedPnLMap.get(20240911).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        74.6, combinedPnLMap.get(20240912).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        59.7, combinedPnLMap.get(20240913).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        59.7, combinedPnLMap.get(20240916).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
  }

  @Test
  public void testComputePnLWithNoDividendsAndLastTransactionAsFullSellAndFurtherDates() {
    MarketDataProto.Portfolio portfolio =
        MarketDataProto.Portfolio.newBuilder()
            .addAllInstruments(generateTestInstruments4WithLastBlockAsFullSellOff())
            .build();
    System.out.println(portfolio);
    completeMarketDataService.populate(portfolio);
    completeMarketDataService
        .computeAcb(); // at this point, assumption is that acb compute is accurate

    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240909)).thenReturn(5.01);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240910)).thenReturn(5.3);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240911)).thenReturn(5.5);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240912)).thenReturn(7.0);
    when(tickerDataWarehouseService.getDates())
        .thenReturn(
            Lists.newArrayList(
                DateFormatUtil.getLocalDate(20240905),
                DateFormatUtil.getLocalDate(20240906),
                DateFormatUtil.getLocalDate(20240909),
                DateFormatUtil.getLocalDate(20240910),
                DateFormatUtil.getLocalDate(20240911),
                DateFormatUtil.getLocalDate(20240912),
                DateFormatUtil.getLocalDate(20240913),
                DateFormatUtil.getLocalDate(20240916)));

    // completeMarketDataService.setTickerDataWarehouseService(tickerDataWarehouseService);
    completeMarketDataService.computePnL();
    Map<Integer, Map<MarketDataProto.AccountType, Double>> unrealizedPnLMap =
        completeMarketDataService.getUnrealizedDatePnLMap();
    System.out.println("unrealizedPnLMap => " + unrealizedPnLMap);
    assertFalse(unrealizedPnLMap.isEmpty());
    assertFalse(unrealizedPnLMap.containsKey(20240905));
    assertFalse(unrealizedPnLMap.containsKey(20240906));
    assertEquals(
        0.0, unrealizedPnLMap.get(20240909).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        5.6, unrealizedPnLMap.get(20240910).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        9.6, unrealizedPnLMap.get(20240911).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        0, unrealizedPnLMap.get(20240912).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    // one of the changed part
    assertFalse(unrealizedPnLMap.containsKey(20240913));
    assertFalse(unrealizedPnLMap.containsKey(20240916));

    Map<String, Map<MarketDataProto.AccountType, TreeMap<Integer, Double>>> unrealizedImntPnLMap =
        completeMarketDataService.getUnrealizedImntPnLMap();
    System.out.println("unrealizedImntPnLMap = " + unrealizedImntPnLMap);
    assertFalse(unrealizedImntPnLMap.isEmpty());
    assertTrue(unrealizedImntPnLMap.containsKey("CM.TO"));
    Map<Integer, Double> unrealizedImntPnLCibcMap =
        unrealizedImntPnLMap.get("CM.TO").get(MarketDataProto.AccountType.TFSA);
    assertEquals(0.0, unrealizedImntPnLCibcMap.get(20240909), DELTA_PRECISION);
    assertEquals(5.6, unrealizedImntPnLCibcMap.get(20240910), DELTA_PRECISION);
    assertEquals(9.6, unrealizedImntPnLCibcMap.get(20240911), DELTA_PRECISION);
    assertEquals(0, unrealizedImntPnLCibcMap.get(20240912), DELTA_PRECISION);
    assertNull(unrealizedImntPnLCibcMap.get(20240913));
    assertNull(unrealizedImntPnLCibcMap.get(20240916));

    Map<Integer, Map<MarketDataProto.AccountType, Double>> realizedPnLMap =
        completeMarketDataService.getRealizedDatePnLMap();
    System.out.println("realizedPnLMap => " + realizedPnLMap);
    assertFalse(realizedPnLMap.isEmpty());
    assertFalse(realizedPnLMap.containsKey(20240905));
    assertFalse(realizedPnLMap.containsKey(20240906));
    assertFalse(realizedPnLMap.containsKey(20240909));
    assertFalse(realizedPnLMap.containsKey(20240910));
    assertNull(realizedPnLMap.get(20240911));
    assertEquals(
        39.6, realizedPnLMap.get(20240912).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertFalse(realizedPnLMap.containsKey(20240913));
    assertFalse(realizedPnLMap.containsKey(20240916));

    Map<String, Map<MarketDataProto.AccountType, Map<Integer, Double>>> realizedImntPnLMap =
        completeMarketDataService.getRealizedImntPnLMap();
    System.out.println("realizedImntPnLMap = " + realizedImntPnLMap);
    assertFalse(realizedImntPnLMap.isEmpty());
    assertTrue(realizedImntPnLMap.containsKey("CM.TO"));
    Map<Integer, Double> realizedImntPnLCibcMap =
        realizedImntPnLMap.get("CM.TO").get(MarketDataProto.AccountType.TFSA);
    assertEquals(39.6, realizedImntPnLCibcMap.get(20240912), DELTA_PRECISION);

    Map<Integer, Map<MarketDataProto.AccountType, Double>> combinedPnLMap =
        completeMarketDataService.getCombinedDatePnLMap();
    System.out.println("combinedPnLMap => " + combinedPnLMap);
    assertFalse(combinedPnLMap.isEmpty());
    assertFalse(combinedPnLMap.containsKey(20240905));
    assertFalse(combinedPnLMap.containsKey(20240906));
    assertEquals(
        0.0, combinedPnLMap.get(20240909).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        5.6, combinedPnLMap.get(20240910).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        9.6, combinedPnLMap.get(20240911).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        39.6, combinedPnLMap.get(20240912).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertFalse(combinedPnLMap.containsKey(20240913));
    assertFalse(combinedPnLMap.containsKey(20240916));
  }

  @Test
  public void
      testComputePnLWithNoDividendsAndIntermediateSellAndLastTransactionAsFullSellAndFurtherDates() {
    MarketDataProto.Portfolio portfolio =
        MarketDataProto.Portfolio.newBuilder()
            .addAllInstruments(
                generateTestInstruments5WithIntermediateSellAndLastBlockAsFullSellOff())
            .build();
    System.out.println(portfolio);
    completeMarketDataService.populate(portfolio);
    completeMarketDataService
        .computeAcb(); // at this point, assumption is that acb compute is accurate

    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240909)).thenReturn(5.01);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240910)).thenReturn(5.3);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240911)).thenReturn(5.5);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240912)).thenReturn(14.0);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240913)).thenReturn(6.5);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240916)).thenReturn(9.0);
    // when(tickerDataWarehouseService.getMarketData("CM.TO", 20240917)).thenReturn(9.5);
    when(tickerDataWarehouseService.getDates())
        .thenReturn(
            Lists.newArrayList(
                DateFormatUtil.getLocalDate(20240905),
                DateFormatUtil.getLocalDate(20240906),
                DateFormatUtil.getLocalDate(20240909),
                DateFormatUtil.getLocalDate(20240910),
                DateFormatUtil.getLocalDate(20240911),
                DateFormatUtil.getLocalDate(20240912),
                DateFormatUtil.getLocalDate(20240913),
                DateFormatUtil.getLocalDate(20240916),
                DateFormatUtil.getLocalDate(20240917)));

    // completeMarketDataService.setTickerDataWarehouseService(tickerDataWarehouseService);
    completeMarketDataService.computePnL();
    Map<Integer, Map<MarketDataProto.AccountType, Double>> unrealizedPnLMap =
        completeMarketDataService.getUnrealizedDatePnLMap();
    System.out.println("unrealizedPnLMap => " + unrealizedPnLMap);
    assertFalse(unrealizedPnLMap.isEmpty());
    assertFalse(unrealizedPnLMap.containsKey(20240905));
    assertFalse(unrealizedPnLMap.containsKey(20240906));
    assertEquals(
        0.0, unrealizedPnLMap.get(20240909).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        5.6, unrealizedPnLMap.get(20240910).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        9.6, unrealizedPnLMap.get(20240911).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        134.7, // should be 179.7 tbh, but fine
        unrealizedPnLMap.get(20240912).get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION);
    assertEquals(
        22.2,
        unrealizedPnLMap.get(20240913).get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION);
    assertEquals(
        0, unrealizedPnLMap.get(20240916).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertFalse(unrealizedPnLMap.containsKey(20240917));

    Map<String, Map<MarketDataProto.AccountType, TreeMap<Integer, Double>>> unrealizedImntPnLMap =
        completeMarketDataService.getUnrealizedImntPnLMap();
    System.out.println("unrealizedImntPnLMap = " + unrealizedImntPnLMap);
    assertFalse(unrealizedImntPnLMap.isEmpty());
    assertTrue(unrealizedImntPnLMap.containsKey("CM.TO"));
    Map<Integer, Double> unrealizedImntPnLCibcMap =
        unrealizedImntPnLMap.get("CM.TO").get(MarketDataProto.AccountType.TFSA);
    assertEquals(0.0, unrealizedImntPnLCibcMap.get(20240909), DELTA_PRECISION);
    assertEquals(5.6, unrealizedImntPnLCibcMap.get(20240910), DELTA_PRECISION);
    assertEquals(9.6, unrealizedImntPnLCibcMap.get(20240911), DELTA_PRECISION);
    assertEquals(134.7, unrealizedImntPnLCibcMap.get(20240912), DELTA_PRECISION);
    assertEquals(22.2, unrealizedImntPnLCibcMap.get(20240913), DELTA_PRECISION);
    assertEquals(0.0, unrealizedImntPnLCibcMap.get(20240916), DELTA_PRECISION);
    assertNull(unrealizedImntPnLCibcMap.get(20240917));

    Map<Integer, Map<MarketDataProto.AccountType, Double>> realizedPnLMap =
        completeMarketDataService.getRealizedDatePnLMap();
    System.out.println("realizedPnLMap => " + realizedPnLMap);
    assertFalse(realizedPnLMap.isEmpty());
    assertFalse(realizedPnLMap.containsKey(20240905));
    assertFalse(realizedPnLMap.containsKey(20240906));
    assertFalse(realizedPnLMap.containsKey(20240909));
    assertFalse(realizedPnLMap.containsKey(20240910));
    assertNull(realizedPnLMap.get(20240911));
    assertEquals(
        44.9, realizedPnLMap.get(20240912).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertFalse(realizedPnLMap.containsKey(20240913));
    assertEquals(
        84.7, realizedPnLMap.get(20240916).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertFalse(realizedPnLMap.containsKey(20240917));

    Map<String, Map<MarketDataProto.AccountType, Map<Integer, Double>>> realizedImntPnLMap =
        completeMarketDataService.getRealizedImntPnLMap();
    System.out.println("realizedImntPnLMap = " + realizedImntPnLMap);
    assertFalse(realizedImntPnLMap.isEmpty());
    assertTrue(realizedImntPnLMap.containsKey("CM.TO"));
    Map<Integer, Double> realizedImntPnLCibcMap =
        realizedImntPnLMap.get("CM.TO").get(MarketDataProto.AccountType.TFSA);
    assertEquals(2, realizedImntPnLCibcMap.size());
    assertEquals(44.9, realizedImntPnLCibcMap.get(20240912), DELTA_PRECISION);
    assertEquals(84.7, realizedImntPnLCibcMap.get(20240916), DELTA_PRECISION);

    Map<Integer, Map<MarketDataProto.AccountType, Double>> combinedPnLMap =
        completeMarketDataService.getCombinedDatePnLMap();
    System.out.println("combinedPnLMap => " + combinedPnLMap);
    assertFalse(combinedPnLMap.isEmpty());
    assertFalse(combinedPnLMap.containsKey(20240905));
    assertFalse(combinedPnLMap.containsKey(20240906));
    assertEquals(
        0.0, combinedPnLMap.get(20240909).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        5.6, combinedPnLMap.get(20240910).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        9.6, combinedPnLMap.get(20240911).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        179.6, combinedPnLMap.get(20240912).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        22.2, combinedPnLMap.get(20240913).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        84.7, combinedPnLMap.get(20240916).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertFalse(combinedPnLMap.containsKey(20240917));
  }

  @Test
  public void testComputePnLWithDividends() {
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240909)).thenReturn(5.01);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240910)).thenReturn(5.3);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240911)).thenReturn(5.5);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240912)).thenReturn(7.0);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240913)).thenReturn(9.0);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240914)).thenReturn(null);
    when(tickerDataWarehouseService.getMarketData("CM.TO", 20240916)).thenReturn(9.0);
    when(tickerDataWarehouseService.getDates())
        .thenReturn(
            Lists.newArrayList(
                DateFormatUtil.getLocalDate(20240905),
                DateFormatUtil.getLocalDate(20240906),
                DateFormatUtil.getLocalDate(20240909),
                DateFormatUtil.getLocalDate(20240910),
                DateFormatUtil.getLocalDate(20240911),
                DateFormatUtil.getLocalDate(20240912),
                DateFormatUtil.getLocalDate(20240913),
                DateFormatUtil.getLocalDate(20240916)));

    // completeMarketDataService.setTickerDataWarehouseService(tickerDataWarehouseService);
    MarketDataProto.Portfolio portfolio =
        MarketDataProto.Portfolio.newBuilder()
            .addAllInstruments(generateTestInstruments3())
            .build();
    System.out.println(portfolio);
    completeMarketDataService.populate(portfolio);
    completeMarketDataService
        .computeAcb(); // at this point, assumption is that acb compute is accurate
    completeMarketDataService.populateDividends(
        MarketDataProto.Portfolio.newBuilder()
            .addAllInstruments(generateTestDividendInstruments())
            .build());
    completeMarketDataService.computePnL();

    Map<String, Map<MarketDataProto.AccountType, TreeMap<Integer, List<DividendRecord>>>>
        dividendsMap = completeMarketDataService.getImntDividendsMap();
    assertEquals(1, dividendsMap.size());
    assertEquals(
        10.0,
        dividendsMap
            .get("CM.TO")
            .get(MarketDataProto.AccountType.TFSA)
            .get(20240912)
            .get(0)
            .dividend(),
        DELTA_PRECISION);
    assertEquals(
        "DIVIDEND_20240912-TFSA-0-CM.TO",
        dividendsMap
            .get("CM.TO")
            .get(MarketDataProto.AccountType.TFSA)
            .get(20240912)
            .get(0)
            .orderId());
    assertEquals(
        20.0,
        dividendsMap
            .get("CM.TO")
            .get(MarketDataProto.AccountType.NR)
            .get(20240912)
            .get(0)
            .dividend(),
        DELTA_PRECISION);
    assertEquals(
        5.0,
        dividendsMap
            .get("CM.TO")
            .get(MarketDataProto.AccountType.TFSA)
            .get(20240914)
            .get(0)
            .dividend(),
        DELTA_PRECISION);
    assertEquals(2, dividendsMap.get("CM.TO").get(MarketDataProto.AccountType.TFSA).size());
    assertEquals(1, dividendsMap.get("CM.TO").get(MarketDataProto.AccountType.NR).size());

    TreeMap<Integer, Map<MarketDataProto.AccountType, Double>> dateDividendsCumulativeMap =
        completeMarketDataService.getDateDividendsCumulativeMap();
    System.out.println("dateDividendsCumulativeMap => " + dateDividendsCumulativeMap);
    assertEquals(3, dateDividendsCumulativeMap.size());
    assertEquals(
        0.0,
        dateDividendsCumulativeMap.get(0).get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION);
    assertEquals(
        0.0,
        dateDividendsCumulativeMap.get(0).get(MarketDataProto.AccountType.NR),
        DELTA_PRECISION);
    assertEquals(
        0.0,
        dateDividendsCumulativeMap.get(0).get(MarketDataProto.AccountType.RRSP),
        DELTA_PRECISION);
    assertEquals(
        0.0,
        dateDividendsCumulativeMap.get(0).get(MarketDataProto.AccountType.FHSA),
        DELTA_PRECISION);
    assertEquals(
        10.0,
        dateDividendsCumulativeMap.get(20240912).get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION);
    assertEquals(
        20.0,
        dateDividendsCumulativeMap.get(20240912).get(MarketDataProto.AccountType.NR),
        DELTA_PRECISION);
    assertEquals(
        0.0,
        dateDividendsCumulativeMap.get(20240912).get(MarketDataProto.AccountType.RRSP),
        DELTA_PRECISION);
    assertEquals(
        15.0,
        dateDividendsCumulativeMap.get(20240914).get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION);
    assertEquals(
        20.0,
        dateDividendsCumulativeMap.get(20240914).get(MarketDataProto.AccountType.NR),
        DELTA_PRECISION);
    assertEquals(
        0.0,
        dateDividendsCumulativeMap.get(20240914).get(MarketDataProto.AccountType.RRSP),
        DELTA_PRECISION);

    Map<Integer, Map<MarketDataProto.AccountType, Double>> dividendsDateDivMap =
        completeMarketDataService.getDateDividendsMap();
    System.out.println("dividendsDateDivMap => " + dividendsDateDivMap);
    assertFalse(dividendsDateDivMap.isEmpty());
    assertFalse(dividendsDateDivMap.containsKey(20240905));
    assertFalse(dividendsDateDivMap.containsKey(20240906));
    assertFalse(dividendsDateDivMap.containsKey(20240909));
    assertFalse(dividendsDateDivMap.containsKey(20240910));
    assertFalse(dividendsDateDivMap.containsKey(20240911));
    assertEquals(
        10.0,
        dividendsDateDivMap.get(20240912).get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION);
    assertEquals(
        20.0,
        dividendsDateDivMap.get(20240912).get(MarketDataProto.AccountType.NR),
        DELTA_PRECISION);
    assertFalse(dividendsDateDivMap.containsKey(20240913));
    assertEquals(
        5.0,
        dividendsDateDivMap.get(20240914).get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION);
    assertNull(dividendsDateDivMap.get(20240914).get(MarketDataProto.AccountType.NR));
    assertFalse(dividendsDateDivMap.containsKey(20240916));

    Map<String, Map<MarketDataProto.AccountType, TreeMap<Integer, Double>>>
        realizedImntWithDividendPnLMap =
            completeMarketDataService.getRealizedImntWithDividendPnLMap(); // cumulative
    System.out.println("realizedImntWithDividendPnLMap => " + realizedImntWithDividendPnLMap);
    assertFalse(realizedImntWithDividendPnLMap.isEmpty());
    assertEquals(1, realizedImntWithDividendPnLMap.size());
    assertTrue(realizedImntWithDividendPnLMap.containsKey("CM.TO"));
    Map<MarketDataProto.AccountType, TreeMap<Integer, Double>> typeMapMap =
        realizedImntWithDividendPnLMap.get("CM.TO");
    assertEquals(2, typeMapMap.size());
    TreeMap<Integer, Double> datePriceTfsaMap = typeMapMap.get(MarketDataProto.AccountType.TFSA);
    TreeMap<Integer, Double> datePriceNrMap = typeMapMap.get(MarketDataProto.AccountType.NR);
    assertEquals(0, datePriceTfsaMap.floorEntry(20240905).getValue(), DELTA_PRECISION);
    assertEquals(0, datePriceNrMap.floorEntry(20240905).getValue(), DELTA_PRECISION);
    assertEquals(0, datePriceTfsaMap.floorEntry(20240906).getValue(), DELTA_PRECISION);
    assertEquals(0, datePriceNrMap.floorEntry(20240906).getValue(), DELTA_PRECISION);
    assertEquals(0, datePriceTfsaMap.floorEntry(20240909).getValue(), DELTA_PRECISION);
    assertEquals(0, datePriceNrMap.floorEntry(20240909).getValue(), DELTA_PRECISION);
    assertEquals(0, datePriceTfsaMap.floorEntry(20240910).getValue(), DELTA_PRECISION);
    assertEquals(0, datePriceNrMap.floorEntry(20240910).getValue(), DELTA_PRECISION);
    assertEquals(0, datePriceTfsaMap.floorEntry(20240911).getValue(), DELTA_PRECISION);
    assertEquals(0, datePriceNrMap.floorEntry(20240911).getValue(), DELTA_PRECISION);
    assertEquals(10 + 44.90, datePriceTfsaMap.floorEntry(20240912).getValue(), DELTA_PRECISION);
    assertEquals(20, datePriceNrMap.floorEntry(20240912).getValue(), DELTA_PRECISION);
    assertEquals(54.90, datePriceTfsaMap.floorEntry(20240913).getValue(), DELTA_PRECISION);
    assertEquals(20, datePriceNrMap.floorEntry(20240913).getValue(), DELTA_PRECISION);
    assertEquals(59.9, datePriceTfsaMap.floorEntry(20240914).getValue(), DELTA_PRECISION);
    assertEquals(20.0, datePriceNrMap.floorEntry(20240914).getValue(), DELTA_PRECISION);
    assertEquals(59.9, datePriceTfsaMap.floorEntry(20240915).getValue(), DELTA_PRECISION);
    assertEquals(20, datePriceNrMap.floorEntry(20240915).getValue(), DELTA_PRECISION);
    assertEquals(59.9, datePriceTfsaMap.floorEntry(20240916).getValue(), DELTA_PRECISION);
    assertEquals(20.0, datePriceNrMap.floorEntry(20240916).getValue(), DELTA_PRECISION);

    TreeMap<Integer, Map<MarketDataProto.AccountType, Double>> realizedWithDividendDatePnLMap =
        completeMarketDataService.getRealizedWithDividendDatePnLMap();
    System.out.println("realizedWithDividendDatePnLMap => " + realizedWithDividendDatePnLMap);
    assertEquals(10, realizedWithDividendDatePnLMap.size());
    Map<MarketDataProto.AccountType, Double> typeDividendMap;
    typeDividendMap = realizedWithDividendDatePnLMap.get(0);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = realizedWithDividendDatePnLMap.get(20240905);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = realizedWithDividendDatePnLMap.get(20240906);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = realizedWithDividendDatePnLMap.get(20240909);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = realizedWithDividendDatePnLMap.get(20240910);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = realizedWithDividendDatePnLMap.get(20240911);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = realizedWithDividendDatePnLMap.get(20240912);
    assertEquals(54.9, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(20, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = realizedWithDividendDatePnLMap.get(20240913);
    assertEquals(54.9, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(20.0, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = realizedWithDividendDatePnLMap.get(20240914);
    assertEquals(59.9, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(20, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    assertFalse(realizedWithDividendDatePnLMap.containsKey(20240915));
    typeDividendMap = realizedWithDividendDatePnLMap.get(20240916);
    assertEquals(59.9, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(20, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);

    // todo - work
    TreeMap<Integer, Map<MarketDataProto.AccountType, Double>> combinedDatePnLCumulativeMap =
        completeMarketDataService.getCombinedDatePnLCumulativeMap();
    System.out.println("combinedDatePnLCumulativeMap => " + combinedDatePnLCumulativeMap);
    assertFalse(combinedDatePnLCumulativeMap.isEmpty());
    typeDividendMap = combinedDatePnLCumulativeMap.get(0);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = combinedDatePnLCumulativeMap.floorEntry(20240905).getValue();
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = combinedDatePnLCumulativeMap.floorEntry(20240906).getValue();
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = combinedDatePnLCumulativeMap.floorEntry(20240909).getValue();
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = combinedDatePnLCumulativeMap.floorEntry(20240910).getValue();
    assertEquals(5.6, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = combinedDatePnLCumulativeMap.floorEntry(20240911).getValue();
    assertEquals(9.6, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(0.0, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = combinedDatePnLCumulativeMap.floorEntry(20240912).getValue();
    assertEquals(
        44.9 + 10 + 29.7,
        typeDividendMap.get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION); // 84.6
    assertEquals(20, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = combinedDatePnLCumulativeMap.floorEntry(20240913).getValue();
    assertEquals(
        114.6,
        typeDividendMap.get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION); // 44.9+10+59.7
    assertEquals(20.0, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    typeDividendMap = combinedDatePnLCumulativeMap.floorEntry(20240914).getValue();
    // this is special situation. 20240914 is not present in combinedDatePnLMap as it got alive
    // due to div payout on a non-market date. Thus, the 14th will not exist, but its calc will show
    // up on next date
    assertEquals(
        114.6,
        typeDividendMap.get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION); // 104.6+24.9
    assertEquals(20, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    assertFalse(combinedDatePnLCumulativeMap.containsKey(20240915));
    typeDividendMap = combinedDatePnLCumulativeMap.floorEntry(20240916).getValue();
    // the 14th tfsa div of $5 shows up here
    assertEquals(119.6, typeDividendMap.get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(20, typeDividendMap.get(MarketDataProto.AccountType.NR), DELTA_PRECISION);

    // SECTION START - SANITY checks on the non dividend impacted data structures
    // unrealized calc should not be impacted due to divs, thus this is just for sanity
    Map<Integer, Map<MarketDataProto.AccountType, Double>> unrealizedPnLMap =
        completeMarketDataService.getUnrealizedDatePnLMap();
    System.out.println("unrealizedPnLMap => " + unrealizedPnLMap);
    assertFalse(unrealizedPnLMap.isEmpty());
    assertFalse(unrealizedPnLMap.containsKey(20240905));
    assertFalse(unrealizedPnLMap.containsKey(20240906));
    assertEquals(
        0.0, unrealizedPnLMap.get(20240909).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        5.6, unrealizedPnLMap.get(20240910).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        9.6, unrealizedPnLMap.get(20240911).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        29.7,
        unrealizedPnLMap.get(20240912).get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION); // should be 74.61 though
    assertEquals(
        59.7,
        unrealizedPnLMap.get(20240913).get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION);
    assertEquals(
        59.7,
        unrealizedPnLMap.get(20240916).get(MarketDataProto.AccountType.TFSA),
        DELTA_PRECISION);

    // unrealized calc should not be impacted due to divs, thus this is just for sanity
    Map<String, Map<MarketDataProto.AccountType, TreeMap<Integer, Double>>> unrealizedImntPnLMap =
        completeMarketDataService.getUnrealizedImntPnLMap();
    System.out.println("unrealizedImntPnLMap = " + unrealizedImntPnLMap);
    assertFalse(unrealizedImntPnLMap.isEmpty());
    assertTrue(unrealizedImntPnLMap.containsKey("CM.TO"));
    Map<Integer, Double> unrealizedImntPnLCibcMap =
        unrealizedImntPnLMap.get("CM.TO").get(MarketDataProto.AccountType.TFSA);
    assertEquals(0.0, unrealizedImntPnLCibcMap.get(20240909), DELTA_PRECISION);
    assertEquals(5.6, unrealizedImntPnLCibcMap.get(20240910), DELTA_PRECISION);
    assertEquals(9.6, unrealizedImntPnLCibcMap.get(20240911), DELTA_PRECISION);
    assertEquals(29.7, unrealizedImntPnLCibcMap.get(20240912), DELTA_PRECISION);
    assertEquals(59.7, unrealizedImntPnLCibcMap.get(20240913), DELTA_PRECISION);
    assertEquals(59.7, unrealizedImntPnLCibcMap.get(20240916), DELTA_PRECISION);

    // pure realized calc should not be impacted due to divs, thus this is just for sanity
    Map<Integer, Map<MarketDataProto.AccountType, Double>> realizedPnLMap =
        completeMarketDataService.getRealizedDatePnLMap();
    System.out.println("realizedPnLMap => " + realizedPnLMap);
    assertFalse(realizedPnLMap.isEmpty());
    assertFalse(realizedPnLMap.containsKey(20240905));
    assertFalse(realizedPnLMap.containsKey(20240906));
    assertFalse(realizedPnLMap.containsKey(20240909));
    assertFalse(realizedPnLMap.containsKey(20240910));
    assertNull(realizedPnLMap.get(20240911));
    assertEquals(
        44.9, realizedPnLMap.get(20240912).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        0, realizedPnLMap.get(20240912).get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    assertFalse(realizedPnLMap.containsKey(20240913));
    assertFalse(realizedPnLMap.containsKey(20240914));
    assertFalse(realizedPnLMap.containsKey(20240915));
    assertFalse(realizedPnLMap.containsKey(20240916));

    // pure realized calc should not be impacted due to divs, thus this is just for sanity
    Map<String, Map<MarketDataProto.AccountType, Map<Integer, Double>>> realizedImntPnLMap =
        completeMarketDataService.getRealizedImntPnLMap();
    System.out.println("realizedImntPnLMap = " + realizedImntPnLMap);
    assertFalse(realizedImntPnLMap.isEmpty());
    assertTrue(realizedImntPnLMap.containsKey("CM.TO"));
    Map<Integer, Double> realizedImntPnLCibcMap =
        realizedImntPnLMap.get("CM.TO").get(MarketDataProto.AccountType.TFSA);
    assertEquals(44.9, realizedImntPnLCibcMap.get(20240912), DELTA_PRECISION);

    // pure combined calc should not be impacted due to divs, thus this is just for sanity
    Map<Integer, Map<MarketDataProto.AccountType, Double>> combinedPnLMap =
        completeMarketDataService.getCombinedDatePnLMap();
    System.out.println("combinedPnLMap => " + combinedPnLMap);
    assertFalse(combinedPnLMap.isEmpty());
    assertFalse(combinedPnLMap.containsKey(20240905));
    assertFalse(combinedPnLMap.containsKey(20240906));
    assertEquals(
        0.0, combinedPnLMap.get(20240909).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        5.6, combinedPnLMap.get(20240910).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        9.6, combinedPnLMap.get(20240911).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        74.6, combinedPnLMap.get(20240912).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertEquals(
        0.0, combinedPnLMap.get(20240912).get(MarketDataProto.AccountType.NR), DELTA_PRECISION);
    assertEquals(
        59.7, combinedPnLMap.get(20240913).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    assertFalse(combinedPnLMap.containsKey(20240914));
    assertFalse(combinedPnLMap.containsKey(20240915));
    assertEquals(
        59.7, combinedPnLMap.get(20240916).get(MarketDataProto.AccountType.TFSA), DELTA_PRECISION);
    // SECTION END - SANITY checks
  }

  @Test
  public void testComputeSectorLevelImntAggregationData() {
    MarketDataProto.Portfolio portfolio =
        MarketDataProto.Portfolio.newBuilder()
            .addAllInstruments(generateTestInstrumentsWithSectorLevelInfo())
            .build();
    System.out.println(portfolio);

    completeMarketDataService.populate(portfolio);
    completeMarketDataService.computeAcb();

    completeMarketDataService.computeSectorLevelImntAggregationData();

    Map<String, Double> sectorLevelTfsaAggrMap =
        completeMarketDataService.getSectorLevelAggrDataMap(MarketDataProto.AccountType.TFSA);
    assertEquals(2, sectorLevelTfsaAggrMap.size());
    assertTrue(sectorLevelTfsaAggrMap.containsKey("energy"));
    assertEquals(500.0, sectorLevelTfsaAggrMap.get("energy"), DELTA_PRECISION);
    assertTrue(sectorLevelTfsaAggrMap.containsKey("fin"));
    assertEquals(190.0, sectorLevelTfsaAggrMap.get("fin"), DELTA_PRECISION);

    Map<String, Double> sectorLevelNrAggrMap =
        completeMarketDataService.getSectorLevelAggrDataMap(MarketDataProto.AccountType.NR);
    assertEquals(1, sectorLevelNrAggrMap.size());
    assertTrue(sectorLevelNrAggrMap.containsKey("fin"));
    assertEquals(50.0, sectorLevelNrAggrMap.get("fin"), DELTA_PRECISION);

    Map<String, Double> sectorLevelIndAggrMap =
        completeMarketDataService.getSectorLevelAggrDataMap(MarketDataProto.AccountType.IND);
    assertTrue(sectorLevelIndAggrMap.isEmpty());

    Map<String, String> sectorLevelTfsaImntAggrMap =
        completeMarketDataService.getSectorLevelImntAggrDataMap(MarketDataProto.AccountType.TFSA);
    assertEquals(2, sectorLevelTfsaImntAggrMap.size());
    assertTrue(sectorLevelTfsaImntAggrMap.containsKey("fin"));
    assertEquals("BNS.TO=100.00|CM.TO=90.00", sectorLevelTfsaImntAggrMap.get("fin"));
    assertTrue(sectorLevelTfsaImntAggrMap.containsKey("energy"));
    assertEquals("SU.TO=500.00", sectorLevelTfsaImntAggrMap.get("energy"));
    Map<String, String> sectorLevelNrImntAggrMap =
        completeMarketDataService.getSectorLevelImntAggrDataMap(MarketDataProto.AccountType.NR);
    assertEquals(1, sectorLevelNrImntAggrMap.size());
    assertTrue(sectorLevelNrImntAggrMap.containsKey("fin"));
    assertEquals("CM.TO=50.00", sectorLevelNrImntAggrMap.get("fin"));
    Map<String, String> sectorLevelIndImntAggrMap =
        completeMarketDataService.getSectorLevelImntAggrDataMap(MarketDataProto.AccountType.IND);
    assertTrue(sectorLevelIndImntAggrMap.isEmpty());
  }

  @Test
  public void testGetInstrumentSelectionForCorrelationMatrixCompute() {
    List<LocalDate> benchmarkLocalDates =
        Lists.newArrayList(
            LocalDate.of(2025, 12, 11),
            LocalDate.of(2025, 12, 12),
            LocalDate.of(2025, 12, 15),
            LocalDate.of(2025, 12, 16));

    when(tickerDataWarehouseService.containsMarketData("t-v2-1.to", LocalDate.of(2025, 12, 11)))
        .thenReturn(true);
    when(tickerDataWarehouseService.containsMarketData("t-v2-1.to", LocalDate.of(2025, 12, 12)))
        .thenReturn(false);

    when(tickerDataWarehouseService.containsMarketData("t-v2-2.to", LocalDate.of(2025, 12, 11)))
        .thenReturn(true);
    when(tickerDataWarehouseService.containsMarketData("t-v2-2.to", LocalDate.of(2025, 12, 12)))
        .thenReturn(true);
    when(tickerDataWarehouseService.containsMarketData("t-v2-2.to", LocalDate.of(2025, 12, 15)))
        .thenReturn(true);
    when(tickerDataWarehouseService.containsMarketData("t-v2-2.to", LocalDate.of(2025, 12, 16)))
        .thenReturn(true);

    Set<String> imnts = Sets.newHashSet("t-v2-1.to", "t-v2-2.to");
    List<String> instrumentSelectedForCorrelationMatrixCompute =
        completeMarketDataService.getInstrumentSelectionForCorrelationMatrixCompute(
            benchmarkLocalDates, tickerDataWarehouseService, imnts);
    assertEquals(1, instrumentSelectedForCorrelationMatrixCompute.size());
    assertTrue(instrumentSelectedForCorrelationMatrixCompute.contains("t-v2-2.to"));
  }

  @Test
  void testPopulateSellPnlData_FullFlow() {
    MarketDataProto.Portfolio portfolio =
        MarketDataProto.Portfolio.newBuilder().addAllInstruments(generateTestInstruments()).build();

    when(tickerDataWarehouseService.getDates())
        .thenReturn(
            Lists.newArrayList(
                DateFormatUtil.getLocalDate(20240909),
                DateFormatUtil.getLocalDate(20240912),
                DateFormatUtil.getLocalDate(20240913),
                DateFormatUtil.getLocalDate(20240914),
                DateFormatUtil.getLocalDate(20240920)));

    completeMarketDataService.populate(portfolio);
    completeMarketDataService.computeAcb();
    completeMarketDataService.computePnL();

    var sellMap = completeMarketDataService.getImntSellRecordMap();
    System.out.println(sellMap);
    assertEquals(2, sellMap.size());
    assertTrue(sellMap.containsKey("CM.TO"), "Should contain records for cm.to");
    assertFalse(
        sellMap.get("CM.TO").containsKey(MarketDataProto.AccountType.NR),
        "NR account only had a BUY, so it should not have a SellRecord");

    var accountMap = sellMap.get("CM.TO").get(MarketDataProto.AccountType.TFSA);
    assertNotNull(accountMap);
    List<SellRecord> records = accountMap.get(20240913);
    assertEquals(1, records.size());
    SellRecord record = records.getFirst();

    assertEquals(94.95, record.pnL(), DELTA_PRECISION);
    assertEquals(5.0, record.quantity(), DELTA_PRECISION);
    assertEquals(120.0, record.soldPrice(), DELTA_PRECISION); // total amt sold
    assertFalse(record.closingPosition());
    assertEquals(50.1, record.preAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.01, record.preAcb().getAcbPerUnit(), DELTA_PRECISION);
    // known, because profit was too much, crashing the ACB => 120 > 50.1
    assertEquals(25.05, record.currentAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.01, record.currentAcb().getAcbPerUnit(), DELTA_PRECISION);

    accountMap = sellMap.get("BNS.TO").get(MarketDataProto.AccountType.TFSA);
    assertNotNull(accountMap);
    records = accountMap.get(20240914);
    assertEquals(1, records.size());
    record = records.getFirst();

    assertEquals(100.0, record.pnL(), DELTA_PRECISION);
    assertEquals(0.0, record.quantity(), DELTA_PRECISION);
    assertEquals(0.0, record.soldPrice(), DELTA_PRECISION);
    assertFalse(record.closingPosition());
    assertEquals(200, record.preAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(2, record.preAcb().getAcbPerUnit(), DELTA_PRECISION);
    // cap gain got triggered, resetting acb to 0.0
    assertEquals(0.0, record.currentAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(0.0, record.currentAcb().getAcbPerUnit(), DELTA_PRECISION);
  }

  /* Result of tickerDataWarehouseService.getImntsForDate() is not of consequence here, progress is */
  @Test
  void getActiveMarketImnts_AlreadyReady() {
    when(progressTrackerService.getProgressTracker(anyString())).thenReturn(ProgressTracker.READY);

    completeMarketDataService.getActiveMarketInstruments();
    verify(progressTrackerService, times(1)).getProgressTracker(anyString());
    verify(tickerDataWarehouseService, times(1)).getImntsForDate(anyInt());
  }

  @Test
  void getActiveMarketImnts_EventuallyReady() {
    when(progressTrackerService.getProgressTracker(anyString()))
        .thenReturn(
            ProgressTracker.LOADING,
            ProgressTracker.LOADING_BANK,
            ProgressTracker.LOADING_MARKET,
            ProgressTracker.READY);

    completeMarketDataService.getActiveMarketInstruments();
    verify(progressTrackerService, times(4)).getProgressTracker(anyString());
    verify(tickerDataWarehouseService, times(1)).getImntsForDate(anyInt());
  }

  @Test
  void getActiveMarketImnts_NotReady() {
    when(progressTrackerService.getProgressTracker(anyString()))
        .thenReturn(ProgressTracker.LOADING);

    completeMarketDataService.getActiveMarketInstruments();
    verify(progressTrackerService, times(11)).getProgressTracker(anyString());
    verify(tickerDataWarehouseService, times(0)).getImntsForDate(anyInt());
  }

  private List<MarketDataProto.Instrument> generateTestInstruments() {
    return Lists.newArrayList(
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(10)
            .price(50.1)
            .date(20240909)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("bns.to")
            .name("bank of nova scotia")
            .qty(100)
            .price(200)
            .date(20240912)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("bns.to")
            .name("bank of nova scotia")
            .date(20240914)
            .eventType(MarketDataProto.EventType.ET_SPINOFF_FMV)
            .metadata(
                Map.of(
                    KEY_FMV_PER_CHILD,
                    "12",
                    KEY_REDUCES_PARENT_ACB,
                    "true",
                    KEY_CHILD_RATIO_QTY,
                    ".25",
                    KEY_CHILD_TICKER,
                    "B.TO"))
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(10)
            .price(150)
            .date(20240920)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(5)
            .price(120)
            .eventType(MarketDataProto.EventType.ET_SELL)
            .date(20240913) // forced fudging
            .metadata(Map.of("pricePerShare", String.valueOf(24.0)))
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(10)
            .price(150)
            .date(20240920)
            .accountType(MarketDataProto.AccountType.NR)
            .build()
            .getInstrument());
  }

  private List<MarketDataProto.Instrument> generateTestInstruments2() {
    return Lists.newArrayList(
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(10)
            .price(50.1)
            .date(20240909)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("bns.to")
            .name("bank of nova scotia")
            .qty(20)
            .price(100)
            .date(20240909)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(10)
            .price(90)
            .date(20240920)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(5)
            .price(70)
            .eventType(MarketDataProto.EventType.ET_SELL)
            .date(20240913) // forced fudging
            .metadata(Map.of("pricePerShare", String.valueOf(14.0)))
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(10)
            .price(90)
            .date(20240920)
            .accountType(MarketDataProto.AccountType.NR)
            .build()
            .getInstrument());
  }

  private List<MarketDataProto.Instrument> generateTestInstruments3() {
    return Lists.newArrayList(
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(10)
            .price(50.1)
            .date(20240909)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(10)
            .price(50.3)
            .date(20240910)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(10)
            .price(90)
            .date(20240913)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(5)
            .price(70)
            .eventType(MarketDataProto.EventType.ET_SELL)
            .date(20240912) // forced fudging
            .metadata(Map.of("pricePerShare", String.valueOf(14)))
            .build()
            .getInstrument());
  }

  private List<MarketDataProto.Instrument> generateTestInstruments4WithLastBlockAsFullSellOff() {
    return Lists.newArrayList(
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(10)
            .price(50.1)
            .date(20240909)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(10)
            .price(50.3)
            .date(20240910)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(20)
            .price(140)
            .eventType(MarketDataProto.EventType.ET_SELL)
            .date(20240912)
            .metadata(Map.of("pricePerShare", String.valueOf(7)))
            .build()
            .getInstrument());
  }

  private List<MarketDataProto.Instrument>
      generateTestInstruments5WithIntermediateSellAndLastBlockAsFullSellOff() {
    return Lists.newArrayList(
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(10)
            .price(50.1)
            .date(20240909)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(10)
            .price(50.3)
            .date(20240910)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(5)
            .price(70)
            .eventType(MarketDataProto.EventType.ET_SELL)
            .date(20240912)
            .metadata(Map.of("pricePerShare", String.valueOf(14.0)))
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(10)
            .price(65)
            .date(20240913)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .qty(25)
            .price(225)
            .eventType(MarketDataProto.EventType.ET_SELL)
            .date(20240916)
            .metadata(Map.of("pricePerShare", String.valueOf(9.0)))
            .build()
            .getInstrument());
  }

  private List<MarketDataProto.Instrument> generateTestDividendInstruments() {
    return Lists.newArrayList(
        TestInstrument.builder()
            .metadata(
                ImmutableMap.of(
                    "orderId", "DIVIDEND_20240912-TFSA-0-CM.TO", "isManufactured", "false"))
            .symbol("cm.to")
            .price(10)
            .date(20240912)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .metadata(
                ImmutableMap.of(
                    "orderId", "DIVIDEND_20240912-NR-0-CM.TO", "isManufactured", "false"))
            .symbol("cm.to")
            .price(20)
            .accountType(MarketDataProto.AccountType.NR)
            .date(20240912)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .metadata(
                ImmutableMap.of(
                    "orderId", "DIVIDEND_20240914-TFSA-0-CM.TO", "isManufactured", "false"))
            .symbol("cm.to")
            .price(5)
            .date(20240914)
            .build()
            .getInstrument() // out of mkt date
        );
  }

  private List<MarketDataProto.Instrument> generateTestInstrumentsWithSectorLevelInfo() {
    return Lists.newArrayList(
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .sector("fin")
            .qty(10)
            .price(50)
            .date(20250926)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .sector("fin")
            .qty(10)
            .accountType(MarketDataProto.AccountType.NR)
            .price(50)
            .date(20250927)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .sector("fin")
            .qty(5)
            .price(26)
            .eventType(MarketDataProto.EventType.ET_SELL)
            .date(20250929)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("cm.to")
            .name("cibc")
            .sector("fin")
            .qty(10)
            .price(65)
            .date(20250930)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("bns.to")
            .name("bns")
            .sector("fin")
            .qty(10)
            .price(50)
            .date(20250925)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("bns.to")
            .name("bns")
            .sector("fin")
            .qty(10)
            .price(50)
            .date(20250926)
            .build()
            .getInstrument(),
        TestInstrument.builder()
            .symbol("su.to")
            .name("suncor")
            .sector("energy")
            .qty(10)
            .price(500)
            .date(20250926)
            .build()
            .getInstrument());
  }
}
