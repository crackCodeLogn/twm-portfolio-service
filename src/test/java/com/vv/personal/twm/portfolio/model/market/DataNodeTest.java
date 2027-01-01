package com.vv.personal.twm.portfolio.model.market;

import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_BUY;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_DERIVED_BUY;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_MANUAL_DISPOSITION;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_ROC;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_SELL;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_SPINOFF_FMV;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_SPINOFF_PCT;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_SPLIT;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.UNRECOGNIZED;
import static com.vv.personal.twm.portfolio.TestConstants.DELTA_PRECISION;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_CHILD_ACB_PCT;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_CHILD_RATIO_QTY;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_CHILD_TICKER;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_FMV_PER_CHILD;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_PARENT_ACB_PCT;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_REDUCES_PARENT_ACB;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_ROC_PER_SHARE;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_ROC_TOTAL_AMOUNT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.*;

import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * @author Vivek
 * @since 2024-09-11
 */
class DataNodeTest {
  private Map<String, Map<MarketDataProto.AccountType, DataList>> marketData;

  @BeforeEach
  public void setup() {
    marketData = new ConcurrentHashMap<>();
  }

  @Test
  public void firstDataNodeCreation() {
    MarketDataProto.Instrument instrument =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid

    DataNode dataNode = new DataNode(instrument);
    dataNode.computeAcb(marketData);
    System.out.println(dataNode);

    assertNull(dataNode.getPrev());
    assertNull(dataNode.getNext());
    assertNotNull(dataNode.getInstrument());
    assertEquals(10, dataNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, dataNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.01, dataNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
  }

  @Test
  public void notNullPreviousDataNodeCreation() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(
            20, 100, MarketDataProto.EventType.ET_BUY); // this price is the price paid

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);

    //    System.out.println(firstNode);
    assertEquals(10, firstNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, firstNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.01, firstNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);

    assertEquals(30, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(150.1, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.0033333333, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
  }

  @Test
  public void preventMultiComputeAcbInBuy() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt = generateInstrument(20, 100, ET_BUY);

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    assertEquals(10, firstNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, firstNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertTrue(firstNode.getRealizedPnl().isEmpty());

    secondNode.computeAcb(marketData);
    assertEquals(30, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(150.1, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertTrue(secondNode.getRealizedPnl().isEmpty());

    assertThatThrownBy(() -> firstNode.computeAcb(marketData))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("acb already been computed once, cannot process twice");

    assertThatThrownBy(() -> secondNode.computeAcb(marketData))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("acb already been computed once, cannot process twice");
  }

  @Test
  public void illegalSells_1_ZeroQty() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(0, 100, ET_SELL); // this price is the price paid

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    assertEquals(10, firstNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, firstNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertTrue(firstNode.getRealizedPnl().isEmpty());

    assertThatThrownBy(() -> secondNode.computeAcb(marketData))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot sell negative or more shares than available");
  }

  @Test
  public void illegalSells_2_NegativeQty() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(-10, 100, ET_SELL); // this price is the price paid

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    assertEquals(10, firstNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, firstNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertTrue(firstNode.getRealizedPnl().isEmpty());

    assertThatThrownBy(() -> secondNode.computeAcb(marketData))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot sell negative or more shares than available");
  }

  @Test
  public void illegalSells_3_MoreQtyThanExisting() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(10.0001, 100, ET_SELL); // this price is the price paid

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    assertEquals(10, firstNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, firstNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertTrue(firstNode.getRealizedPnl().isEmpty());

    assertThatThrownBy(() -> secondNode.computeAcb(marketData))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot sell negative or more shares than available");
  }

  @Test
  public void legalSells_ClosingPosition() {
    MarketDataProto.Instrument firstBlock =
        generateInstrument(
            10.2, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondBlock =
        generateInstrument(
            2.2, 55.5, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument thirdBlock =
        generateInstrument(12.4, 200, ET_SELL); // this price is the price paid

    DataNode firstNode = new DataNode(firstBlock);
    DataNode secondNode = new DataNode(secondBlock);
    DataNode thirdNode = new DataNode(thirdBlock);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);
    secondNode.setNext(thirdNode);
    thirdNode.setPrev(secondNode);

    firstNode.computeAcb(marketData);
    assertEquals(10.2, firstNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, firstNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertTrue(firstNode.getRealizedPnl().isEmpty());
    assertTrue(firstNode.getRealizedPnlSoldQty().isEmpty());

    secondNode.computeAcb(marketData);
    assertEquals(12.4, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(105.6, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(8.516129, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertTrue(secondNode.getRealizedPnl().isEmpty());
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());

    thirdNode.computeAcb(marketData);
    assertEquals(0.0, thirdNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(0.0, thirdNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertThat(thirdNode.getRealizedPnl()).isPresent();
    assertEquals(94.4, thirdNode.getRealizedPnl().get(), DELTA_PRECISION);
    assertThat(thirdNode.getRealizedPnlSoldQty()).isPresent();
    assertEquals(12.4, thirdNode.getRealizedPnlSoldQty().get(), DELTA_PRECISION);
  }

  @Test
  public void preventMultiComputeAcbInSell() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(
            1, 6, MarketDataProto.EventType.ET_SELL); // this price is the price sold at

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    assertEquals(50.1, firstNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(10, firstNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(5.01, firstNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertTrue(firstNode.getRealizedPnl().isEmpty());

    secondNode.computeAcb(marketData);
    assertEquals(9, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(45.09, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.01, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertFalse(secondNode.getRealizedPnl().isEmpty());
    assertEquals(.99, secondNode.getRealizedPnl().get(), DELTA_PRECISION);

    assertThatThrownBy(() -> secondNode.computeAcb(marketData))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("acb already been computed once, cannot process twice");
  }

  // this will be resolved as i put in support for more event type processing
  @Test
  void unsupportedEventType_MANUAL_DISPOSITION() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(
                      20, 100, ET_MANUAL_DISPOSITION); // this price is the price paid

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);

              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Action not defined for event type: ET_MANUAL_DISPOSITION for imnt: TEST.TO");
  }

  @Test
  void legalDerivedBuy_1_FirstNode() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(10, 50.1, ET_DERIVED_BUY); // this price is the price paid

    DataNode firstNode = new DataNode(firstImnt);
    firstNode.computeAcb(marketData);

    assertEquals(10, firstNode.getRunningQuantity(), DELTA_PRECISION); // qty doesn't change
    assertEquals(50.1, firstNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.01, firstNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(firstNode.getRealizedPnl()).isEmpty();
    assertTrue(firstNode.getRealizedPnlSoldQty().isEmpty());
  }

  @Test
  void legalDerivedBuy_2_SecondNode() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(2, 10, ET_DERIVED_BUY); // this price is the price paid

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);
    assertEquals(12, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(60.1, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.008333, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isEmpty();
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());
  }

  @Test
  void illegalSpinOffPct_FirstNode() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(10, 50.1, ET_SPINOFF_PCT); // this price is the price paid

              DataNode firstNode = new DataNode(firstImnt);
              firstNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot have first node as non-buy");
  }

  @Test
  void illegalSpinOffPct_MissingEssentialKeys_1() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);

              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffPct with missing 4 keys in metadata map");
  }

  @Test
  void illegalSpinOffPct_MissingEssentialKeys_2() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid
              secondImnt = addMetadataMap(secondImnt, Map.of(KEY_PARENT_ACB_PCT, ".9"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffPct with missing 4 keys in metadata map");
  }

  @Test
  void illegalSpinOffPct_MissingEssentialKeys_3() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid
              secondImnt = addMetadataMap(secondImnt, Map.of(KEY_PARENT_ACB_PCT, "a.9"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffPct with missing 4 keys in metadata map");
  }

  @Test
  void illegalSpinOffPct_MissingEssentialKeys_4() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid
              secondImnt =
                  addMetadataMap(
                      secondImnt, Map.of(KEY_PARENT_ACB_PCT, ".9", KEY_CHILD_ACB_PCT, ".1"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffPct with missing 4 keys in metadata map");
  }

  @Test
  void illegalSpinOffPct_MissingEssentialKeys_5() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid
              secondImnt =
                  addMetadataMap(
                      secondImnt, Map.of(KEY_PARENT_ACB_PCT, ".9", KEY_CHILD_ACB_PCT, ".s1"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffPct with missing 4 keys in metadata map");
  }

  @Test
  void illegalSpinOffPct_MissingEssentialKeys_6() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid
              secondImnt =
                  addMetadataMap(
                      secondImnt,
                      Map.of(
                          KEY_PARENT_ACB_PCT,
                          ".9",
                          KEY_CHILD_ACB_PCT,
                          ".1",
                          KEY_CHILD_RATIO_QTY,
                          "c.333"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffPct with missing 4 keys in metadata map");
  }

  @Test
  void illegalSpinOffPct_MissingEssentialKeys_7_InvalidPctSum() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid
              secondImnt =
                  addMetadataMap(
                      secondImnt,
                      Map.of(
                          KEY_PARENT_ACB_PCT,
                          ".9",
                          KEY_CHILD_ACB_PCT,
                          ".101",
                          KEY_CHILD_RATIO_QTY,
                          ".2",
                          KEY_CHILD_TICKER,
                          "B.TO"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "Cannot process SpinOffPct with parent and child acb pct > 100.0 or individually negative");
  }

  @Test
  void illegalSpinOffPct_MissingEssentialKeys_7_InvalidPct1() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid
              secondImnt =
                  addMetadataMap(
                      secondImnt,
                      Map.of(
                          KEY_PARENT_ACB_PCT,
                          "-.1",
                          KEY_CHILD_ACB_PCT,
                          ".101",
                          KEY_CHILD_RATIO_QTY,
                          ".2",
                          KEY_CHILD_TICKER,
                          "B.TO"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "Cannot process SpinOffPct with parent and child acb pct > 100.0 or individually negative");
  }

  @Test
  void illegalSpinOffPct_MissingEssentialKeys_7_InvalidPct2() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid
              secondImnt =
                  addMetadataMap(
                      secondImnt,
                      Map.of(
                          KEY_PARENT_ACB_PCT,
                          ".9",
                          KEY_CHILD_ACB_PCT,
                          "-.2",
                          KEY_CHILD_RATIO_QTY,
                          ".2",
                          KEY_CHILD_TICKER,
                          "B.TO"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "Cannot process SpinOffPct with parent and child acb pct > 100.0 or individually negative");
  }

  @Test
  void illegalSpinOffPct_MissingEssentialKeys_8_InvalidQty1() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid
              secondImnt =
                  addMetadataMap(
                      secondImnt,
                      Map.of(
                          KEY_PARENT_ACB_PCT,
                          ".9",
                          KEY_CHILD_ACB_PCT,
                          ".1",
                          KEY_CHILD_RATIO_QTY,
                          "-.2",
                          KEY_CHILD_TICKER,
                          "B.TO"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffPct with child ratio qty being invalid");
  }

  @Test
  void illegalSpinOffPct_MissingEssentialKeys_8_InvalidQty2() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid
              secondImnt =
                  addMetadataMap(
                      secondImnt,
                      Map.of(
                          KEY_PARENT_ACB_PCT,
                          ".9",
                          KEY_CHILD_ACB_PCT,
                          ".1",
                          KEY_CHILD_RATIO_QTY,
                          "1.001",
                          KEY_CHILD_TICKER,
                          "B.TO"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffPct with child ratio qty being invalid");
  }

  @Test
  void illegalSpinOffPct_MissingEssentialKeys_9() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid
              secondImnt =
                  addMetadataMap(
                      secondImnt,
                      Map.of(
                          KEY_PARENT_ACB_PCT,
                          ".9",
                          KEY_CHILD_ACB_PCT,
                          ".1",
                          KEY_CHILD_RATIO_QTY,
                          ".2"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffPct with missing 4 keys in metadata map");
  }

  @Test
  void legalSpinOffPct_1() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid
    secondImnt =
        addMetadataMap(
            secondImnt,
            Map.of(
                KEY_PARENT_ACB_PCT,
                ".9",
                KEY_CHILD_ACB_PCT,
                ".1",
                KEY_CHILD_RATIO_QTY,
                ".2",
                KEY_CHILD_TICKER,
                "B.TO"));

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);
    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);

    System.out.println(marketData);
    assertEquals(10, secondNode.getRunningQuantity(), DELTA_PRECISION); // qty doesn't change
    assertEquals(45.09, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(4.509, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isEmpty();
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());

    MarketDataProto.Instrument expectedChildImnt =
        MarketDataProto.Instrument.newBuilder()
            .setEventType(ET_DERIVED_BUY)
            .setQty(2)
            .setAccountType(MarketDataProto.AccountType.TFSA)
            .setTicker(
                MarketDataProto.Ticker.newBuilder()
                    .setSymbol("B.TO")
                    .addData(
                        MarketDataProto.Value.newBuilder()
                            .setDate(20240911)
                            .setPrice(5.010000000000001) // fpe sin
                            .build())
                    .build())
            .build();
    assertThat(marketData.containsKey("B.TO")).isTrue();
    assertThat(marketData.get("B.TO").containsKey(MarketDataProto.AccountType.TFSA)).isTrue();
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .size())
        .isEqualTo(1);
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .peek()
                .dataNode()
                .getInstrument())
        .isEqualTo(expectedChildImnt);
  }

  @Test
  void legalSpinOffPct_2_DerivedChildAlreadyExisted() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid
    secondImnt =
        addMetadataMap(
            secondImnt,
            Map.of(
                KEY_PARENT_ACB_PCT,
                ".9",
                KEY_CHILD_ACB_PCT,
                ".1",
                KEY_CHILD_RATIO_QTY,
                ".2",
                KEY_CHILD_TICKER,
                "B.TO"));

    MarketDataProto.Instrument child2 =
        generateInstrument(
            20231227,
            "B.TO",
            2,
            30.1,
            MarketDataProto.EventType.ET_BUY); // this price is the price paid
    // populating market data prior because reading BUY would have created this already - simulation
    marketData
        .compute("B.TO", (_, v) -> v == null ? new HashMap<>() : v)
        .compute(MarketDataProto.AccountType.TFSA, (_, v) -> v == null ? new DataList() : v)
        .offerBlock(child2);

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);
    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);

    System.out.println(marketData);
    assertEquals(10, secondNode.getRunningQuantity(), DELTA_PRECISION); // qty doesn't change
    assertEquals(45.09, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(4.509, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isEmpty();
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());

    assertThat(marketData.containsKey("B.TO")).isTrue();
    assertThat(marketData.get("B.TO").containsKey(MarketDataProto.AccountType.TFSA)).isTrue();
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .size())
        .isEqualTo(2);
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .peek() // cause peek would follow date order, and the derived would come before the
                // BUY in this example
                .dataNode()
                .getInstrument())
        .isEqualTo(child2);

    MarketDataProto.Instrument expectedChildImnt =
        MarketDataProto.Instrument.newBuilder()
            .setEventType(ET_DERIVED_BUY)
            .setQty(2)
            .setAccountType(MarketDataProto.AccountType.TFSA)
            .setTicker(
                MarketDataProto.Ticker.newBuilder()
                    .setSymbol("B.TO")
                    .addData(
                        MarketDataProto.Value.newBuilder()
                            .setDate(20240911)
                            .setPrice(5.010000000000001) // fpe sin
                            .build())
                    .build())
            .build();
    marketData.get("B.TO").get(MarketDataProto.AccountType.TFSA).getPendingBlockQueue().poll();
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .peek()
                .dataNode()
                .getInstrument())
        .isEqualTo(expectedChildImnt);
  }

  @Test
  void legalSpinOffPct_2_DerivedChildBoughtMoreAfter() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(20, 100, ET_SPINOFF_PCT); // this price is the price paid
    secondImnt =
        addMetadataMap(
            secondImnt,
            Map.of(
                KEY_PARENT_ACB_PCT,
                ".9",
                KEY_CHILD_ACB_PCT,
                ".1",
                KEY_CHILD_RATIO_QTY,
                ".2",
                KEY_CHILD_TICKER,
                "B.TO"));

    MarketDataProto.Instrument child2 =
        generateInstrument(
            20261227,
            "B.TO",
            2,
            30.1,
            MarketDataProto.EventType.ET_BUY); // this price is the price paid
    // populating market data prior because reading BUY would have created this already - simulation
    marketData
        .compute("B.TO", (_, v) -> v == null ? new HashMap<>() : v)
        .compute(MarketDataProto.AccountType.TFSA, (_, v) -> v == null ? new DataList() : v)
        .offerBlock(child2);

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);
    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);

    System.out.println(marketData);
    assertEquals(10, secondNode.getRunningQuantity(), DELTA_PRECISION); // qty doesn't change
    assertEquals(45.09, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(4.509, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isEmpty();
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());

    MarketDataProto.Instrument expectedChildImnt =
        MarketDataProto.Instrument.newBuilder()
            .setEventType(ET_DERIVED_BUY)
            .setQty(2)
            .setAccountType(MarketDataProto.AccountType.TFSA)
            .setTicker(
                MarketDataProto.Ticker.newBuilder()
                    .setSymbol("B.TO")
                    .addData(
                        MarketDataProto.Value.newBuilder()
                            .setDate(20240911)
                            .setPrice(5.010000000000001) // fpe sin
                            .build())
                    .build())
            .build();
    assertThat(marketData.containsKey("B.TO")).isTrue();
    assertThat(marketData.get("B.TO").containsKey(MarketDataProto.AccountType.TFSA)).isTrue();
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .size())
        .isEqualTo(2);
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .peek() // cause peek would follow date order, and the derived would come before the
                // BUY in this example
                .dataNode()
                .getInstrument())
        .isEqualTo(expectedChildImnt);
  }

  @Test
  void illegalSpinOffFmv_FirstNode() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(10, 50.1, ET_SPINOFF_FMV); // this price is the price paid

              DataNode firstNode = new DataNode(firstImnt);
              firstNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot have first node as non-buy");
  }

  @Test
  void illegalSpinOffFmv_MissingEssentialKeys_1() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_FMV); // this price is the price paid

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);

              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffFmv with missing 4 keys in metadata map");
  }

  @Test
  void illegalSpinOffFmv_MissingEssentialKeys_2() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_FMV); // this price is the price paid
              secondImnt = addMetadataMap(secondImnt, Map.of(KEY_FMV_PER_CHILD, ".9"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffFmv with missing 4 keys in metadata map");
  }

  @Test
  void illegalSpinOffFmv_MissingEssentialKeys_3() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_FMV); // this price is the price paid
              secondImnt = addMetadataMap(secondImnt, Map.of(KEY_FMV_PER_CHILD, "a.9"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffFmv with missing 4 keys in metadata map");
  }

  @Test
  void illegalSpinOffFmv_MissingEssentialKeys_4() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_FMV); // this price is the price paid
              secondImnt =
                  addMetadataMap(
                      secondImnt, Map.of(KEY_FMV_PER_CHILD, ".9", KEY_REDUCES_PARENT_ACB, "true"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffFmv with missing 4 keys in metadata map");
  }

  @Test
  void illegalSpinOffFmv_MissingEssentialKeys_5() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_FMV); // this price is the price paid
              secondImnt =
                  addMetadataMap(
                      secondImnt, Map.of(KEY_FMV_PER_CHILD, ".9", KEY_REDUCES_PARENT_ACB, "atrue"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffFmv with missing 4 keys in metadata map");
  }

  @Test
  void illegalSpinOffFmv_MissingEssentialKeys_6() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_FMV); // this price is the price paid
              secondImnt =
                  addMetadataMap(
                      secondImnt,
                      Map.of(
                          KEY_FMV_PER_CHILD,
                          ".9",
                          KEY_REDUCES_PARENT_ACB,
                          "true",
                          KEY_CHILD_RATIO_QTY,
                          "c.333"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffFmv with missing 4 keys in metadata map");
  }

  @Test
  void illegalSpinOffFmv_MissingEssentialKeys_7_InvalidQty() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_FMV); // this price is the price paid
              secondImnt =
                  addMetadataMap(
                      secondImnt,
                      Map.of(
                          KEY_FMV_PER_CHILD,
                          ".9",
                          KEY_REDUCES_PARENT_ACB,
                          "false",
                          KEY_CHILD_RATIO_QTY,
                          "-.2",
                          KEY_CHILD_TICKER,
                          "B.TO"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffFmv with child ratio qty being invalid");
  }

  @Test
  void illegalSpinOffFmv_MissingEssentialKeys_8() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPINOFF_FMV); // this price is the price paid
              secondImnt =
                  addMetadataMap(
                      secondImnt,
                      Map.of(
                          KEY_FMV_PER_CHILD,
                          ".9",
                          KEY_REDUCES_PARENT_ACB,
                          "true",
                          KEY_CHILD_RATIO_QTY,
                          ".2"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);
              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process SpinOffFmv with missing 4 keys in metadata map");
  }

  @Test
  void legalSpinOffFmv_1_ParentAcbReduce_True_DoesNotTriggerCapitalGain() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            100, 2000, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(20, 100, ET_SPINOFF_FMV); // this price is the price paid
    secondImnt =
        addMetadataMap(
            secondImnt,
            Map.of(
                KEY_FMV_PER_CHILD,
                "12",
                KEY_REDUCES_PARENT_ACB,
                "true",
                KEY_CHILD_RATIO_QTY,
                ".25",
                KEY_CHILD_TICKER,
                "B.TO"));

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);
    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);

    System.out.println(marketData);
    assertEquals(100, secondNode.getRunningQuantity(), DELTA_PRECISION); // qty doesn't change
    assertEquals(1700, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(17, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isEmpty();
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());

    MarketDataProto.Instrument expectedChildImnt =
        MarketDataProto.Instrument.newBuilder()
            .setEventType(ET_DERIVED_BUY)
            .setQty(25)
            .setAccountType(MarketDataProto.AccountType.TFSA)
            .setTicker(
                MarketDataProto.Ticker.newBuilder()
                    .setSymbol("B.TO")
                    .addData(
                        MarketDataProto.Value.newBuilder()
                            .setDate(20240911)
                            .setPrice(300.0) // fpe sin
                            .build())
                    .build())
            .build();
    assertThat(marketData.containsKey("B.TO")).isTrue();
    assertThat(marketData.get("B.TO").containsKey(MarketDataProto.AccountType.TFSA)).isTrue();
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .size())
        .isEqualTo(1);
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .peek()
                .dataNode()
                .getInstrument())
        .isEqualTo(expectedChildImnt);
  }

  @Test
  void legalSpinOffFmv_2_ParentAcbReduce_True_TriggersCapitalGain() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            100, 200, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(20, 100, ET_SPINOFF_FMV); // this price is the price paid
    secondImnt =
        addMetadataMap(
            secondImnt,
            Map.of(
                KEY_FMV_PER_CHILD,
                "12",
                KEY_REDUCES_PARENT_ACB,
                "true",
                KEY_CHILD_RATIO_QTY,
                ".25",
                KEY_CHILD_TICKER,
                "B.TO"));

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);
    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);

    System.out.println(marketData);
    assertEquals(100, secondNode.getRunningQuantity(), DELTA_PRECISION); // qty doesn't change
    assertEquals(0.0, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(0.0, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isPresent();
    assertEquals(100.0, secondNode.getRealizedPnl().get(), DELTA_PRECISION);
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());

    MarketDataProto.Instrument expectedChildImnt =
        MarketDataProto.Instrument.newBuilder()
            .setEventType(ET_DERIVED_BUY)
            .setQty(25)
            .setAccountType(MarketDataProto.AccountType.TFSA)
            .setTicker(
                MarketDataProto.Ticker.newBuilder()
                    .setSymbol("B.TO")
                    .addData(
                        MarketDataProto.Value.newBuilder()
                            .setDate(20240911)
                            .setPrice(300.0) // fpe sin
                            .build())
                    .build())
            .build();
    assertThat(marketData.containsKey("B.TO")).isTrue();
    assertThat(marketData.get("B.TO").containsKey(MarketDataProto.AccountType.TFSA)).isTrue();
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .size())
        .isEqualTo(1);
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .peek()
                .dataNode()
                .getInstrument())
        .isEqualTo(expectedChildImnt);
  }

  @Test
  void legalSpinOffFmv_2_ParentAcbReduce_False_TriggersCapitalGainButCannot() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            100, 200, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(20, 100, ET_SPINOFF_FMV); // this price is the price paid
    secondImnt =
        addMetadataMap(
            secondImnt,
            Map.of(
                KEY_FMV_PER_CHILD,
                "12",
                KEY_REDUCES_PARENT_ACB,
                "false",
                KEY_CHILD_RATIO_QTY,
                ".25",
                KEY_CHILD_TICKER,
                "B.TO"));

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);
    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);

    System.out.println(marketData);
    assertEquals(100, secondNode.getRunningQuantity(), DELTA_PRECISION); // qty doesn't change
    assertEquals(200.0, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(2, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isEmpty();
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());

    MarketDataProto.Instrument expectedChildImnt =
        MarketDataProto.Instrument.newBuilder()
            .setEventType(ET_DERIVED_BUY)
            .setQty(25)
            .setAccountType(MarketDataProto.AccountType.TFSA)
            .setTicker(
                MarketDataProto.Ticker.newBuilder()
                    .setSymbol("B.TO")
                    .addData(
                        MarketDataProto.Value.newBuilder()
                            .setDate(20240911)
                            .setPrice(300.0) // fpe sin
                            .build())
                    .build())
            .build();
    assertThat(marketData.containsKey("B.TO")).isTrue();
    assertThat(marketData.get("B.TO").containsKey(MarketDataProto.AccountType.TFSA)).isTrue();
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .size())
        .isEqualTo(1);
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .peek()
                .dataNode()
                .getInstrument())
        .isEqualTo(expectedChildImnt);
  }

  @Test
  void legalSpinOffFmv_2_DerivedChildAlreadyExisted() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            100, 2000, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(20, 100, ET_SPINOFF_FMV); // this price is the price paid
    secondImnt =
        addMetadataMap(
            secondImnt,
            Map.of(
                KEY_FMV_PER_CHILD,
                "12",
                KEY_REDUCES_PARENT_ACB,
                "true",
                KEY_CHILD_RATIO_QTY,
                ".25",
                KEY_CHILD_TICKER,
                "B.TO"));

    MarketDataProto.Instrument child2 =
        generateInstrument(
            20231227,
            "B.TO",
            2,
            30.1,
            MarketDataProto.EventType.ET_BUY); // this price is the price paid
    // populating market data prior because reading BUY would have created this already - simulation
    marketData
        .compute("B.TO", (_, v) -> v == null ? new HashMap<>() : v)
        .compute(MarketDataProto.AccountType.TFSA, (_, v) -> v == null ? new DataList() : v)
        .offerBlock(child2);

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);
    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);

    System.out.println(marketData);
    assertEquals(100, secondNode.getRunningQuantity(), DELTA_PRECISION); // qty doesn't change
    assertEquals(1700, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(17, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isEmpty();
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());

    assertThat(marketData.containsKey("B.TO")).isTrue();
    assertThat(marketData.get("B.TO").containsKey(MarketDataProto.AccountType.TFSA)).isTrue();
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .size())
        .isEqualTo(2);
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .peek() // cause peek would follow date order, and the derived would come before the
                // BUY in this example
                .dataNode()
                .getInstrument())
        .isEqualTo(child2);

    MarketDataProto.Instrument expectedChildImnt =
        MarketDataProto.Instrument.newBuilder()
            .setEventType(ET_DERIVED_BUY)
            .setQty(25)
            .setAccountType(MarketDataProto.AccountType.TFSA)
            .setTicker(
                MarketDataProto.Ticker.newBuilder()
                    .setSymbol("B.TO")
                    .addData(
                        MarketDataProto.Value.newBuilder()
                            .setDate(20240911)
                            .setPrice(300.0) // fpe sin
                            .build())
                    .build())
            .build();
    marketData.get("B.TO").get(MarketDataProto.AccountType.TFSA).getPendingBlockQueue().poll();
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .peek()
                .dataNode()
                .getInstrument())
        .isEqualTo(expectedChildImnt);
  }

  @Test
  void legalSpinOffFmv_2_DerivedChildBoughtMoreAfter() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            100, 2000, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(20, 100, ET_SPINOFF_FMV); // this price is the price paid
    secondImnt =
        addMetadataMap(
            secondImnt,
            Map.of(
                KEY_FMV_PER_CHILD,
                "12",
                KEY_REDUCES_PARENT_ACB,
                "true",
                KEY_CHILD_RATIO_QTY,
                ".25",
                KEY_CHILD_TICKER,
                "B.TO"));

    MarketDataProto.Instrument child2 =
        generateInstrument(
            20261227,
            "B.TO",
            2,
            30.1,
            MarketDataProto.EventType.ET_BUY); // this price is the price paid
    // populating market data prior because reading BUY would have created this already - simulation
    marketData
        .compute("B.TO", (_, v) -> v == null ? new HashMap<>() : v)
        .compute(MarketDataProto.AccountType.TFSA, (_, v) -> v == null ? new DataList() : v)
        .offerBlock(child2);

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);
    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);

    System.out.println(marketData);
    assertEquals(100, secondNode.getRunningQuantity(), DELTA_PRECISION); // qty doesn't change
    assertEquals(1700, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(17, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isEmpty();
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());

    MarketDataProto.Instrument expectedChildImnt =
        MarketDataProto.Instrument.newBuilder()
            .setEventType(ET_DERIVED_BUY)
            .setQty(25)
            .setAccountType(MarketDataProto.AccountType.TFSA)
            .setTicker(
                MarketDataProto.Ticker.newBuilder()
                    .setSymbol("B.TO")
                    .addData(
                        MarketDataProto.Value.newBuilder()
                            .setDate(20240911)
                            .setPrice(300) // fpe sin
                            .build())
                    .build())
            .build();
    assertThat(marketData.containsKey("B.TO")).isTrue();
    assertThat(marketData.get("B.TO").containsKey(MarketDataProto.AccountType.TFSA)).isTrue();
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .size())
        .isEqualTo(2);
    assertThat(
            marketData
                .get("B.TO")
                .get(MarketDataProto.AccountType.TFSA)
                .getPendingBlockQueue()
                .peek() // cause peek would follow date order, and the derived would come before the
                // BUY in this example
                .dataNode()
                .getInstrument())
        .isEqualTo(expectedChildImnt);
  }

  @Test
  void illegalROC_FirstNode() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(10, 50.1, ET_ROC); // this price is the price paid

              DataNode firstNode = new DataNode(firstImnt);
              firstNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot have first node as non-buy");
  }

  @Test
  void illegalROC_MissingRocKeysInMetadataMap() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_ROC); // this price is the price paid

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);

              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("ROC corp action didn't have expected keys in metadata map");
  }

  @Test
  void illegalROC_RocKeyPresentButInvalidValueInMetadataMap1() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_ROC); // this price is the price paid
              secondImnt = addMetadataMap(secondImnt, Map.of(KEY_ROC_TOTAL_AMOUNT, "abc"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);

              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Failed to get minimal result back for acb compute of TEST.TO");
  }

  @Test
  void illegalROC_RocKeyPresentButInvalidValueInMetadataMap2() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_ROC); // this price is the price paid
              secondImnt = addMetadataMap(secondImnt, Map.of(KEY_ROC_PER_SHARE, "abc"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);

              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Failed to get minimal result back for acb compute of TEST.TO");
  }

  @Test
  void legalROC_NoCapitalGainTriggered_RocKey1() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(0.01, 10, ET_ROC); // this price is the price paid
    secondImnt = addMetadataMap(secondImnt, Map.of(KEY_ROC_TOTAL_AMOUNT, "12.0"));

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);
    assertEquals(10, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(38.1, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(3.81, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isEmpty();
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());
  }

  @Test
  void legalROC_NoCapitalGainTriggered_RocKey2() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(0.01, 10, ET_ROC); // this price is the price paid
    secondImnt = addMetadataMap(secondImnt, Map.of(KEY_ROC_PER_SHARE, "1.2")); // 1.2*10

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);
    assertEquals(10, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(38.1, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(3.81, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isEmpty();
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());
  }

  @Test
  void legalROC_CapitalGainTriggered() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(0.01, 10, ET_ROC); // this price is the price paid
    secondImnt = addMetadataMap(secondImnt, Map.of(KEY_ROC_TOTAL_AMOUNT, "100.0"));

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);
    assertEquals(10, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(0.0, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(0.0, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isPresent();
    assertEquals(49.9, secondNode.getRealizedPnl().get(), DELTA_PRECISION);
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());
  }

  @Test
  void legalROC_NoCapitalGainTriggered_RocKey1_ThenSoldAndBought() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(0.01, 10, ET_ROC); // this price is the price paid
    secondImnt = addMetadataMap(secondImnt, Map.of(KEY_ROC_PER_SHARE, "1.2")); // 1.2*10
    MarketDataProto.Instrument thirdImnt =
        generateInstrument(5, 50.1, ET_SELL); // this price is the price paid
    MarketDataProto.Instrument fourthImnt =
        generateInstrument(2, 30, ET_BUY); // this price is the price paid

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);
    DataNode thirdNode = new DataNode(thirdImnt);
    DataNode fourthNode = new DataNode(fourthImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);
    secondNode.setNext(thirdNode);
    thirdNode.setPrev(secondNode);
    thirdNode.setNext(fourthNode);
    fourthNode.setPrev(thirdNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);
    thirdNode.computeAcb(marketData);
    fourthNode.computeAcb(marketData);

    assertEquals(10, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(38.1, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(3.81, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isEmpty();
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());

    assertEquals(5.0, thirdNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(19.05, thirdNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(3.81, thirdNode.getAcb().getAcbPerUnit(), DELTA_PRECISION); // same as 2nd
    assertThat(thirdNode.getRealizedPnl()).isPresent();
    assertEquals(31.05, thirdNode.getRealizedPnl().get(), DELTA_PRECISION);
    assertTrue(thirdNode.getRealizedPnlSoldQty().isPresent());
    assertEquals(5.0, thirdNode.getRealizedPnlSoldQty().get(), DELTA_PRECISION);
    assertThat(thirdNode.isClosingPositionNode()).isFalse();

    assertEquals(7.0, fourthNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(49.05, fourthNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(7.007142, fourthNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(fourthNode.getRealizedPnl()).isEmpty();
    assertTrue(fourthNode.getRealizedPnlSoldQty().isEmpty());
    assertThat(fourthNode.isClosingPositionNode()).isFalse();
  }

  @Test
  void legalROC_CapitalGainTriggered_ThenSold() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(0.01, 10, ET_ROC); // this price is the price paid
    secondImnt = addMetadataMap(secondImnt, Map.of(KEY_ROC_TOTAL_AMOUNT, "100.0"));
    MarketDataProto.Instrument thirdImnt =
        generateInstrument(5, 50.1, ET_SELL); // this price is the price paid

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);
    DataNode thirdNode = new DataNode(thirdImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);
    secondNode.setNext(thirdNode);
    thirdNode.setPrev(secondNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);
    thirdNode.computeAcb(marketData);

    assertEquals(10, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(0.0, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(0.0, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isPresent();
    assertEquals(49.9, secondNode.getRealizedPnl().get(), DELTA_PRECISION);
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());
    assertThat(secondNode.isClosingPositionNode()).isFalse();

    assertEquals(5.0, thirdNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(0.0, thirdNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(0.0, thirdNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(thirdNode.getRealizedPnl()).isPresent();
    assertEquals(50.1, thirdNode.getRealizedPnl().get(), DELTA_PRECISION);
    assertTrue(thirdNode.getRealizedPnlSoldQty().isPresent());
    assertEquals(5.0, thirdNode.getRealizedPnlSoldQty().get(), DELTA_PRECISION);
    assertThat(thirdNode.isClosingPositionNode()).isFalse();
  }

  @Test
  void legalROC_CapitalGainTriggered_ThenSoldAndBought() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(0.01, 10, ET_ROC); // this price is the price paid
    secondImnt = addMetadataMap(secondImnt, Map.of(KEY_ROC_TOTAL_AMOUNT, "100.0"));
    MarketDataProto.Instrument thirdImnt =
        generateInstrument(5, 50.1, ET_SELL); // this price is the price paid
    MarketDataProto.Instrument fourthImnt =
        generateInstrument(2, 30, ET_BUY); // this price is the price paid

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);
    DataNode thirdNode = new DataNode(thirdImnt);
    DataNode fourthNode = new DataNode(fourthImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);
    secondNode.setNext(thirdNode);
    thirdNode.setPrev(secondNode);
    thirdNode.setNext(fourthNode);
    fourthNode.setPrev(thirdNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);
    thirdNode.computeAcb(marketData);
    fourthNode.computeAcb(marketData);

    assertEquals(10, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(0.0, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(0.0, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isPresent();
    assertEquals(49.9, secondNode.getRealizedPnl().get(), DELTA_PRECISION);
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());
    assertThat(secondNode.isClosingPositionNode()).isFalse();

    assertEquals(5.0, thirdNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(0.0, thirdNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(0.0, thirdNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(thirdNode.getRealizedPnl()).isPresent();
    assertEquals(50.1, thirdNode.getRealizedPnl().get(), DELTA_PRECISION);
    assertTrue(thirdNode.getRealizedPnlSoldQty().isPresent());
    assertEquals(5.0, thirdNode.getRealizedPnlSoldQty().get(), DELTA_PRECISION);
    assertThat(thirdNode.isClosingPositionNode()).isFalse();

    assertEquals(7.0, fourthNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(30.0, fourthNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(4.285714, fourthNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(fourthNode.getRealizedPnl()).isEmpty();
    assertTrue(fourthNode.getRealizedPnlSoldQty().isEmpty());
    assertThat(fourthNode.isClosingPositionNode()).isFalse();
  }

  @Test
  void legalROC_CapitalGainTriggered_ThenSoldOff() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(0.01, 10, ET_ROC); // this price is the price paid
    secondImnt = addMetadataMap(secondImnt, Map.of(KEY_ROC_TOTAL_AMOUNT, "100.0"));
    MarketDataProto.Instrument thirdImnt =
        generateInstrument(10, 50.1, ET_SELL); // this price is the price paid

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);
    DataNode thirdNode = new DataNode(thirdImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);
    secondNode.setNext(thirdNode);
    thirdNode.setPrev(secondNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);
    thirdNode.computeAcb(marketData);

    assertEquals(10, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(0.0, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(0.0, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isPresent();
    assertEquals(49.9, secondNode.getRealizedPnl().get(), DELTA_PRECISION);
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());
    assertThat(secondNode.isClosingPositionNode()).isFalse();

    assertEquals(0.0, thirdNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(0.0, thirdNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(0.0, thirdNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(thirdNode.getRealizedPnl()).isPresent();
    assertEquals(50.1, thirdNode.getRealizedPnl().get(), DELTA_PRECISION);
    assertTrue(thirdNode.getRealizedPnlSoldQty().isPresent());
    assertEquals(10.0, thirdNode.getRealizedPnlSoldQty().get(), DELTA_PRECISION);
    assertThat(thirdNode.isClosingPositionNode()).isTrue();
  }

  @Test
  void illegalSplit_FirstNode() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(10, 50.1, ET_SPLIT); // this price is the price paid

              DataNode firstNode = new DataNode(firstImnt);
              firstNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot have first node as non-buy");
  }

  @Test
  void illegalSplit_MissingSplitKeysInMetadataMap() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_SPLIT); // this price is the price paid

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);

              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process Split with missing 1 key in metadata map");
  }

  @Test
  void illegalSplit_InvalidRatio1() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt = generateInstrument(0.01, 10, ET_SPLIT);
              secondImnt = addMetadataMap(secondImnt, Map.of(KEY_CHILD_RATIO_QTY, "-0.56"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);

              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process Split with child ratio qty being invalid");
  }

  @Test
  void illegalSplit_InvalidRatio2() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt = generateInstrument(0.01, 10, ET_SPLIT);
              secondImnt = addMetadataMap(secondImnt, Map.of(KEY_CHILD_RATIO_QTY, "-0.0"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);

              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process Split with child ratio qty being invalid");
  }

  @Test
  void illegalSplit_InvalidRatio3() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt = generateInstrument(0.01, 10, ET_SPLIT);
              secondImnt = addMetadataMap(secondImnt, Map.of(KEY_CHILD_RATIO_QTY, "1.0"));

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);

              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot process Split with child ratio qty being invalid");
  }

  @Test
  void legalSplit1_RatioGt1() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(0.01, 10, ET_SPLIT); // this price is the price paid
    secondImnt = addMetadataMap(secondImnt, Map.of(KEY_CHILD_RATIO_QTY, "2.0"));

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);
    assertEquals(20, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(2.505, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isEmpty();
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());
  }

  @Test
  void legalSplit1_RatioLt1() {
    MarketDataProto.Instrument firstImnt =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
    MarketDataProto.Instrument secondImnt =
        generateInstrument(0.01, 10, ET_SPLIT); // this price is the price paid
    secondImnt = addMetadataMap(secondImnt, Map.of(KEY_CHILD_RATIO_QTY, "0.20"));

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb(marketData);
    secondNode.computeAcb(marketData);
    assertEquals(2, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(25.05, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertThat(secondNode.getRealizedPnl()).isEmpty();
    assertTrue(secondNode.getRealizedPnlSoldQty().isEmpty());
  }

  // this doesn't cover a new unknown event type, its the default UNRECOGNIZED one which proto gens
  @Test
  void unsupportedEventType_Unrecognized() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, UNRECOGNIZED); // this price is the price paid

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);

              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb(marketData);
              secondNode.computeAcb(marketData);
            })
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Can't get the number of an unknown enum value.");
  }

  private MarketDataProto.Instrument generateInstrument(
      double qty, double price, MarketDataProto.EventType eventType) {
    return generateInstrument(20240911, "TEST.TO", qty, price, eventType);
  }

  private MarketDataProto.Instrument generateInstrument(
      int date, String symbol, double qty, double price, MarketDataProto.EventType eventType) {
    return MarketDataProto.Instrument.newBuilder()
        .setQty(qty)
        .setEventType(eventType)
        .setTicker(
            MarketDataProto.Ticker.newBuilder()
                .setSymbol(symbol)
                .addData(MarketDataProto.Value.newBuilder().setDate(date).setPrice(price).build())
                .build())
        .build();
  }

  private MarketDataProto.Instrument addMetadataMap(
      MarketDataProto.Instrument instrument, Map<String, String> map) {
    return MarketDataProto.Instrument.newBuilder()
        .mergeFrom(instrument)
        .putAllMetaData(map)
        .build();
  }
}
