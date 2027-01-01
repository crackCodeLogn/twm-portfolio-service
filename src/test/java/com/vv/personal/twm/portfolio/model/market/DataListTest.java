package com.vv.personal.twm.portfolio.model.market;

import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_BUY;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_DERIVED_BUY;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_MANUAL_DISPOSITION;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_ROC;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_SELL;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_SPINOFF_FMV;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_SPINOFF_PCT;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_SPLIT;
import static com.vv.personal.twm.portfolio.TestConstants.DELTA_PRECISION;
import static com.vv.personal.twm.portfolio.TestConstants.DELTA_PRECISION2;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.*;

import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;
import com.vv.personal.twm.portfolio.util.TestInstrument;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * @author Vivek
 * @since 2024-09-11
 */
class DataListTest {

  private DataList dataList;
  private Map<String, Map<MarketDataProto.AccountType, DataList>> marketData;

  @BeforeEach
  public void setup() {
    dataList = new DataList();
    marketData = new ConcurrentHashMap<>();
  }

  @Test
  public void dataListCreationWith3Blocks_2B_1S_closure() {
    DataList dataList = new DataList();
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(10)
            .price(50.1)
            .date(20240909)
            .build()
            .getInstrument()); // this price is the price paid
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(20)
            .price(100)
            .date(20240912)
            .build()
            .getInstrument()); // this price is the price paid
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(30)
            .price(120) // this price is the price sold at
            .eventType(MarketDataProto.EventType.ET_SELL)
            .date(20240913)
            .build()
            .getInstrument());
    dataList.process();
    dataList.computeAcb(marketData);

    dataList.display();

    List<DataNode> result = dataList.getData();

    assertEquals(10, result.get(0).getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, result.get(0).getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.01, result.get(0).getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(MarketDataProto.EventType.ET_BUY, result.get(0).getInstrument().getEventType());
    assertFalse(result.get(0).isClosingPositionNode());

    assertEquals(30, result.get(1).getRunningQuantity(), DELTA_PRECISION);
    assertEquals(150.1, result.get(1).getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.0033333, result.get(1).getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(MarketDataProto.EventType.ET_BUY, result.get(1).getInstrument().getEventType());
    assertFalse(result.get(1).isClosingPositionNode());

    assertEquals(0, result.get(2).getRunningQuantity(), DELTA_PRECISION);
    assertEquals(0, result.get(2).getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(0, result.get(2).getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(MarketDataProto.EventType.ET_SELL, result.get(2).getInstrument().getEventType());
    assertEquals(dataList.getTail(), result.get(2));
    assertTrue(result.get(2).isClosingPositionNode());
  }

  @Test
  public void dataListCreationWith4Blocks_3B_1S() {
    DataList dataList = new DataList();
    dataList.offerBlock(
        TestInstrument.builder().qty(10).price(50.1).date(20240909).build().getInstrument());
    dataList.offerBlock(
        TestInstrument.builder().qty(20).price(100).date(20240912).build().getInstrument());
    dataList.offerBlock(
        TestInstrument.builder().qty(10).price(150).date(20240920).build().getInstrument());
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(5)
            .price(120)
            .eventType(MarketDataProto.EventType.ET_SELL)
            .date(20240913)
            .build()
            .getInstrument());
    dataList.process();
    dataList.computeAcb(marketData);

    dataList.display();

    List<DataNode> result = dataList.getData();

    assertEquals(10, result.get(0).getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, result.get(0).getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.01, result.get(0).getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(MarketDataProto.EventType.ET_BUY, result.get(0).getInstrument().getEventType());
    assertTrue(result.get(0).getRealizedPnl().isEmpty());
    assertFalse(result.get(0).isClosingPositionNode());

    assertEquals(30, result.get(1).getRunningQuantity(), DELTA_PRECISION);
    assertEquals(150.1, result.get(1).getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.0033333, result.get(1).getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(MarketDataProto.EventType.ET_BUY, result.get(1).getInstrument().getEventType());
    assertTrue(result.get(1).getRealizedPnl().isEmpty());
    assertFalse(result.get(1).isClosingPositionNode());

    assertEquals(25, result.get(2).getRunningQuantity(), DELTA_PRECISION);
    assertEquals(125.0833325, result.get(2).getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.0033333, result.get(2).getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(MarketDataProto.EventType.ET_SELL, result.get(2).getInstrument().getEventType());
    assertFalse(result.get(2).getRealizedPnl().isEmpty());
    assertEquals(94.9833335, result.get(2).getRealizedPnl().get(), DELTA_PRECISION);
    assertFalse(result.get(2).isClosingPositionNode());

    assertEquals(35, result.get(3).getRunningQuantity(), DELTA_PRECISION);
    assertEquals(275.0833325, result.get(3).getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(7.859523786, result.get(3).getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(MarketDataProto.EventType.ET_BUY, result.get(3).getInstrument().getEventType());
    assertTrue(result.get(3).getRealizedPnl().isEmpty());
    assertEquals(dataList.getTail(), result.get(3));
    assertFalse(result.get(3).isClosingPositionNode());
  }

  @Test
  public void dataListCreationWith4Blocks_3B_1S_2() {
    // references reference/acb-compute.png

    dataList.offerBlock(
        TestInstrument.builder().qty(10).price(50.1).date(20240909).build().getInstrument());
    dataList.offerBlock(
        TestInstrument.builder().qty(10).price(50.3).date(20240910).build().getInstrument());
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(5)
            .price(70)
            .date(20240913)
            .eventType(MarketDataProto.EventType.ET_SELL)
            .build()
            .getInstrument());
    dataList.offerBlock(
        TestInstrument.builder().qty(10).price(90).date(20240920).build().getInstrument());

    dataList.process();
    dataList.computeAcb(marketData);

    dataList.display();

    List<DataNode> result = dataList.getData();

    assertEquals(10, result.get(0).getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, result.get(0).getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.01, result.get(0).getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(MarketDataProto.EventType.ET_BUY, result.get(0).getInstrument().getEventType());
    assertTrue(result.get(0).getRealizedPnl().isEmpty());
    assertFalse(result.get(0).isClosingPositionNode());

    assertEquals(20, result.get(1).getRunningQuantity(), DELTA_PRECISION);
    assertEquals(100.4, result.get(1).getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.02, result.get(1).getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(MarketDataProto.EventType.ET_BUY, result.get(1).getInstrument().getEventType());
    assertTrue(result.get(1).getRealizedPnl().isEmpty());
    assertFalse(result.get(1).isClosingPositionNode());

    assertEquals(15, result.get(2).getRunningQuantity(), DELTA_PRECISION);
    assertEquals(75.3, result.get(2).getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.02, result.get(2).getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(MarketDataProto.EventType.ET_SELL, result.get(2).getInstrument().getEventType());
    assertFalse(result.get(2).getRealizedPnl().isEmpty());
    assertEquals(44.9, result.get(2).getRealizedPnl().get(), DELTA_PRECISION);
    assertFalse(result.get(2).isClosingPositionNode());

    assertEquals(25, result.get(3).getRunningQuantity(), DELTA_PRECISION);
    assertEquals(165.3, result.get(3).getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(6.612, result.get(3).getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(MarketDataProto.EventType.ET_BUY, result.get(3).getInstrument().getEventType());
    assertTrue(result.get(3).getRealizedPnl().isEmpty());
    assertEquals(dataList.getTail(), result.get(3));
    assertFalse(result.get(3).isClosingPositionNode());
  }

  @Test
  public void dataListCreationWith6Blocks_4B_2S() {
    // refer: https://www.atb.com/wealth/good-advice/tax/understanding-adjusted-cost-base/
    dataList.offerBlock(
        TestInstrument.builder().qty(100).price(3000).date(20260307).build().getInstrument());
    dataList.offerBlock(
        TestInstrument.builder().qty(95).price(3049.50).date(20260308).build().getInstrument());
    dataList.offerBlock(
        TestInstrument.builder().qty(60).price(2215.20).date(20260309).build().getInstrument());
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(20)
            .price(679.20)
            .date(20260310)
            .eventType(MarketDataProto.EventType.ET_SELL)
            .build()
            .getInstrument());
    dataList.offerBlock(
        TestInstrument.builder().qty(110).price(4407.70).date(20260311).build().getInstrument());
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(22)
            .price(842.38)
            .date(20260312)
            .eventType(MarketDataProto.EventType.ET_SELL)
            .build()
            .getInstrument());
    dataList.process();
    dataList.computeAcb(marketData);

    dataList.display();

    List<DataNode> result = dataList.getData();

    assertEquals(100, result.get(0).getRunningQuantity(), DELTA_PRECISION2);
    assertEquals(3000, result.get(0).getAcb().getTotalAcb(), DELTA_PRECISION2);
    assertEquals(30, result.get(0).getAcb().getAcbPerUnit(), DELTA_PRECISION2);
    assertEquals(MarketDataProto.EventType.ET_BUY, result.get(0).getInstrument().getEventType());
    assertTrue(result.get(0).getRealizedPnl().isEmpty());
    assertTrue(result.get(0).getRealizedPnlSoldQty().isEmpty());
    assertFalse(result.get(0).isClosingPositionNode());

    assertEquals(195, result.get(1).getRunningQuantity(), DELTA_PRECISION2);
    assertEquals(6049.50, result.get(1).getAcb().getTotalAcb(), DELTA_PRECISION2);
    assertEquals(31.02, result.get(1).getAcb().getAcbPerUnit(), DELTA_PRECISION2);
    assertEquals(MarketDataProto.EventType.ET_BUY, result.get(1).getInstrument().getEventType());
    assertTrue(result.get(1).getRealizedPnl().isEmpty());
    assertTrue(result.get(1).getRealizedPnlSoldQty().isEmpty());
    assertFalse(result.get(1).isClosingPositionNode());

    assertEquals(255, result.get(2).getRunningQuantity(), DELTA_PRECISION2);
    assertEquals(8264.70, result.get(2).getAcb().getTotalAcb(), DELTA_PRECISION2);
    assertEquals(32.41, result.get(2).getAcb().getAcbPerUnit(), DELTA_PRECISION2);
    assertEquals(MarketDataProto.EventType.ET_BUY, result.get(2).getInstrument().getEventType());
    assertTrue(result.get(2).getRealizedPnl().isEmpty());
    assertTrue(result.get(2).getRealizedPnlSoldQty().isEmpty());
    assertFalse(result.get(2).isClosingPositionNode());

    assertEquals(235, result.get(3).getRunningQuantity(), DELTA_PRECISION2);
    assertEquals(7616.488, result.get(3).getAcb().getTotalAcb(), DELTA_PRECISION2); // 7616.50
    assertEquals(32.41, result.get(3).getAcb().getAcbPerUnit(), DELTA_PRECISION2);
    assertEquals(MarketDataProto.EventType.ET_SELL, result.get(3).getInstrument().getEventType());
    assertFalse(result.get(3).getRealizedPnl().isEmpty());
    assertEquals(30.98, result.get(3).getRealizedPnl().get(), DELTA_PRECISION2); // 31
    assertFalse(result.get(3).getRealizedPnlSoldQty().isEmpty());
    assertEquals(20, result.get(3).getRealizedPnlSoldQty().get(), DELTA_PRECISION2);
    assertFalse(result.get(3).isClosingPositionNode());

    assertEquals(345, result.get(4).getRunningQuantity(), DELTA_PRECISION2);
    assertEquals(12024.188, result.get(4).getAcb().getTotalAcb(), DELTA_PRECISION2); // 12024.20
    assertEquals(34.85, result.get(4).getAcb().getAcbPerUnit(), DELTA_PRECISION2);
    assertEquals(MarketDataProto.EventType.ET_BUY, result.get(4).getInstrument().getEventType());
    assertTrue(result.get(4).getRealizedPnl().isEmpty());
    assertTrue(result.get(4).getRealizedPnlSoldQty().isEmpty());
    assertFalse(result.get(4).isClosingPositionNode());

    assertEquals(323, result.get(5).getRunningQuantity(), DELTA_PRECISION2);
    assertEquals(11257.428, result.get(5).getAcb().getTotalAcb(), DELTA_PRECISION2); // 11257.50
    assertEquals(34.85, result.get(5).getAcb().getAcbPerUnit(), DELTA_PRECISION2);
    assertEquals(MarketDataProto.EventType.ET_SELL, result.get(5).getInstrument().getEventType());
    assertFalse(result.get(5).getRealizedPnl().isEmpty());
    assertEquals(75.6201, result.get(5).getRealizedPnl().get(), DELTA_PRECISION2); // 75.68
    assertFalse(result.get(5).getRealizedPnlSoldQty().isEmpty());
    assertEquals(22, result.get(5).getRealizedPnlSoldQty().get(), DELTA_PRECISION2);
    assertFalse(result.get(5).isClosingPositionNode());
  }

  @Test
  void offerBlock_Fail_ProcessingIsOff() {
    dataList.setSwitchOffProcessing(true);

    assertThat(dataList.offerBlock(MarketDataProto.Instrument.newBuilder().build())).isFalse();
  }

  @Test
  void offerBlock_Pass() {
    dataList.setSwitchOffProcessing(false);
    MarketDataProto.Instrument imnt =
        TestInstrument.builder()
            .qty(20)
            .price(679.20)
            .date(20261227)
            .eventType(ET_BUY)
            .build()
            .getInstrument();

    assertThat(dataList.offerBlock(imnt)).isTrue();
    PriorityQueue<DataList.Block> pq = dataList.getPendingBlockQueue();
    assertThat(pq.size()).isEqualTo(1);
  }

  @Test
  void process_Fail_EmptyQueue() {
    assertThatThrownBy(() -> dataList.process())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("No blocks to process from the queue, illegal state");
  }

  @Test
  void computeAcb_Fail_AcbCalcSwitchedOff() {
    dataList.setSwitchOffAcbCalc(true);

    assertThatThrownBy(() -> dataList.computeAcb(marketData))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "Either acb compute is already done [true] or processing not yet done [true], cannot continue - illegal state");
  }

  @Test
  void computeAcb_Fail_AcbCalcOnButProcessingNotOff_ThusNotReadyForAcb() {
    assertThatThrownBy(() -> dataList.computeAcb(marketData))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "Either acb compute is already done [false] or processing not yet done [true], cannot continue - illegal state");
  }

  @Test
  void process_Fail_BadFirstNode1() {
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(100)
            .price(3000)
            .date(20260307)
            .eventType(ET_ROC)
            .build()
            .getInstrument());
    assertThatThrownBy(() -> dataList.process())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "Does not allow short selling of instruments yet! First node needs to be either BUY|DERIVED_BUY. Offending imnt: TEST.TOxTFSA");
  }

  @Test
  void process_Fail_BadFirstNode2() {
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(100)
            .price(3000)
            .date(20260307)
            .eventType(ET_SELL)
            .build()
            .getInstrument());
    assertThatThrownBy(() -> dataList.process())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "Does not allow short selling of instruments yet! First node needs to be either BUY|DERIVED_BUY. Offending imnt: TEST.TOxTFSA");
  }

  @Test
  void process_Fail_BadFirstNode3() {
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(100)
            .price(3000)
            .date(20260307)
            .eventType(ET_SPINOFF_FMV)
            .build()
            .getInstrument());
    assertThatThrownBy(() -> dataList.process())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "Does not allow short selling of instruments yet! First node needs to be either BUY|DERIVED_BUY. Offending imnt: TEST.TOxTFSA");
  }

  @Test
  void process_Fail_BadFirstNode4() {
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(100)
            .price(3000)
            .date(20260307)
            .eventType(ET_SPINOFF_PCT)
            .build()
            .getInstrument());
    assertThatThrownBy(() -> dataList.process())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "Does not allow short selling of instruments yet! First node needs to be either BUY|DERIVED_BUY. Offending imnt: TEST.TOxTFSA");
  }

  @Test
  void process_Fail_BadFirstNode5() {
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(100)
            .price(3000)
            .date(20260307)
            .eventType(ET_MANUAL_DISPOSITION)
            .build()
            .getInstrument());
    assertThatThrownBy(() -> dataList.process())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "Does not allow short selling of instruments yet! First node needs to be either BUY|DERIVED_BUY. Offending imnt: TEST.TOxTFSA");
  }

  @Test
  void process_Fail_BadFirstNode6() {
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(100)
            .price(3000)
            .date(20260307)
            .eventType(ET_SPLIT)
            .build()
            .getInstrument());
    assertThatThrownBy(() -> dataList.process())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "Does not allow short selling of instruments yet! First node needs to be either BUY|DERIVED_BUY. Offending imnt: TEST.TOxTFSA");
  }

  // also tests the order of removal from pq, based on dates
  @Test
  void process_Pass_3B_1S_FirstIsBuy() {
    dataList.setSwitchOffProcessing(false);

    dataList.offerBlock(
        TestInstrument.builder().qty(10).price(50.1).date(20240909).build().getInstrument());
    dataList.offerBlock(
        TestInstrument.builder().qty(20).price(100).date(20240912).build().getInstrument());
    dataList.offerBlock(
        TestInstrument.builder().qty(10).price(150).date(20240920).build().getInstrument());
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(5)
            .price(120)
            .eventType(MarketDataProto.EventType.ET_SELL)
            .date(20240913)
            .build()
            .getInstrument());

    dataList.process();
    assertThat(dataList.isSwitchOffProcessing()).isTrue();

    dataList.computeAcb(marketData);
    assertThat(dataList.isSwitchOffAcbCalc()).isTrue();
    assertThat(dataList.getPendingBlockQueue()).isNull();
    // tests the repeat call of process should fail
    assertThatThrownBy(() -> dataList.process())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("No blocks to process from the queue, illegal state");

    assertThat(dataList.getBlocks()).isEqualTo(4);
    List<DataNode> result = dataList.getData();
    // System.out.println(result);

    assertEquals(10, result.getFirst().getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, result.getFirst().getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.01, result.getFirst().getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(
        MarketDataProto.EventType.ET_BUY, result.getFirst().getInstrument().getEventType());
    assertTrue(result.getFirst().getRealizedPnl().isEmpty());
    assertFalse(result.getFirst().isClosingPositionNode());
    assertThat(result.get(0).getDate()).isEqualTo(20240909);
    assertThat(result.get(0).getPrev()).isNull();

    assertThat(result.get(1).getDate()).isEqualTo(20240912);
    assertThat(result.get(1).getPrev()).isEqualTo(result.get(0));
    assertEquals(30, result.get(1).getRunningQuantity(), DELTA_PRECISION);
    assertEquals(150.1, result.get(1).getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.0033333, result.get(1).getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(MarketDataProto.EventType.ET_BUY, result.get(1).getInstrument().getEventType());
    assertTrue(result.get(1).getRealizedPnl().isEmpty());
    assertFalse(result.get(1).isClosingPositionNode());

    assertThat(result.get(2).getDate()).isEqualTo(20240913);
    assertThat(result.get(2).getPrev()).isEqualTo(result.get(1));
    assertEquals(25, result.get(2).getRunningQuantity(), DELTA_PRECISION);
    assertEquals(125.0833325, result.get(2).getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.0033333, result.get(2).getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(MarketDataProto.EventType.ET_SELL, result.get(2).getInstrument().getEventType());
    assertFalse(result.get(2).getRealizedPnl().isEmpty());
    assertEquals(94.9833335, result.get(2).getRealizedPnl().get(), DELTA_PRECISION);
    assertFalse(result.get(2).isClosingPositionNode());

    assertThat(result.get(3).getDate()).isEqualTo(20240920);
    assertThat(result.get(2).getPrev()).isEqualTo(result.get(1));
    assertEquals(35, result.get(3).getRunningQuantity(), DELTA_PRECISION);
    assertEquals(275.0833325, result.get(3).getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(7.859523786, result.get(3).getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertEquals(MarketDataProto.EventType.ET_BUY, result.get(3).getInstrument().getEventType());
    assertTrue(result.get(3).getRealizedPnl().isEmpty());
    assertEquals(dataList.getTail(), result.get(3));
    assertFalse(result.get(3).isClosingPositionNode());
  }

  @Test
  void process_Pass_3B_1S_FirstIsDerivedBuy() {
    dataList.setSwitchOffProcessing(false);

    dataList.offerBlock(
        TestInstrument.builder()
            .qty(10)
            .price(50.1)
            .eventType(ET_DERIVED_BUY)
            .date(20240909)
            .build()
            .getInstrument());
    dataList.offerBlock(
        TestInstrument.builder().qty(20).price(100).date(20240912).build().getInstrument());
    dataList.offerBlock(
        TestInstrument.builder()
            .qty(5)
            .price(120)
            .eventType(MarketDataProto.EventType.ET_SELL)
            .date(20240913)
            .build()
            .getInstrument());

    dataList.process();
    dataList.computeAcb(marketData);

    assertThat(dataList.getBlocks()).isEqualTo(3);
  }
}
