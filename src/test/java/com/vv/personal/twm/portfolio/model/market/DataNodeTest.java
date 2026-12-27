package com.vv.personal.twm.portfolio.model.market;

import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_DERIVED_BUY;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_MANUAL_DISPOSITION;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_ROC;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_SPINOFF_FMV;
import static com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto.EventType.ET_SPINOFF_PCT;
import static com.vv.personal.twm.portfolio.TestConstants.DELTA_PRECISION;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.*;

import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;
import org.junit.jupiter.api.Test;

/**
 * @author Vivek
 * @since 2024-09-11
 */
class DataNodeTest {

  @Test
  public void firstDataNodeCreation() {
    MarketDataProto.Instrument instrument =
        generateInstrument(
            10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid

    DataNode dataNode = new DataNode(instrument);
    dataNode.computeAcb();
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

    firstNode.computeAcb();
    secondNode.computeAcb();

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
    MarketDataProto.Instrument secondImnt =
        generateInstrument(
            20, 100, MarketDataProto.EventType.ET_BUY); // this price is the price paid

    DataNode firstNode = new DataNode(firstImnt);
    DataNode secondNode = new DataNode(secondImnt);

    firstNode.setNext(secondNode);
    secondNode.setPrev(firstNode);

    firstNode.computeAcb();
    assertEquals(10, firstNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, firstNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertTrue(firstNode.getPnl().isEmpty());

    secondNode.computeAcb();
    assertEquals(30, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(150.1, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertTrue(secondNode.getPnl().isEmpty());

    firstNode.computeAcb();
    assertEquals(10, firstNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(50.1, firstNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    secondNode.computeAcb();
    assertEquals(30, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(150.1, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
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

    firstNode.computeAcb();
    assertEquals(50.1, firstNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(10, firstNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(5.01, firstNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertTrue(firstNode.getPnl().isEmpty());

    secondNode.computeAcb();
    assertEquals(9, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(45.09, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.01, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
    assertFalse(secondNode.getPnl().isEmpty());
    assertEquals(.99, secondNode.getPnl().get(), DELTA_PRECISION);

    secondNode.computeAcb();
    assertEquals(9, secondNode.getRunningQuantity(), DELTA_PRECISION);
    assertEquals(45.09, secondNode.getAcb().getTotalAcb(), DELTA_PRECISION);
    assertEquals(5.01, secondNode.getAcb().getAcbPerUnit(), DELTA_PRECISION);
  }

  // this will be resolved as i put in support for more event type processing
  @Test
  void unsupportedEventType_DERIVED_BUY() {
    assertThatThrownBy(
            () -> {
              MarketDataProto.Instrument firstImnt =
                  generateInstrument(
                      10, 50.1, MarketDataProto.EventType.ET_BUY); // this price is the price paid
              MarketDataProto.Instrument secondImnt =
                  generateInstrument(20, 100, ET_DERIVED_BUY); // this price is the price paid

              DataNode firstNode = new DataNode(firstImnt);
              DataNode secondNode = new DataNode(secondImnt);

              firstNode.setNext(secondNode);
              secondNode.setPrev(firstNode);

              firstNode.computeAcb();
              secondNode.computeAcb();
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Not yet supported event type: " + ET_DERIVED_BUY.name());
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

              firstNode.computeAcb();
              secondNode.computeAcb();
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Not yet supported event type: " + ET_MANUAL_DISPOSITION.name());
  }

  // this will be resolved as i put in support for more event type processing
  @Test
  void unsupportedEventType_SPINOFF_FMV() {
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

              firstNode.computeAcb();
              secondNode.computeAcb();
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Not yet supported event type: " + ET_SPINOFF_FMV.name());
  }

  // this will be resolved as i put in support for more event type processing
  @Test
  void unsupportedEventType_SPINOFF_PCT() {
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

              firstNode.computeAcb();
              secondNode.computeAcb();
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Not yet supported event type: " + ET_SPINOFF_PCT.name());
  }

  // this will be resolved as i put in support for more event type processing
  @Test
  void unsupportedEventType_ROC() {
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

              firstNode.computeAcb();
              secondNode.computeAcb();
            })
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Not yet supported event type: " + ET_ROC.name());
  }

  private MarketDataProto.Instrument generateInstrument(
      double qty, double price, MarketDataProto.EventType eventType) {
    return MarketDataProto.Instrument.newBuilder()
        .setQty(qty)
        .setEventType(eventType)
        .setTicker(
            MarketDataProto.Ticker.newBuilder()
                .setName("test")
                .addData(
                    MarketDataProto.Value.newBuilder().setDate(20240911).setPrice(price).build())
                .build())
        .build();
  }
}
