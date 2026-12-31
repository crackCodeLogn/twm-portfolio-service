package com.vv.personal.twm.portfolio.model.market;

import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

/**
 * Hold a doubly linked list of DataNode. <br>
 * Once {@link #computeAcb(Map)} is invoked, no more blocks should be added. <br>
 * Doesn't handle:
 * <li>Short selling
 * <li>A legit sell before a buy on a given date, due to priority - todo: need to think about
 *     imposing override
 *
 * @author Vivek
 * @since 2024-09-11
 * @overhaul 2026-12-27
 */
@Slf4j
@Getter
public final class DataList {

  private DataNode head;
  private DataNode tail;
  private int blocks;
  private boolean switchOffProcessing;
  private boolean switchOffAcbCalc;
  private PriorityQueue<Block> pendingBlockQueue;

  public DataList() {
    head = null;
    tail = null;
    blocks = 0;
    switchOffProcessing = false;
    switchOffAcbCalc = false;

    // defining the comparator here is cleaner than Comparable in Block
    pendingBlockQueue =
        new PriorityQueue<>(Comparator.comparingInt(Block::date).thenComparingInt(Block::priority));
  }

  /**
   * NO ACB COMPUTE YET, thus no synth block gen for child tickers! <br>
   * Offer the blocks to the pq only. Replaces {@link #addBlock(MarketDataProto.Instrument)}, but
   * not stand-alone, the {@link #process()} needs to be invoked after all blocks have been offered.
   * <br>
   * However if {@link #switchOffProcessing} is set, block offer is rejected.
   */
  public boolean offerBlock(MarketDataProto.Instrument block) {
    if (switchOffProcessing) return false;

    DataNode dataNode = new DataNode(block);
    pendingBlockQueue.offer(
        new Block(
            dataNode.getDate(), EventTypePriority.getPriority(block.getEventType()), dataNode));
    return true;
  }

  /**
   * NO ACB COMPUTE YET, thus no synth block gen for child tickers! <br>
   * Actual method to flush the queue and create the actual links for the linked-list. <br>
   * Not to be invoked if {@link #pendingBlockQueue} is empty. <br>
   *
   * @throws IllegalStateException - if invoked on an empty pq
   * @throws UnsupportedOperationException - if the first block in the LL turns up NOT to be
   *     BUY|DERIVED_BUY
   */
  public void process() {
    if (pendingBlockQueue == null || pendingBlockQueue.isEmpty()) {
      throw new IllegalStateException("No blocks to process from the queue, illegal state");
    }

    while (!pendingBlockQueue.isEmpty()) {
      Block block = pendingBlockQueue.poll();
      DataNode dataNode = block.dataNode();
      blocks++;

      if (head == null) { // first node
        if (dataNode.getInstrument().getEventType() != MarketDataProto.EventType.ET_BUY
            && dataNode.getInstrument().getEventType()
                != MarketDataProto.EventType.ET_DERIVED_BUY) {
          throw new UnsupportedOperationException(
              "Does not allow short selling of instruments yet! First node needs to be either BUY|DERIVED_BUY. Offending imnt: "
                  + dataNode.getInstrument().getTicker().getSymbol()
                  + "x"
                  + dataNode.getInstrument().getAccountType());
        }

        head = dataNode;
        tail = dataNode;
        continue;
      }

      // pq poll is gonna remove the blocks in increasing order of date, and if same date then on
      // the event type priority. Thus, a straight forward addition to the tail should work.
      tail.setNext(dataNode);
      dataNode.setPrev(tail);
      tail = dataNode;
    }

    switchOffProcessing = true;
  }

  /** Invoke at end of construction of DataList, in order to compute ACB for all nodes of list */
  public void computeAcb(Map<String, Map<MarketDataProto.AccountType, DataList>> marketData) {
    if (switchOffAcbCalc || !switchOffProcessing) {
      throw new IllegalStateException(
          "Either acb compute is already done ["
              + switchOffAcbCalc
              + "] or processing not yet done ["
              + !switchOffProcessing
              + "], cannot continue - illegal state");
    }

    DataNode current = head;
    while (current != null) {
      current.computeAcb(marketData);
      current = current.getNext();
    }

    switchOffAcbCalc = true;
    pendingBlockQueue = null; // destroy mem ref
  }

  @Override
  public String toString() {
    return String.format(
        "DataList [head=%s, tail=%s, blocks=%s, pq_num=%d]",
        head == null ? null : Integer.toHexString(head.hashCode()),
        tail == null ? null : Integer.toHexString(tail.hashCode()),
        blocks,
        pendingBlockQueue == null ? 0 : pendingBlockQueue.size());
  }

  @Deprecated
  private boolean isCorrectPlaceForSell(
      MarketDataProto.Instrument sellInstrument, MarketDataProto.Instrument instrument) {
    return sellInstrument.getTicker().getData(0).getDate()
        > instrument.getTicker().getData(0).getDate();
  }

  @Deprecated
  public void addBlock(MarketDataProto.Instrument instrument) {
    throw new UnsupportedOperationException("This feature is no longer supported.");
    /*
    DataNode dataNode = new DataNode(instrument);
    blocks++;
    if (head == null) { // new node
      head = dataNode;
      tail = dataNode;
    } else {
      if (instrument.getEventType() == MarketDataProto.EventType.ET_BUY) {
        dataNode.setPrev(tail);
        tail.setNext(dataNode);
        tail = dataNode;
      } else if (instrument.getEventType() == MarketDataProto.EventType.ET_SELL) {
        // in case of SELL, need to find the correct place for new node according to trade date
        boolean insertedSellNode = false;
        DataNode last = tail;
        while (last != null) { // as the first node is assumed to be of BUY type, ALWAYS.
          // keep going left until a date lower than sell is found and insert after that

          if (isCorrectPlaceForSell(instrument, last.getInstrument())) {
            dataNode.setNext(last.getNext());
            dataNode.setPrev(last);
            if (last.getNext() != null) {
              last.getNext().setPrev(dataNode);
            } else {
              tail = dataNode;
            }
            last.setNext(dataNode);
            insertedSellNode = true;
            break;
          }

          last = last.getPrev();
        }

        if (!insertedSellNode) {
          throw new UnsupportedOperationException(
              "Does not allow short selling of instruments yet!");
        }
      } else {
        throw new IllegalStateException(
            "Not yet supported event type: " + instrument.getEventType());
      }
    } */

    // dataNode.computeAcb(); // removing from here due to possible middle placement of sell blocks
    // causing a lot of compute overhead
  }

  // test access only
  void display() {
    DataNode current = head;
    while (current != null) {
      log.info("{}", current);
      current = current.getNext();
    }
  }

  // test access only
  List<DataNode> getData() {
    List<DataNode> data = new ArrayList<>(blocks);
    DataNode current = head;
    while (current != null) {
      data.add(current);
      current = current.getNext();
    }
    return data;
  }

  // test access only
  void setSwitchOffProcessing(boolean switchOffProcessing) {
    this.switchOffProcessing = switchOffProcessing;
  }

  // test access only
  void setSwitchOffAcbCalc(boolean switchOffAcbCalc) {
    this.switchOffAcbCalc = switchOffAcbCalc;
  }

  // test access only
  PriorityQueue<Block> getPendingBlockQueue() {
    return pendingBlockQueue;
  }

  record Block(int date, int priority, DataNode dataNode) {}
}
