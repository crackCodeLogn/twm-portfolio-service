package com.vv.personal.twm.portfolio.model.market;

import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_CHILD_ACB_PCT;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_CHILD_RATIO_QTY;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_CHILD_TICKER;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_FMV_PER_CHILD;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_PARENT_ACB_PCT;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_REDUCES_PARENT_ACB;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_ROC_PER_SHARE;
import static com.vv.personal.twm.portfolio.constants.GlobalConstants.KEY_ROC_TOTAL_AMOUNT;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.vv.personal.twm.artifactory.generated.equitiesMarket.MarketDataProto;
import com.vv.personal.twm.portfolio.constants.GlobalConstants;
import com.vv.personal.twm.portfolio.util.math.DoubleMathUtil;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import lombok.*;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.builder.ToStringBuilder;
import org.apache.commons.lang3.math.NumberUtils;

/**
 * Core to the {@link DataList} - holds real / synth block data of imnt
 *
 * @author Vivek
 * @since 2024-09-11
 * @overhaul 2026-12-27
 */
@Slf4j
@Getter
@Setter
public final class DataNode {

  private final MarketDataProto.Instrument instrument;
  private final Map<
          MarketDataProto.EventType,
          Function<Map<String, Map<MarketDataProto.AccountType, DataList>>, List<Double>>>
      eventTypeOpMap;
  private DataNode next;
  private DataNode prev;
  private double runningQuantity;
  private ACB acb;
  private Optional<Double> realizedPnl;
  private Optional<Double> realizedPnlSoldQty;
  private boolean isClosingPositionNode;
  private boolean oneTimeProcessed; // helps in enforcing single time calc and not mistaken re-runs

  public DataNode(MarketDataProto.Instrument instrument) {
    this.instrument = instrument;
    this.next = null;
    this.prev = null;
    this.acb = null;
    this.runningQuantity = instrument.getQty();
    this.oneTimeProcessed = false;
    this.realizedPnl = Optional.empty();
    this.realizedPnlSoldQty = Optional.empty();
    this.isClosingPositionNode = false;

    eventTypeOpMap =
        ImmutableMap
            .<MarketDataProto.EventType,
                Function<Map<String, Map<MarketDataProto.AccountType, DataList>>, List<Double>>>
                builder()
            .put(MarketDataProto.EventType.ET_BUY, _ -> computeBuy())
            .put(MarketDataProto.EventType.ET_DERIVED_BUY, _ -> computeDerivedBuy())
            .put(MarketDataProto.EventType.ET_SELL, _ -> computeSell())
            .put(MarketDataProto.EventType.ET_ROC, _ -> computeRoc())
            .put(MarketDataProto.EventType.ET_SPLIT, _ -> computeSplit())
            .put(MarketDataProto.EventType.ET_SPINOFF_PCT, this::computeSpinOffPct)
            .put(MarketDataProto.EventType.ET_SPINOFF_FMV, this::computeSpinOffFmv)
            .build();
  }

  @Override
  public String toString() {
    return new ToStringBuilder(this)
        .append("instrument", instrument)
        .append("next", next == null ? null : Integer.toHexString(next.hashCode()))
        .append("prev", prev == null ? null : Integer.toHexString(prev.hashCode()))
        .append("runningQuantity", runningQuantity)
        .append("acb", acb)
        .toString();
  }

  /**
   * <a href="https://www.atb.com/wealth/good-advice/tax/understanding-adjusted-cost-base/">Follow
   * logic shown here</a> <br>
   * Restricted access to {@link DataList}
   */
  void computeAcb(Map<String, Map<MarketDataProto.AccountType, DataList>> marketData) {
    if (oneTimeProcessed) {
      throw new IllegalStateException("acb already been computed once, cannot process twice");
    }

    double totalAcb, acbU;
    var fn = eventTypeOpMap.get(instrument.getEventType());
    List<Double> result = fn != null ? fn.apply(marketData) : null;

    if (result == null) {
      throw new UnsupportedOperationException(
          "Action not defined for event type: "
              + instrument.getEventType()
              + " for imnt: "
              + getImntSymbol());
    }
    if (result.size() < 3) {
      throw new IllegalStateException(
          "Failed to get minimal result back for acb compute of " + getImntSymbol());
    }

    totalAcb = result.get(0);
    acbU = result.get(1);
    runningQuantity = result.get(2);

    acb = ACB.builder().totalAcb(totalAcb).acbPerUnit(acbU).build();
    if (next == null && DoubleMathUtil.eq(runningQuantity, 0.0)) {
      setClosingPositionNode(true);
      log.info(
          "Marked node for imnt {} x {} as closed on {}",
          instrument.getTicker().getSymbol(),
          instrument.getAccountType(),
          getDate());
    }
    oneTimeProcessed = true;

    /* INCORRECT LOGIC
    // cannot allow negative, but seems if 0, then tax implications become crazy - future work maybe
    // https://www.adjustedcostbase.ca/blog/can-my-adjusted-cost-base-be-negative/
    totalAcb = Math.max(totalAcb, 0);
    double acbPerShare =
        runningQuantity > 0 ? totalAcb / runningQuantity : 0.0; // looks like position closure if 0 */
  }

  private List<Double> computeSpinOffPct(
      Map<String, Map<MarketDataProto.AccountType, DataList>> marketData) {
    if (prev == null) throw new IllegalStateException("Cannot have first node as non-buy");
    if (!instrument.getMetaDataMap().containsKey(KEY_PARENT_ACB_PCT)
        || !NumberUtils.isParsable(instrument.getMetaDataMap().get(KEY_PARENT_ACB_PCT))
        || !instrument.getMetaDataMap().containsKey(KEY_CHILD_ACB_PCT)
        || !NumberUtils.isParsable(instrument.getMetaDataMap().get(KEY_CHILD_ACB_PCT))
        || !instrument.getMetaDataMap().containsKey(KEY_CHILD_RATIO_QTY)
        || !NumberUtils.isParsable(instrument.getMetaDataMap().get(KEY_CHILD_RATIO_QTY))
        || !instrument.getMetaDataMap().containsKey(KEY_CHILD_TICKER)) {
      throw new IllegalStateException(
          "Cannot process SpinOffPct with missing 4 keys in metadata map");
    }

    double parentAcbPct = Double.parseDouble(instrument.getMetaDataMap().get(KEY_PARENT_ACB_PCT));
    double childAcbPct = Double.parseDouble(instrument.getMetaDataMap().get(KEY_CHILD_ACB_PCT));
    if (DoubleMathUtil.gt(parentAcbPct + childAcbPct, 1.0)
        || DoubleMathUtil.lt(parentAcbPct, 0.0)
        || DoubleMathUtil.lt(childAcbPct, 0.0)) {
      throw new IllegalStateException(
          "Cannot process SpinOffPct with parent and child acb pct > 100.0 or individually negative");
    }

    double childRatioQty = Double.parseDouble(instrument.getMetaDataMap().get(KEY_CHILD_RATIO_QTY));
    if (DoubleMathUtil.lt(childRatioQty, 0.0) || DoubleMathUtil.gt(childRatioQty, 1.0)) {
      throw new IllegalStateException(
          "Cannot process SpinOffPct with child ratio qty being invalid");
    }

    if (DoubleMathUtil.eq(prev.getRunningQuantity(), 0.0)) {
      throw new IllegalStateException(
          "Cannot process SpinOffPct because previous block has 0 as qty");
    }

    if (DoubleMathUtil.gt(runningQuantity, 0.0)) {
      log.warn(
          "Will be ignoring the quantity [{}] present in SPINOFF_PCT corp action event for {}",
          runningQuantity,
          getImntSymbol());
    }
    if (DoubleMathUtil.gt(getImntPrice(), 0.0)) {
      log.warn(
          "Will be ignoring the price [{}] present in SPINOFF_PCT corp action event for {}",
          getImntPrice(),
          getImntSymbol());
    }

    double qty, totalAcb, acbU;
    List<Double> result = Lists.newArrayList(0.0, 0.0, 0.0);

    try {
      String childTickerSymbol = instrument.getMetaDataMap().get(KEY_CHILD_TICKER);
      // SPINOFF_PCT doesn't impact parent qty nor pnl
      qty = prev.getRunningQuantity();
      if (DoubleMathUtil.eq(qty, 0.0)) { // todo - write test
        log.warn(
            "SPINOFF_PCT action for {}x{} encountered when the previous node had a 0.0 qty, thus bypassing SPINOFF_PCT specific compute",
            getImntSymbol(),
            getAccountType());
        result.set(0, prev.getAcb().getTotalAcb());
        result.set(1, prev.getAcb().getAcbPerUnit());
        result.set(2, prev.getRunningQuantity());
        return result;
      }

      double prevAcb = prev.getAcb().getTotalAcb();
      double movedAcb = prevAcb * childAcbPct;
      double childQty = qty * childRatioQty;

      totalAcb = prevAcb - movedAcb;
      acbU = totalAcb / qty;

      // create derived child block and offer to marketData
      MarketDataProto.Instrument childImnt =
          MarketDataProto.Instrument.newBuilder()
              .setQty(childQty)
              .setTicker(
                  MarketDataProto.Ticker.newBuilder()
                      .setSymbol(childTickerSymbol)
                      .addData(
                          MarketDataProto.Value.newBuilder()
                              .setDate(getDate())
                              .setPrice(movedAcb)
                              .build())
                      .build())
              .setAccountType(instrument.getAccountType())
              .setEventType(MarketDataProto.EventType.ET_DERIVED_BUY)
              .build();

      marketData
          .compute(childTickerSymbol, (_, v) -> v == null ? new HashMap<>() : v)
          .compute(instrument.getAccountType(), (_, v) -> v == null ? new DataList() : v)
          .offerBlock(childImnt);

      result.set(0, totalAcb);
      result.set(1, acbU);
      result.set(2, qty);
      return result;
    } catch (Exception e) {
      log.error("Failed during node imnt compute acb of SPINOFF_PCT", e);
    }

    return Collections.emptyList();
  }

  private List<Double> computeSpinOffFmv(
      Map<String, Map<MarketDataProto.AccountType, DataList>> marketData) {
    if (prev == null) throw new IllegalStateException("Cannot have first node as non-buy");
    if (!instrument.getMetaDataMap().containsKey(KEY_FMV_PER_CHILD)
        || !NumberUtils.isParsable(instrument.getMetaDataMap().get(KEY_FMV_PER_CHILD))
        || !instrument.getMetaDataMap().containsKey(KEY_REDUCES_PARENT_ACB)
        || BooleanUtils.values().stream()
            .map(String::valueOf)
            .noneMatch(v -> v.equals(instrument.getMetaDataMap().get(KEY_REDUCES_PARENT_ACB)))
        || !instrument.getMetaDataMap().containsKey(KEY_CHILD_RATIO_QTY)
        || !NumberUtils.isParsable(instrument.getMetaDataMap().get(KEY_CHILD_RATIO_QTY))
        || !instrument.getMetaDataMap().containsKey(KEY_CHILD_TICKER)) {
      throw new IllegalStateException(
          "Cannot process SpinOffFmv with missing 4 keys in metadata map");
    }

    double childRatioQty = Double.parseDouble(instrument.getMetaDataMap().get(KEY_CHILD_RATIO_QTY));
    if (DoubleMathUtil.lt(childRatioQty, 0.0)) {
      throw new IllegalStateException(
          "Cannot process SpinOffFmv with child ratio qty being invalid");
    }

    if (DoubleMathUtil.eq(prev.getRunningQuantity(), 0.0)) {
      throw new IllegalStateException(
          "Cannot process SpinOffFmv because previous block has 0 as qty");
    }

    if (DoubleMathUtil.gt(runningQuantity, 0.0)) {
      log.warn(
          "Will be ignoring the quantity [{}] present in SPINOFF_FMV corp action event for {}",
          runningQuantity,
          getImntSymbol());
    }
    if (DoubleMathUtil.gt(getImntPrice(), 0.0)) {
      log.warn(
          "Will be ignoring the price [{}] present in SPINOFF_FMV corp action event for {}",
          getImntPrice(),
          getImntSymbol());
    }

    double qty, totalAcb, acbU;
    List<Double> result = Lists.newArrayList(0.0, 0.0, 0.0);

    try {
      String childTickerSymbol = instrument.getMetaDataMap().get(KEY_CHILD_TICKER);
      boolean reducesParentAcb =
          BooleanUtils.toBoolean(instrument.getMetaDataMap().get(KEY_REDUCES_PARENT_ACB));
      double fmvPerChild = Double.parseDouble(instrument.getMetaDataMap().get(KEY_FMV_PER_CHILD));
      // SPINOFF_FMV doesn't impact parent qty
      qty = prev.getRunningQuantity();
      if (DoubleMathUtil.eq(qty, 0.0)) { // todo - write test
        log.warn(
            "SPINOFF_FMV action for {}x{} encountered when the previous node had a 0.0 qty, thus bypassing SPINOFF_FMV specific compute",
            getImntSymbol(),
            getAccountType());
        result.set(0, prev.getAcb().getTotalAcb());
        result.set(1, prev.getAcb().getAcbPerUnit());
        result.set(2, prev.getRunningQuantity());
        return result;
      }

      double prevAcb = prev.getAcb().getTotalAcb();
      double childQty = qty * childRatioQty;
      double childCost = childQty * fmvPerChild;

      totalAcb = prevAcb;
      if (reducesParentAcb) {
        totalAcb -= childCost;
      }

      if (DoubleMathUtil.lt(totalAcb, 0.0)) {
        // special event, as SPINOFF_FMV caused the total acb to go negative, therefore triggering a
        // capital gain without actual selling
        realizedPnl = Optional.of(-1 * totalAcb);
        totalAcb = 0.0; // clamp
        log.info(
            "*** SPINOFF_FMV triggered a negative total ACB, therefore capital gain of {}",
            realizedPnl.get());
      }

      acbU = totalAcb / qty;

      // create derived child block and offer to marketData
      MarketDataProto.Instrument childImnt =
          MarketDataProto.Instrument.newBuilder()
              .setQty(childQty)
              .setTicker(
                  MarketDataProto.Ticker.newBuilder()
                      .setSymbol(childTickerSymbol)
                      .addData(
                          MarketDataProto.Value.newBuilder()
                              .setDate(getDate())
                              .setPrice(childCost)
                              .build())
                      .build())
              .setAccountType(instrument.getAccountType())
              .setEventType(MarketDataProto.EventType.ET_DERIVED_BUY)
              .build();

      marketData
          .compute(childTickerSymbol, (_, v) -> v == null ? new HashMap<>() : v)
          .compute(instrument.getAccountType(), (_, v) -> v == null ? new DataList() : v)
          .offerBlock(childImnt);

      result.set(0, totalAcb);
      result.set(1, acbU);
      result.set(2, qty);
      return result;
    } catch (Exception e) {
      log.error("Failed during node imnt compute acb of SPINOFF_FMV", e);
    }

    return Collections.emptyList();
  }

  private List<Double> computeRoc() {
    if (prev == null) throw new IllegalStateException("Cannot have first node as non-buy");

    double qty, totalAcb, acbU;
    List<Double> result = Lists.newArrayList(0.0, 0.0, 0.0);

    try {
      // ROC doesn't impact qty, only acb lowering, thus pick qty from prev
      if (DoubleMathUtil.gt(runningQuantity, 0.0)) {
        log.warn(
            "Will be ignoring the quantity [{}] present in ROC corp action event for {}",
            runningQuantity,
            getImntSymbol());
      }

      qty = prev.getRunningQuantity();
      if (DoubleMathUtil.eq(qty, 0.0)) { // todo - write test
        log.warn(
            "ROC action for {}x{} encountered when the previous node had a 0.0 qty, thus bypassing ROC specific compute",
            getImntSymbol(),
            getAccountType());
        result.set(0, prev.getAcb().getTotalAcb());
        result.set(1, prev.getAcb().getAcbPerUnit());
        result.set(2, prev.getRunningQuantity());
        return result;
      }

      if (DoubleMathUtil.gt(getImntPrice(), 0.0)) {
        log.warn(
            "Will be ignoring the price [{}] present in ROC corp action event for {}",
            getImntPrice(),
            getImntSymbol());
      }

      double reduction;
      if (instrument.getMetaDataMap().containsKey(KEY_ROC_TOTAL_AMOUNT)) {
        reduction =
            Double.parseDouble(
                instrument.getMetaDataMap().get(GlobalConstants.KEY_ROC_TOTAL_AMOUNT));
      } else if (instrument.getMetaDataMap().containsKey(KEY_ROC_PER_SHARE)) {
        double rocPerShare =
            Double.parseDouble(instrument.getMetaDataMap().get(GlobalConstants.KEY_ROC_PER_SHARE));
        reduction = qty * rocPerShare;
      } else {
        throw new IllegalStateException(
            "ROC corp action didn't have expected keys in metadata map");
      }
      totalAcb = prev.getAcb().getTotalAcb() - reduction;
      if (DoubleMathUtil.lt(totalAcb, 0.0)) {
        // special event, as ROC caused the total acb to go negative, therefore triggering a capital
        // gain without actual selling
        realizedPnl = Optional.of(-1 * totalAcb);
        totalAcb = 0.0; // clamp for future blocks
        log.info(
            "*** ROC triggered a negative total ACB, therefore capital gain of {}",
            realizedPnl.get());
      }
      acbU = totalAcb / qty;

      result.set(0, totalAcb);
      result.set(1, acbU);
      result.set(2, qty);
      return result;
    } catch (IllegalStateException e) {
      throw e;
    } catch (Exception e) {
      log.error("Failed during node imnt compute acb of ROC", e);
    }

    return Collections.emptyList();
  }

  private List<Double> computeSplit() {
    if (prev == null) throw new IllegalStateException("Cannot have first node as non-buy");
    if (!instrument.getMetaDataMap().containsKey(KEY_CHILD_RATIO_QTY)
        || !NumberUtils.isParsable(instrument.getMetaDataMap().get(KEY_CHILD_RATIO_QTY))) {
      throw new IllegalStateException("Cannot process Split with missing 1 key in metadata map");
    }

    double qty, totalAcb, acbU;
    List<Double> result = Lists.newArrayList(0.0, 0.0, 0.0);

    try {
      if (DoubleMathUtil.gt(runningQuantity, 0.0)) {
        log.warn(
            "Will be ignoring the quantity [{}] present in Split corp action event for {}",
            runningQuantity,
            getImntSymbol());
      }

      if (DoubleMathUtil.gt(getImntPrice(), 0.0)) {
        log.warn(
            "Will be ignoring the price [{}] present in Split corp action event for {}",
            getImntPrice(),
            getImntSymbol());
      }

      double childRatioQty =
          Double.parseDouble(instrument.getMetaDataMap().get(KEY_CHILD_RATIO_QTY));
      if (DoubleMathUtil.lte(childRatioQty, 0.0) || DoubleMathUtil.eq(childRatioQty, 1.0)) {
        throw new IllegalStateException("Cannot process Split with child ratio qty being invalid");
      }

      // Split only impacts qty, not acb
      // Split will allow a clean replication of prev block even if it was a position with 0.0 qty
      qty = prev.getRunningQuantity() * childRatioQty;
      totalAcb = prev.getAcb().getTotalAcb();
      acbU = totalAcb / qty;

      result.set(0, totalAcb);
      result.set(1, acbU);
      result.set(2, qty);
      return result;
    } catch (IllegalStateException e) {
      throw e;
    } catch (Exception e) {
      log.error("Failed during node imnt compute acb of Split", e);
    }

    return Collections.emptyList();
  }

  private List<Double> computeDerivedBuy() {
    return computeBuy();
  }

  private List<Double> computeBuy() {
    double qty = runningQuantity, totalAcb, acbU;
    List<Double> result = Lists.newArrayList(0.0, 0.0, 0.0);

    try {
      if (prev == null) { // first node
        // no short selling, so assuming first node will always have BUY|DERIVED_BUY EventType
        // this price is total buy price transaction (price per share * qty)
        totalAcb = getImntPrice();
        // BUY assumption for first node, direct use of qty > 0
        acbU = totalAcb / qty;
        // qty - unchanged
      } else {
        qty += prev.getRunningQuantity();
        totalAcb = prev.getAcb().getTotalAcb() + getImntPrice();
        acbU = totalAcb / qty;

        result.set(0, totalAcb);
        result.set(1, acbU);
        result.set(2, qty);
        return result;
      }

      result.set(0, totalAcb);
      result.set(1, acbU);
      result.set(2, qty);
      return result;
    } catch (Exception e) {
      log.error("Failed during node imnt compute acb of BUY", e);
    }
    return Collections.emptyList();
  }

  private List<Double> computeSell() {
    if (prev == null) throw new IllegalStateException("Cannot have first node as non-buy");

    double qty = runningQuantity, totalAcb, acbU;
    // had to switch to below instead of qty > prev.getRunningQuantity(), due to FPE (floating point
    // error)
    if (qty <= 0 || DoubleMathUtil.gt(qty, prev.getRunningQuantity())) {
      throw new IllegalStateException("Cannot sell negative or more shares than available");
    }

    List<Double> result = Lists.newArrayList(0.0, 0.0, 0.0);

    try {
      // IMPORTANT -- ACB/U is NOT updated on SELL, only the total ACB decreases due to qty drop
      acbU = prev.getAcb().getAcbPerUnit();

      // original pnl formula => (price-per-share - acbu) * sold-qty
      // => pps * sold-qty - acbu * sold-qty
      // => sold-price-from-txn - acbu * sold-qty
      realizedPnl = Optional.of(getImntPrice() - acbU * qty);
      realizedPnlSoldQty = Optional.of(qty);

      // handle oversell + position close, disallow short selling
      qty = Math.max(0.0, prev.getRunningQuantity() - qty);
      if (qty == 0.0) acbU = 0.0; // closing position
      totalAcb = qty * acbU; // updated r-qty, and prevents any <= 0 incorrect calc

      result.set(0, totalAcb);
      result.set(1, acbU);
      result.set(2, qty);
      return result;
    } catch (Exception e) {
      log.error("Failed during node imnt compute acb of SELL", e);
    }
    return Collections.emptyList();
  }

  /**
   * <a href="https://www.atb.com/wealth/good-advice/tax/understanding-adjusted-cost-base/">Follow
   * logic shown here</a> <br>
   * Restricted access to {@link DataList}
   */
  @Deprecated
  private void computeAcb() {
    throw new UnsupportedOperationException("This feature is no longer supported.");
    /*
    double totalAcb, acbU;
    if (prev == null) {
      // no short selling, so assuming first node will always have BUY|DERIVED_BUY EventType
      // this price is total buy price transaction (price per share * qty)
      totalAcb = instrument.getTicker().getData(0).getPrice();
      // BUY assumption for first node, direct use of qty > 0
      acbU = totalAcb / runningQuantity;

    } else { // consider event type now
      if (instrument.getEventType() == MarketDataProto.EventType.ET_BUY) {
        if (!oneTimeProcessed) {
          runningQuantity += prev.getRunningQuantity();
          oneTimeProcessed = true;
        } else {
          log.warn(
              "Not updating BUY runningQuantity for {} as it has already been processed!",
              instrument.getTicker().getSymbol());
        }

        totalAcb = prev.getAcb().getTotalAcb() + instrument.getTicker().getData(0).getPrice();
        acbU = totalAcb / runningQuantity;
      } else if (instrument.getEventType() == MarketDataProto.EventType.ET_SELL) {
        // IMPORTANT -- ACB/U is NOT updated on SELL, only the total ACB decreases due to qty drop
        acbU = prev.getAcb().getAcbPerUnit();
        // original pnl formula => (price-per-share - acbu) * sold-qty
        // => pps * sold-qty - acbu * sold-qty
        // => sold-price-from-txn - acbu * sold-qty
        pnl = Optional.of(instrument.getTicker().getData(0).getPrice() - acbU * runningQuantity);
        pnlSoldQty = Optional.of(runningQuantity);

        if (!oneTimeProcessed) {
          // handle oversell + position close, disallow short selling
          runningQuantity = Math.max(0, prev.getRunningQuantity() - runningQuantity);
          oneTimeProcessed = true;
        } else {
          log.warn(
              "Not updating SELL runningQuantity for {} as it has already been processed!",
              instrument.getTicker().getSymbol());
        }
        */
    /* INCORRECT LOGIC
    totalAcb =
        runningQuantity == 0 // indicates position closure at this point in time
            ? 0.0
            : prev.getAcb().getTotalAcb() - instrument.getTicker().getData(0).getPrice();*/
    /*
        if (runningQuantity == 0.0) acbU = 0.0; // closing position
        totalAcb = runningQuantity * acbU; // updated r-qty, and prevents any <= 0 incorrect calc
      } else {
        throw new IllegalStateException(
            "Not yet supported event type: " + instrument.getEventType());
      }
    }
    acb = ACB.builder().totalAcb(totalAcb).acbPerUnit(acbU).build();
    if (runningQuantity == 0.0 && next == null) {
      setClosingPositionNode(true);
      log.info(
          "Marked node for imnt {} x {} as closed on {}",
          getImntSymbol(),
          instrument.getAccountType(),
          getDate());
    }*/

    /* INCORRECT LOGIC
    // cannot allow negative, but seems if 0, then tax implications become crazy - future work maybe
    // https://www.adjustedcostbase.ca/blog/can-my-adjusted-cost-base-be-negative/
    totalAcb = Math.max(totalAcb, 0);
    double acbPerShare =
        runningQuantity > 0 ? totalAcb / runningQuantity : 0.0; // looks like position closure if 0 */
  }

  public Optional<String> getPricePerShare() {
    return Optional.ofNullable(instrument.getMetaDataMap().get("pricePerShare"));
  }

  public double getImntPrice() {
    return instrument.getTicker().getData(0).getPrice();
  }

  private String getImntSymbol() {
    return instrument.getTicker().getSymbol();
  }

  int getDate() {
    return instrument.getTicker().getData(0).getDate();
  }

  private MarketDataProto.AccountType getAccountType() {
    return instrument.getAccountType();
  }
}
