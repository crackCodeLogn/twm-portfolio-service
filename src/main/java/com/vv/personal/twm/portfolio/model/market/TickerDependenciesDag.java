package com.vv.personal.twm.portfolio.model.market;

import com.google.common.collect.Lists;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.Getter;

/**
 * @author Vivek
 * @since 2026-12-29
 */
@Getter
public final class TickerDependenciesDag {

  private final Map<String, TickerNode> symbolTickerNodeMap;

  public TickerDependenciesDag() {
    this.symbolTickerNodeMap = new HashMap<>(200);
  }

  public void addSymbol(String symbol) {
    symbolTickerNodeMap.computeIfAbsent(symbol, _ -> new TickerNode(symbol));
  }

  public void addDependentOn(String child, String dependentOn) {
    addSymbol(child);
    addSymbol(dependentOn);

    symbolTickerNodeMap.get(child).addDependentOn(dependentOn);
  }

  // todo - handle cycle and throw error if any
  public List<String> getProcessingOrder() {
    Set<String> visited = new LinkedHashSet<>(symbolTickerNodeMap.size());

    Lists.newArrayList(symbolTickerNodeMap.keySet()).stream()
        .sorted()
        .forEach(symbol -> dfs(symbol, visited));
    return visited.stream().toList(); // order maintained due to LinkedHS
  }

  private void dfs(String symbol, Set<String> visited) {
    if (visited.contains(symbol)) return;

    TickerNode node = symbolTickerNodeMap.get(symbol);
    if (node == null) return;

    if (node.getNumberOfDependents() > 0) {
      for (String dependentOn : node.getDependentOn()) {
        dfs(dependentOn, visited);
      }
    }

    // post proc
    visited.add(symbol);
  }

  @Getter
  public static final class TickerNode {
    private final String symbol;
    private Set<String> dependentOn;

    public TickerNode(String symbol) {
      this.symbol = symbol;
      this.dependentOn = null; // keeping null to reduce footprint
    }

    public void addDependentOn(String dependentTicker) {
      if (dependentOn == null) dependentOn = new HashSet<>(2);
      dependentOn.add(dependentTicker);
    }

    public int getNumberOfDependents() {
      return dependentOn == null ? 0 : dependentOn.size();
    }
  }
}
