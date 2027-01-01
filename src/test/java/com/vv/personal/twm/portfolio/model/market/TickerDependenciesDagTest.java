package com.vv.personal.twm.portfolio.model.market;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * @author Vivek
 * @since 2026-12-29
 */
class TickerDependenciesDagTest {

  private TickerDependenciesDag dag;

  @BeforeEach
  public void setup() {
    dag = new TickerDependenciesDag();
  }

  @Test
  void dagOfSingleNodeForestsOnly() {
    dag.addSymbol("C.TO");
    dag.addSymbol("B.TO");
    dag.addSymbol("A.TO");
    dag.addSymbol("D.TO");
    dag.addSymbol("E.TO");
    dag.addSymbol("F.TO");
    dag.addSymbol("G.TO");

    List<String> order = dag.getProcessingOrder();
    assertThat(order.size()).isEqualTo(7);
    assertThat(order.get(0)).isEqualTo("A.TO");
    assertThat(order.get(1)).isEqualTo("B.TO");
    assertThat(order.get(2)).isEqualTo("C.TO");
    assertThat(order.get(3)).isEqualTo("D.TO");
    assertThat(order.get(4)).isEqualTo("E.TO");
    assertThat(order.get(5)).isEqualTo("F.TO");
    assertThat(order.get(6)).isEqualTo("G.TO");
  }

  @Test
  void dagOfNodeForests_1Level() {
    dag.addDependentOn("S.TO", "T.TO");
    dag.addDependentOn("A.TO", "P.TO");
    dag.addSymbol("Z.TO");
    dag.addSymbol("V.TO");
    dag.addSymbol("Y.TO");
    dag.addSymbol("B.TO");

    List<String> order = dag.getProcessingOrder();
    assertThat(order.size()).isEqualTo(8);
    assertThat(order.get(0)).isEqualTo("P.TO");
    assertThat(order.get(1)).isEqualTo("A.TO");
    assertThat(order.get(2)).isEqualTo("B.TO");
    assertThat(order.get(3)).isEqualTo("T.TO");
    assertThat(order.get(4)).isEqualTo("S.TO");
    assertThat(order.get(5)).isEqualTo("V.TO");
    assertThat(order.get(6)).isEqualTo("Y.TO");
    assertThat(order.get(7)).isEqualTo("Z.TO");
  }

  @Test
  void dagOfNodeForests_MultiLevel() {
    dag.addDependentOn("V.TO", "P.TO");
    dag.addDependentOn("T.TO", "S.TO");
    dag.addDependentOn("P.TO", "Z.TO");
    dag.addDependentOn("P.TO", "U.TO");
    dag.addDependentOn("U.TO", "D.TO");
    dag.addDependentOn("U.TO", "E.TO");
    dag.addSymbol("F.TO");
    dag.addSymbol("G.TO");

    List<String> order = dag.getProcessingOrder();
    assertThat(order.size()).isEqualTo(10);
    assertThat(order.get(0)).isEqualTo("D.TO");
    assertThat(order.get(1)).isEqualTo("E.TO");
    assertThat(order.get(2)).isEqualTo("F.TO");
    assertThat(order.get(3)).isEqualTo("G.TO");
    assertThat(order.get(4)).isEqualTo("Z.TO");
    assertThat(order.get(5)).isEqualTo("U.TO");
    assertThat(order.get(6)).isEqualTo("P.TO");
    assertThat(order.get(7)).isEqualTo("S.TO");
    assertThat(order.get(8)).isEqualTo("T.TO");
    assertThat(order.get(9)).isEqualTo("V.TO");
  }
}
