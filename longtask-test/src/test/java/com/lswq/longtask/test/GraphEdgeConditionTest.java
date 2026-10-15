package com.lswq.longtask.test;

import com.lswq.longtask.api.model.GraphEdge;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** 条件边的未激活原因: 区分"键从未写入"与"值不匹配", 避免分支静默全灭. */
class GraphEdgeConditionTest {

    private final GraphEdge edge = new GraphEdge("check", "publish", "decision", "PASS");

    @Test
    void active_edge_has_no_reason() {
        assertThat(edge.unsatisfiedReason(Map.of("decision", "PASS"))).isNull();
        assertThat(new GraphEdge("a", "b").unsatisfiedReason(Map.of())).isNull();
    }

    @Test
    void missing_key_is_reported_as_never_written() {
        assertThat(edge.unsatisfiedReason(Map.of("other", "x")))
                .contains("check->publish")
                .contains("decision")
                .contains("从未被写入");
    }

    @Test
    void mismatched_value_is_reported_with_actual() {
        assertThat(edge.unsatisfiedReason(Map.of("decision", "FAIL")))
                .contains("实际值='FAIL'");
    }
}
