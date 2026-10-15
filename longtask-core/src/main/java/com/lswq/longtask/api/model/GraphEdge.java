package com.lswq.longtask.api.model;

import java.util.Map;

/**
 * 有向边: from -> to.
 *
 * @param from 起始节点
 * @param to 目标节点
 * @param whenStateKey 可选状态键；非空时仅当共享状态中的值等于 {@code whenStateEquals} 才激活
 * @param whenStateEquals 条件状态值；{@code whenStateKey} 为空时忽略
 */
public record GraphEdge(String from, String to, String whenStateKey, String whenStateEquals) {
    public GraphEdge {
        if (from == null || from.isBlank()) {
            throw new IllegalArgumentException("edge.from is required");
        }
        if (to == null || to.isBlank()) {
            throw new IllegalArgumentException("edge.to is required");
        }
        if ((whenStateKey == null) != (whenStateEquals == null)) {
            throw new IllegalArgumentException("edge condition requires both whenStateKey and whenStateEquals");
        }
    }

    public GraphEdge(String from, String to) {
        this(from, to, null, null);
    }

    public boolean isActive(Map<String, Object> state) {
        return whenStateKey == null || whenStateEquals.equals(String.valueOf(state.get(whenStateKey)));
    }

    /**
     * 条件未满足时的人类可读原因; 无条件边或已激活的边返回 {@code null}.
     * 区分"键从未被写入"与"值不匹配", 前者通常是上游节点忘了产出决策键, 会让分支静默全灭.
     */
    public String unsatisfiedReason(Map<String, Object> state) {
        if (whenStateKey == null || isActive(state)) return null;
        if (!state.containsKey(whenStateKey)) {
            return from + "->" + to + " 要求 state[" + whenStateKey + "]='" + whenStateEquals
                    + "', 但该键从未被写入";
        }
        return from + "->" + to + " 要求 state[" + whenStateKey + "]='" + whenStateEquals
                + "', 实际值='" + state.get(whenStateKey) + "'";
    }
}