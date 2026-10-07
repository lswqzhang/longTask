package com.lswq.longtask.api.model;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 节点执行结果.
 *
 * @param stateUpdates  写回到共享 State 的数据
 * @param skipDownstream 设为 true 时下游节点会被标 SKIPPED(用于条件路由)
 */
public record NodeResult(Map<String, Object> stateUpdates, boolean skipDownstream) {

    public static NodeResult empty() {
        return new NodeResult(Collections.emptyMap(), false);
    }

    public static NodeResult of(Map<String, Object> updates) {
        return new NodeResult(Map.copyOf(updates), false);
    }

    public static NodeResult success() {
        return empty();
    }

    public NodeResult {
        stateUpdates = Collections.unmodifiableMap(new LinkedHashMap<>(stateUpdates));
    }
}