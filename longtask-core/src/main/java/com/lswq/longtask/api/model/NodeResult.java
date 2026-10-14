package com.lswq.longtask.api.model;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 节点执行结果.
 *
 * @param stateUpdates  写回到共享 State 的数据
 */
public record NodeResult(Map<String, Object> stateUpdates) {

    public static NodeResult empty() {
        return new NodeResult(Collections.emptyMap());
    }

    public static NodeResult of(Map<String, Object> updates) {
        return new NodeResult(Map.copyOf(updates));
    }

    public static NodeResult success() {
        return empty();
    }

    public NodeResult {
        stateUpdates = Collections.unmodifiableMap(new LinkedHashMap<>(stateUpdates));
    }
}