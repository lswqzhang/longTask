package com.lswq.longtask.api.model;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 节点间共享的可变状态. 内部使用 ConcurrentHashMap, 支持多 worker 并发写.
 */
public final class State {

    private final Map<String, Object> data = new ConcurrentHashMap<>();

    public State() {}

    public State(Map<String, Object> initial) {
        if (initial != null) data.putAll(initial);
    }

    @SuppressWarnings("unchecked")
    public <T> T get(String key) {
        return (T) data.get(key);
    }

    public State put(String key, Object value) {
        data.put(key, value);
        return this;
    }

    public State putAll(Map<String, Object> values) {
        data.putAll(values);
        return this;
    }

    public boolean contains(String key) {
        return data.containsKey(key);
    }

    public Set<String> keys() {
        return Collections.unmodifiableSet(data.keySet());
    }

    /** 当前状态快照(不可变). */
    public Map<String, Object> snapshot() {
        return Collections.unmodifiableMap(new java.util.LinkedHashMap<>(data));
    }

    @Override
    public String toString() {
        return "State" + data;
    }
}