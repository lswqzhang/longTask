package com.lswq.longtask.test.store;

import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.api.spi.StateStore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 内存 StateStore, 仅供测试用. 在 longtask-test 模块提供, DemoRunner 不会用到.
 */
public class InMemoryStateStore implements StateStore {

    private final Map<String, TaskInstance> map = new ConcurrentHashMap<>();

    @Override
    public void save(TaskInstance instance) {
        map.put(instance.instanceId(), instance);
    }

    @Override
    public Optional<TaskInstance> load(String instanceId) {
        return Optional.ofNullable(map.get(instanceId));
    }

    @Override
    public void delete(String instanceId) {
        map.remove(instanceId);
    }

    @Override
    public List<TaskInstance> listByStatus(NodeStatus status) {
        List<TaskInstance> out = new ArrayList<>();
        map.values().forEach(t -> {
            if (t.overall() == status) out.add(t);
        });
        Collections.sort(out, (a, b) -> a.updatedAt().compareTo(b.updatedAt()));
        return out;
    }

    public int size() { return map.size(); }
    public void clear() { map.clear(); }
}