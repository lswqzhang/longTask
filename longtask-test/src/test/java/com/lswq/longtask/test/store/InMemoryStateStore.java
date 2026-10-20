package com.lswq.longtask.test.store;

import com.lswq.longtask.api.exception.OptimisticLockException;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.api.spi.StateStore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 内存 StateStore, 仅供测试用. 在 longtask-test 模块提供, DemoRunner 不会用到.
 *
 * <p>刻意对齐 {@code JsonFileStateStore} 的语义: 存/取都走独立副本(等价于序列化的往返),
 * 并且 {@code save(instance, expectedVersion)} 做真实的版本校验. 早先的实现直接把调用方
 * 的对象塞进 map, 于是跨线程/跨 JVM 才有的"副本 + 乐观锁"行为在集成测试里被免费得到,
 * 冲突分支与冲突后的取消回查从未被执行.</p>
 */
public class InMemoryStateStore implements StateStore {

    private final Map<String, TaskInstance> map = new ConcurrentHashMap<>();
    private final AtomicInteger conflictBudget = new AtomicInteger();

    @Override
    public void save(TaskInstance instance) {
        map.put(instance.instanceId(), copy(instance));
    }

    @Override
    public void save(TaskInstance instance, long expectedVersion) {
        TaskInstance existing = map.get(instance.instanceId());
        int armed = conflictBudget.get();
        if (armed > 0) {
            conflictBudget.decrementAndGet();
            long actual = existing == null ? expectedVersion + 1 : Math.max(existing.version(), expectedVersion + 1);
            throw new OptimisticLockException(instance.instanceId(), expectedVersion, actual);
        }
        if (existing == null) {
            // 与 JsonFileStateStore 一致: 无快照时仅 expectedVersion=0(新建实例) 合法.
            if (expectedVersion != 0L) {
                throw new OptimisticLockException(instance.instanceId(), expectedVersion, -1L);
            }
        } else if (existing.version() != expectedVersion) {
            throw new OptimisticLockException(instance.instanceId(), expectedVersion, existing.version());
        }
        map.put(instance.instanceId(), copy(instance));
    }

    @Override
    public boolean supportsVersionedSave() {
        return true;
    }

    @Override
    public Optional<TaskInstance> load(String instanceId) {
        return Optional.ofNullable(map.get(instanceId)).map(InMemoryStateStore::copy);
    }

    @Override
    public void delete(String instanceId) {
        map.remove(instanceId);
    }

    @Override
    public List<TaskInstance> listByStatus(NodeStatus status) {
        List<TaskInstance> out = new ArrayList<>();
        map.values().forEach(t -> {
            if (t.overall() == status) out.add(copy(t));
        });
        Collections.sort(out, (a, b) -> a.updatedAt().compareTo(b.updatedAt()));
        return out;
    }

    public int size() { return map.size(); }
    public void clear() { map.clear(); }

    /**
     * 测试旋钮: 让接下来 n 次带版本 save 无条件抛 {@link OptimisticLockException},
     * 用来注入"另一 JVM 抢占同一实例"的冲突. 无条件 save 不受影响 (与生产实现一致).
     */
    public void failNextSavesWithConflict(int n) {
        conflictBudget.set(Math.max(0, n));
    }

    /**
     * 独立副本. M1 起直接复用 {@link TaskInstance#copy()}: 与框架检查点落盘走同一份
     * "全量深拷贝 + 版本最后覆盖" 逻辑, setter 的 {@code touch()} 自增由 copy 内部统一处理.
     */
    private static TaskInstance copy(TaskInstance src) {
        return src.copy();
    }
}
