package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.api.spi.StateStore;
import com.lswq.longtask.engine.DefaultLongTaskEngine;
import com.lswq.longtask.internal.DefaultVersionResolver;
import com.lswq.longtask.parser.YamlGraphParser;
import com.lswq.longtask.test.store.InMemoryStateStore;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** 注入自定义 StateStore(SPI 可替换) -> 框架应当用我们的 InMemoryStateStore. */
class CustomStateStoreTest extends BaseEngineTest {

    @Test
    void engine_uses_injected_state_store() {
        State init = new State().put("inputPath", "/tmp/a.pptx");
        TaskInstance ti = engine.submit(flowYamlPath(), "store-1", init);
        assertThat(ti.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(store.size()).isEqualTo(1);
        // 默认 JsonFileStateStore 没有被实例化, 我们的 store 应当持有最新状态
        assertThat(store.load("store-1")).isPresent();
        assertThat(store.load("store-1").get().statusOf("html")).isEqualTo(NodeStatus.SUCCESS);
    }

    /** M4: 框架全部写路径走带版本 save —— 无条件 save 一次都不被调用, 且乐观锁链严丝合缝
     *  (首笔 expectedVersion=0 建实例; 此后每笔的期望版本恰等于上一笔实际落盘版本)。
     *  带版本 save 已是抽象方法, "忘覆盖"在编译期即被拦下; 本例钉运行期链的连续性。 */
    @Test
    void every_framework_write_goes_through_versioned_save_with_intact_chain() {
        ChainStore chain = new ChainStore();
        var exec = Executors.newFixedThreadPool(4);
        var ownEngine = new DefaultLongTaskEngine(chain, registry,
                new DefaultVersionResolver(), exec, 4, new YamlGraphParser());
        try {
            TaskInstance result = ownEngine.submit(flowYamlPath(), "store-chain-1", new State());
            assertThat(result.overall()).isEqualTo(NodeStatus.SUCCESS);
        } finally {
            exec.shutdownNow();
        }

        assertThat(chain.unversionedWrites)
                .as("框架不得经过无条件 upsert 原语写盘 (M4 契约)")
                .hasValue(0);
        assertThat(chain.saves).isNotEmpty();
        assertThat(chain.saves.get(0).expectedVersion())
                .as("首笔写入是新建实例: expectedVersion 必须为 0")
                .isZero();
        for (int i = 1; i < chain.saves.size(); i++) {
            assertThat(chain.saves.get(i).expectedVersion())
                    .as("第 %d 笔的期望版本应恰等于上一笔落盘版本 (基线只跟随成功落盘)", i)
                    .isEqualTo(chain.saves.get(i - 1).writtenVersion());
            assertThat(chain.saves.get(i).writtenVersion())
                    .as("第 %d 笔落盘版本严格递增 (touch 单调)", i)
                    .isGreaterThan(chain.saves.get(i - 1).writtenVersion());
        }
    }

    /** M4/H2 降级形态对照: 声明 supportsVersionedSave=false 的 store 上, 单 JVM 调度照常收敛
     *  (认领必然成功、无任何拒写), 失掉的只是跨 JVM 防御 —— 钉住"退化可见但不破坏单机语义"。 */
    @Test
    void versionless_store_still_runs_single_jvm_graph() {
        VersionlessClone clone = new VersionlessClone();
        var exec = Executors.newFixedThreadPool(4);
        var ownEngine = new DefaultLongTaskEngine(clone, registry,
                new DefaultVersionResolver(), exec, 4, new YamlGraphParser());
        try {
            TaskInstance result = ownEngine.submit(flowYamlPath(), "store-lie-1", new State());
            assertThat(result.overall()).isEqualTo(NodeStatus.SUCCESS);
        } finally {
            exec.shutdownNow();
        }
        assertThat(clone.unversionedDelegated).hasValueGreaterThan(0);
    }

    private record Save(long expectedVersion, long writtenVersion) {}

    /** 记录 (expectedVersion, 落盘版本) 序列; 无条件写单独计数. 底层委托做真实版本校验的 InMemoryStateStore. */
    private static final class ChainStore implements StateStore {
        final InMemoryStateStore delegate = new InMemoryStateStore();
        final List<Save> saves = new ArrayList<>();
        final AtomicInteger unversionedWrites = new AtomicInteger();

        @Override
        public synchronized void save(TaskInstance instance, long expectedVersion) {
            delegate.save(instance, expectedVersion); // 链断了这里就会抛 OLE, 测试直接红
            saves.add(new Save(expectedVersion, instance.version()));
        }

        @Override
        public void save(TaskInstance instance) {
            unversionedWrites.incrementAndGet();
            delegate.save(instance);
        }

        @Override
        public boolean supportsVersionedSave() { return true; }
        @Override
        public Optional<TaskInstance> load(String id) { return delegate.load(id); }
        @Override
        public void delete(String id) { delegate.delete(id); }
        @Override
        public List<TaskInstance> listByStatus(NodeStatus status) { return delegate.listByStatus(status); }
    }

    /** 谎报型 store: 带版本方法忽略 expectedVersion、无条件覆盖, supportsVersionedSave=false. */
    private static final class VersionlessClone implements StateStore {
        final InMemoryStateStore delegate = new InMemoryStateStore();
        final AtomicInteger unversionedDelegated = new AtomicInteger();

        @Override
        public void save(TaskInstance instance, long expectedVersion) {
            unversionedDelegated.incrementAndGet();
            delegate.save(instance); // 故意绕开版本校验 —— 这就是 H2 WARN 要拦的形态
        }

        @Override
        public void save(TaskInstance instance) { delegate.save(instance); }

        @Override
        public boolean supportsVersionedSave() { return false; }
        @Override
        public Optional<TaskInstance> load(String id) { return delegate.load(id); }
        @Override
        public void delete(String id) { delegate.delete(id); }
        @Override
        public List<TaskInstance> listByStatus(NodeStatus status) { return delegate.listByStatus(status); }
    }
}