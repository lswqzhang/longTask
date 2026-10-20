package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.api.spi.StateStore;
import com.lswq.longtask.engine.DefaultLongTaskEngine;
import com.lswq.longtask.internal.DefaultVersionResolver;
import com.lswq.longtask.parser.YamlGraphParser;
import com.lswq.longtask.test.store.InMemoryStateStore;
import com.lswq.longtask.test.store.SimpleNodeRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * M2: 检查点落盘失败语义. {@code mutateAndCheckpoint} 先改内存再落盘, checkpoint 一抛,
 * 内存已是终态、盘上停在旧态. 本测试钉住四条路径:
 * 1) 业务 FAILED 检查点写不进 → 终态由 persistFinal 兜底落盘;
 * 2) 节点成功但 SUCCESS 检查点写不进 → 判 FAILED 且 error 文案写明 persist 归因
 *    (stateUpdates 已进共享 State —— 重跑必须幂等);
 * 3) 协调线程判弃落盘写不进 → 只降级 (scheduler.persistDegraded) 不炸, 整图照常收敛;
 * 4) persistFinal 也失败 → 磁盘滞留 RUNNING、异常上抛 (文档声明的残留形态).
 */
class CheckpointFailureTest {

    /** 释放旋钮的盒子: lambda 里只读写它, 规避 effectively-final 限制. */
    private static final class Gate { volatile boolean release; }

    /** 包装 InMemoryStateStore: 命中谓词且弹药未用完的 save 抛模拟 IO 异常 (非乐观锁). */
    private static final class FlakyStore implements StateStore {
        final InMemoryStateStore delegate = new InMemoryStateStore();
        volatile Predicate<TaskInstance> failOn = t -> false;
        final AtomicInteger armed = new AtomicInteger();

        @Override
        public void save(TaskInstance instance) {
            maybeFail(instance);
            delegate.save(instance);
        }

        @Override
        public void save(TaskInstance instance, long expectedVersion) {
            maybeFail(instance);
            delegate.save(instance, expectedVersion);
        }

        private void maybeFail(TaskInstance instance) {
            if (armed.get() > 0 && failOn.test(instance)) {
                armed.decrementAndGet();
                throw new IllegalStateException("simulated persist failure");
            }
        }

        @Override
        public boolean supportsVersionedSave() { return delegate.supportsVersionedSave(); }
        @Override
        public Optional<TaskInstance> load(String id) { return delegate.load(id); }
        @Override
        public void delete(String id) { delegate.delete(id); }
        @Override
        public List<TaskInstance> listByStatus(NodeStatus status) { return delegate.listByStatus(status); }
    }

    /** T1: 业务失败的 FAILED 检查点写不进 —— persistFinal 兜底, 磁盘终态与 error 文案齐全. */
    @Test
    void failed_checkpoint_persist_error_is_recovered_by_persist_final(@TempDir Path tmp) throws Exception {
        Path yaml = writeFlow(tmp, "ckfail", "boomNode", 60_000);
        FlakyStore flaky = new FlakyStore();
        // 命中"overall 还在 RUNNING 但 a 已是 FAILED"的那一次 markFailed 检查点.
        flaky.failOn = t -> t.overall() == NodeStatus.RUNNING && t.statusOf("a") == NodeStatus.FAILED;
        flaky.armed.set(1);

        SimpleNodeRegistry registry = new SimpleNodeRegistry();
        registry.register("boomNode", (state, ctx) -> {
            throw new RuntimeException("boom-123");
        });
        registry.register("tailNode", (state, ctx) -> NodeResult.success());

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            TaskInstance result = engine(flaky, registry, exec)
                    .submit(yaml.toString(), "ckfail-1", new State());
            assertThat(result.overall()).isEqualTo(NodeStatus.FAILED);
        } finally {
            exec.shutdownNow();
        }

        TaskInstance onDisk = flaky.delegate.load("ckfail-1").orElseThrow();
        assertThat(onDisk.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(onDisk.statusOf("a")).isEqualTo(NodeStatus.FAILED);
        assertThat(onDisk.errorOf("a")).isEqualTo("RuntimeException: boom-123");
        assertThat(flaky.armed).as("恰好烧掉一次弹药").hasValue(0);
    }

    /** T2: 节点成功但 SUCCESS 检查点写不进 —— 判 FAILED, persist 归因文案, stateUpdates 已随终态落盘. */
    @Test
    void success_checkpoint_persist_error_marks_failed_with_persist_attribution(@TempDir Path tmp) throws Exception {
        Path yaml = writeFlow(tmp, "succpf", "okNode", 60_000);
        FlakyStore flaky = new FlakyStore();
        // 命中成功路径检查点: RUNNING 下 a 已是 SUCCESS.
        flaky.failOn = t -> t.overall() == NodeStatus.RUNNING && t.statusOf("a") == NodeStatus.SUCCESS;
        flaky.armed.set(1);

        SimpleNodeRegistry registry = new SimpleNodeRegistry();
        registry.register("okNode", (state, ctx) -> NodeResult.of(Map.of("k", "v")));
        registry.register("tailNode", (state, ctx) -> {
            throw new AssertionError("downstream ran after persist failure");
        });

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            TaskInstance result = engine(flaky, registry, exec)
                    .submit(yaml.toString(), "succpf-1", new State());
            assertThat(result.overall()).isEqualTo(NodeStatus.FAILED);
            assertThat(result.statusOf("a")).isEqualTo(NodeStatus.FAILED);
            assertThat(result.errorOf("a"))
                    .startsWith("CheckpointPersistException: node succeeded but checkpoint persist failed")
                    .contains("simulated persist failure");
        } finally {
            exec.shutdownNow();
        }

        TaskInstance onDisk = flaky.delegate.load("succpf-1").orElseThrow();
        assertThat(onDisk.statusOf("a")).isEqualTo(NodeStatus.FAILED);
        assertThat(onDisk.errorOf("a")).startsWith("CheckpointPersistException");
        // putAll 在落盘前已进共享 State: 键随 markFailed 检查点一起落盘 —— resume 重跑本节点
        // 会再执行一遍 putAll, 这就是"节点与 stateUpdates 必须幂等"的硬依据.
        assertThat((Object) onDisk.state().get("k")).isEqualTo("v");
        assertThat(flaky.armed).hasValue(0);
    }

    /** T3: 协调线程判弃的终态写不进 —— 只降级不炸, 整图照常收敛 (persistFinal 兜底). */
    @Test
    void coordinator_survives_persist_failure_during_timeout_abandon(@TempDir Path tmp) throws Exception {
        Path yaml = writeFlow(tmp, "coordpf", "zombieNode", 500);
        FlakyStore flaky = new FlakyStore();
        // 命中 fireNodeTimeout 判弃检查点 (overall 仍 RUNNING, a 带 TimeoutException 文案).
        flaky.failOn = t -> t.overall() == NodeStatus.RUNNING
                && String.valueOf(t.errorOf("a")).startsWith("TimeoutException");
        flaky.armed.set(1);

        Gate gate = new Gate();
        SimpleNodeRegistry registry = new SimpleNodeRegistry();
        registry.register("zombieNode", (state, ctx) -> {
            while (!gate.release) {
                // 忙等僵尸: 不响应中断, 只能被判弃.
            }
            return NodeResult.success();
        });
        registry.register("tailNode", (state, ctx) -> {
            throw new AssertionError("downstream ran after abandonment");
        });

        ExecutorService exec = Executors.newFixedThreadPool(4);
        long t0;
        TaskInstance result;
        try {
            t0 = System.nanoTime();
            result = engine(flaky, registry, exec).submit(yaml.toString(), "coordpf-1", new State());
        } finally {
            gate.release = true; // 放行僵尸, 别让线程空转到 JVM 退出
            exec.shutdownNow();
        }
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);

        assertThat(result.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(elapsedMs).as("协调线程未因落盘失败卡死").isLessThan(6000);
        TaskInstance onDisk = flaky.delegate.load("coordpf-1").orElseThrow();
        assertThat(onDisk.statusOf("a")).isEqualTo(NodeStatus.FAILED);
        assertThat(onDisk.errorOf("a")).contains("TimeoutException").contains("abandoned");
        assertThat(flaky.armed).hasValue(0);
    }

    /** T4: persistFinal 也写不进 —— 磁盘滞留 RUNNING, 异常原样上抛 (文档声明的残留形态). */
    @Test
    void persist_final_failure_leaves_disk_at_running_and_propagates(@TempDir Path tmp) throws Exception {
        Path yaml = writeFlow(tmp, "finalpf", "boomNode", 60_000);
        FlakyStore flaky = new FlakyStore();
        // 节点边界检查点 (overall==RUNNING) 全部放行, 只炸终态落盘 (overall==FAILED).
        flaky.failOn = t -> t.overall() == NodeStatus.FAILED;
        flaky.armed.set(1);

        SimpleNodeRegistry registry = new SimpleNodeRegistry();
        registry.register("boomNode", (state, ctx) -> {
            throw new RuntimeException("boom-456");
        });
        registry.register("tailNode", (state, ctx) -> NodeResult.success());

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            assertThatThrownBy(() -> engine(flaky, registry, exec)
                    .submit(yaml.toString(), "finalpf-1", new State()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("simulated persist failure");
        } finally {
            exec.shutdownNow();
        }

        TaskInstance onDisk = flaky.delegate.load("finalpf-1").orElseThrow();
        assertThat(onDisk.overall()).as("终态落不下来, 磁盘滞留 RUNNING").isEqualTo(NodeStatus.RUNNING);
        assertThat(onDisk.statusOf("a")).isEqualTo(NodeStatus.FAILED);
        assertThat(onDisk.errorOf("a")).isEqualTo("RuntimeException: boom-456");
    }

    private DefaultLongTaskEngine engine(FlakyStore flaky, SimpleNodeRegistry registry, ExecutorService exec) {
        return new DefaultLongTaskEngine(flaky, registry, new DefaultVersionResolver(), exec, 4,
                new YamlGraphParser());
    }

    private Path writeFlow(Path tmp, String graphId, String nodeType, long timeoutMs) throws Exception {
        Path yaml = tmp.resolve(graphId + ".yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: %s
            entry: a
            nodes:
              - { id: a, type: %s, timeout: %d }
              - { id: b, type: tailNode }
            edges:
              - { from: a, to: b }
            """.formatted(graphId, nodeType, timeoutMs));
        return yaml;
    }
}
