package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.SemVer;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * M1: 临界区与写序. {@code mutateAndCheckpoint} 三段式 —— monitor 内 mutation + 拷贝快照,
 * 释放 monitor 后在实例 ioMutex 下落盘. 本测试钉住三条不变量:
 * 1) 检查点 IO 阻塞期间, 其他线程的状态跃迁不被实例 monitor 卡住 (行为差异直接证据);
 * 2) 回调收到的是隔离的快照副本; "版本 ≤ 已落基线"的过期快照被跳过、不写盘 (防版本倒退);
 * 3) 并发检查点经 ioMutex 串行后, store 收到的快照版本严格递增、终态正确.
 */
class M1IoDecouplingTest {

    /** T1: IO 在途时 monitor 已释放 —— 跃迁毫秒级返回; 旧实现里这里会卡到 latch 释放. */
    @Test
    void mutations_proceed_while_checkpoint_io_blocks() throws Exception {
        TaskInstance instance = new TaskInstance("m1-1", "g", new SemVer(1, 0, 0), "hash");
        instance.setNodeStatus("a", NodeStatus.PENDING);
        instance.setNodeStatus("b", NodeStatus.PENDING);

        CountDownLatch inIo = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<TaskInstance> snapshotRef = new AtomicReference<>();
        Thread writer = new Thread(() -> instance.mutateAndCheckpoint(
                () -> instance.setNodeStatus("a", NodeStatus.RUNNING),
                snapshot -> {
                    snapshotRef.set(snapshot);
                    inIo.countDown();
                    try {
                        release.await(5, TimeUnit.SECONDS); // 模拟慢盘: 占住 ioMutex, 不应占 monitor
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
        writer.start();
        assertThat(inIo.await(2, TimeUnit.SECONDS)).as("writer 已进入检查点 IO 段").isTrue();

        long t0 = System.nanoTime();
        instance.setNodeStatus("b", NodeStatus.RUNNING); // 旧代码: 被 monitor 卡到 release 之后
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        assertThat(elapsedMs).as("IO 在途时跃迁不得被阻塞").isLessThan(500);

        // 回调收到的是快照副本: 内容截至拷贝时刻, 不被拷贝之后的 mutation 影响.
        TaskInstance snapshot = snapshotRef.get();
        assertThat(snapshot).isNotNull();
        assertThat(snapshot).isNotSameAs(instance);
        assertThat(snapshot.statusOf("a")).isEqualTo(NodeStatus.RUNNING);
        assertThat(snapshot.statusOf("b")).isEqualTo(NodeStatus.PENDING);
        assertThat(instance.statusOf("b")).isEqualTo(NodeStatus.RUNNING);

        release.countDown();
        writer.join(2000);
    }

    /** T2: 过期快照跳过 —— mutation 照常生效, 但版本 ≤ 基线的快照不触发落盘 (防版本倒退覆盖). */
    @Test
    void stale_snapshot_is_skipped_without_writing() {
        TaskInstance instance = new TaskInstance("m1-2", "g", new SemVer(1, 0, 0), "hash");
        AtomicInteger checkpointCalls = new AtomicInteger();

        instance.mutateAndCheckpoint(
                () -> instance.setNodeStatus("a", NodeStatus.RUNNING),
                snapshot -> checkpointCalls.incrementAndGet());
        assertThat(checkpointCalls).hasValue(1);
        long versionAfterRealSave = instance.version();
        instance.setLoadedVersion(versionAfterRealSave); // 模拟刚落盘 (persistCheckpoint 同款动作)

        // 合成"另一路写者已把基线推进到更新版本"的状态: 本线程随后拷贝的快照是过期副本.
        instance.setLoadedVersion(versionAfterRealSave + 10);
        instance.mutateAndCheckpoint(
                () -> instance.setNodeStatus("a", NodeStatus.SUCCESS),
                snapshot -> checkpointCalls.incrementAndGet());

        assertThat(checkpointCalls).as("过期快照不得触发落盘").hasValue(1);
        assertThat(instance.statusOf("a")).as("跳过落盘不影响 mutation 本身").isEqualTo(NodeStatus.SUCCESS);
    }

    /** T3: 引擎级写序 —— 抖动 store 下多节点并发检查点, store 收到的版本序列严格递增. */
    @Test
    void engine_checkpoints_land_in_strictly_increasing_version_order(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("order.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: order
            entry: a
            nodes:
              - { id: a, type: jitterNode }
              - { id: b, type: jitterNode }
              - { id: c, type: joinNode }
            edges:
              - { from: a, to: c }
              - { from: b, to: c }
            """);

        RecordingStore recording = new RecordingStore();
        SimpleNodeRegistry registry = new SimpleNodeRegistry();
        AtomicInteger runs = new AtomicInteger();
        registry.register("jitterNode", (state, ctx) -> {
            runs.incrementAndGet();
            Thread.sleep(5);
            return NodeResult.of(java.util.Map.of("via", ctx.nodeId()));
        });
        registry.register("joinNode", (state, ctx) -> NodeResult.success());

        ExecutorService exec = Executors.newFixedThreadPool(4);
        DefaultLongTaskEngine engine = new DefaultLongTaskEngine(recording, registry,
                new DefaultVersionResolver(), exec, 4, new YamlGraphParser());
        try {
            TaskInstance result = engine.submit(yaml.toString(), "order-1", new State());
            assertThat(result.overall()).isEqualTo(NodeStatus.SUCCESS);
        } finally {
            exec.shutdownNow();
        }

        assertThat(runs).hasValue(2);
        synchronized (recording.savedVersions) {
            List<Long> versions = recording.savedVersions;
            assertThat(versions).isNotEmpty();
            for (int i = 1; i < versions.size(); i++) {
                assertThat(versions.get(i)).as("第 %d 次落盘的快照版本必须严格大于上一次", i)
                        .isGreaterThan(versions.get(i - 1));
            }
        }
        TaskInstance onDisk = recording.load("order-1").orElseThrow();
        assertThat(onDisk.statusOf("c")).isEqualTo(NodeStatus.SUCCESS);
    }

    /** 记录每次带版本 save 收到的快照版本, 并用微抖动放大并发交错面. */
    private static final class RecordingStore implements StateStore {
        final InMemoryStateStore delegate = new InMemoryStateStore();
        final List<Long> savedVersions = new ArrayList<>();

        @Override
        public void save(TaskInstance instance, long expectedVersion) {
            jitter();
            synchronized (savedVersions) {
                savedVersions.add(instance.version());
            }
            delegate.save(instance, expectedVersion);
        }

        @Override
        public void save(TaskInstance instance) {
            jitter();
            delegate.save(instance);
        }

        private static void jitter() {
            try {
                Thread.sleep(java.util.concurrent.ThreadLocalRandom.current().nextInt(0, 4));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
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
}
