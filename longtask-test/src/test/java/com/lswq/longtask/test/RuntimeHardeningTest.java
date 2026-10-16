package com.lswq.longtask.test;

import com.lswq.longtask.api.exception.IncompatibleGraphVersionException;
import com.lswq.longtask.api.exception.OptimisticLockException;
import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.SemVer;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.scheduler.CancellationRegistry;
import com.lswq.longtask.scheduler.NodeContext;
import com.lswq.longtask.scheduler.NodeExecutor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RuntimeHardeningTest extends BaseEngineTest {

    @Test
    void retry_resets_target_and_transitive_downstream(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("flow.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: retry-downstream
            entry: a
            nodes:
              - { id: a, type: aNode }
              - { id: b, type: bNode }
              - { id: c, type: cNode }
            edges:
              - { from: a, to: b }
              - { from: b, to: c }
            """);
        registry.register("aNode", (state, ctx) -> NodeResult.success());
        AtomicInteger b = new AtomicInteger();
        registry.register("bNode", (state, ctx) -> {
            b.incrementAndGet();
            return NodeResult.success();
        });
        registry.register("cNode", (state, ctx) -> NodeResult.success());

        TaskInstance first = engine.submit(yaml.toString(), "retry-down-1", new State());
        assertThat(first.overall()).isEqualTo(NodeStatus.SUCCESS);
        TaskInstance saved = store.load("retry-down-1").orElseThrow();
        saved.setNodeStatus("b", NodeStatus.FAILED);
        saved.setNodeStatus("c", NodeStatus.FAILED);
        store.save(saved);

        engine.retry("retry-down-1", "b");
        assertThat(b).hasValue(2);
        assertThat(engine.status("retry-down-1").statusOf("c")).isEqualTo(NodeStatus.SUCCESS);
    }

    @Test
    void conditional_edge_activates_only_matching_branch(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("flow.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: conditional
            entry: route
            nodes:
              - { id: route, type: routeNode }
              - { id: pass, type: passNode }
              - { id: fail, type: failNode }
            edges:
              - { from: route, to: pass, condition: { stateKey: result, equals: PASS } }
              - { from: route, to: fail, condition: { stateKey: result, equals: FAIL } }
            """);
        registry.register("routeNode", (state, ctx) -> NodeResult.of(Map.of("result", "PASS")));
        registry.register("passNode", (state, ctx) -> NodeResult.success());
        registry.register("failNode", (state, ctx) -> { throw new AssertionError("inactive branch ran"); });

        TaskInstance result = engine.submit(yaml.toString(), "conditional-1", new State());
        assertThat(result.statusOf("pass")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(result.statusOf("fail")).isEqualTo(NodeStatus.SKIPPED);
    }

    @Test
    void parallel_checkpoints_remain_valid_and_retry_attempts_are_visible(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("parallel.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: parallel-checkpoint
            entry: a
            nodes:
              - { id: a, type: parallelA }
              - { id: b, type: parallelB }
              - { id: c, type: parallelC }
              - { id: d, type: parallelD }
            edges:
              - { from: a, to: b }
              - { from: a, to: c }
              - { from: b, to: d }
              - { from: c, to: d }
            """);
        CountDownLatch start = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        registry.register("parallelA", (state, ctx) -> NodeResult.success());
        registry.register("parallelB", (state, ctx) -> {
            start.countDown();
            assertThat(start.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(release.await(2, TimeUnit.SECONDS)).isTrue();
            return NodeResult.success();
        });
        registry.register("parallelC", (state, ctx) -> {
            start.countDown();
            assertThat(start.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(release.await(2, TimeUnit.SECONDS)).isTrue();
            return NodeResult.success();
        });
        registry.register("parallelD", (state, ctx) -> NodeResult.success());

        var future = engine.submitAsync(yaml.toString(), "parallel-checkpoint-1", new State());
        assertThat(start.await(2, TimeUnit.SECONDS)).isTrue();
        release.countDown();

        assertThat(future.get(5, TimeUnit.SECONDS).overall()).isEqualTo(NodeStatus.SUCCESS);
        TaskInstance saved = store.load("parallel-checkpoint-1").orElseThrow();
        assertThat(saved.statusOf("b")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(saved.statusOf("c")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(saved.attemptsOf("b")).isEqualTo(1);
    }

    @Test
    void resume_rejects_same_version_with_changed_yaml(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("hash.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: hash-check
            entry: a
            nodes:
              - { id: a, type: hashNode }
            """);
        registry.register("hashNode", (state, ctx) -> NodeResult.success());
        engine.submit(yaml.toString(), "hash-check-1", new State());

        Files.writeString(yaml, Files.readString(yaml).replace("hashNode", "hashNodeChanged"));
        assertThatThrownBy(() -> engine.resume("hash-check-1"))
                .hasMessageContaining("Graph YAML hash mismatch");
    }

    @Test
    void resume_recoversRunningNodeAsPending(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("recover.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: recover-running
            entry: a
            nodes:
              - { id: a, type: recoverNode }
              - { id: b, type: recoverNode }
            edges:
              - { from: a, to: b }
            """);
        AtomicInteger executions = new AtomicInteger();
        registry.register("recoverNode", (state, ctx) -> {
            executions.incrementAndGet();
            return NodeResult.success();
        });
        engine.submit(yaml.toString(), "recover-running-1", new State());
        TaskInstance saved = store.load("recover-running-1").orElseThrow();
        saved.setNodeStatus("a", NodeStatus.RUNNING);
        saved.setNodeStatus("b", NodeStatus.PENDING);
        saved.setOverall(NodeStatus.FAILED);
        store.save(saved);

        TaskInstance resumed = engine.resume("recover-running-1");

        assertThat(resumed.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(resumed.statusOf("a")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(executions).hasValue(4);
    }

    @Test
    void cancellation_stops_at_node_safety_checkpoint(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("cancel.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: cooperative-cancel
            entry: a
            nodes:
              - { id: a, type: cancelNode }
              - { id: b, type: neverNode }
            edges:
              - { from: a, to: b }
            """);
        CountDownLatch entered = new CountDownLatch(1);
        registry.register("cancelNode", (state, ctx) -> {
            entered.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!ctx.cancellationRequested() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            if (!ctx.cancellationRequested()) throw new AssertionError("cancel signal was not observed");
            return NodeResult.success();
        });
        registry.register("neverNode", (state, ctx) -> {
            throw new AssertionError("downstream ran after cancellation");
        });

        var future = engine.submitAsync(yaml.toString(), "cancel-1", new State());
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        engine.cancel("cancel-1");
        TaskInstance result = future.get(5, TimeUnit.SECONDS);

        assertThat(result.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(result.statusOf("b")).isEqualTo(NodeStatus.SKIPPED);
        assertThat(result.errorOf("__cancel__")).isEqualTo("cancelled by user");
    }

    @Test
    void cancel_on_idle_instance_leaves_no_cancellation_registry_entry() {
        // 实例只存在于 store 中, 本 JVM 并未执行它. 取消只能写标记; 若顺手往静态表注册探测,
        // 条目永远等不到 DagScheduler 的 clear, 静态表随取消次数无界增长.
        store.save(new TaskInstance("idle-cancel-1", "idle-flow", SemVer.parse("1.0.0"), "hash"));

        TaskInstance cancelled = engine.cancel("idle-cancel-1");

        assertThat(cancelled.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(cancelled.errorOf("__cancel__")).isEqualTo("cancelled by user");
        assertThat(CancellationRegistry.isCancelled("idle-cancel-1")).isFalse();
    }

    @Test
    void node_throwing_error_is_recorded_and_stops_the_graph(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("fatal.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: fatal-error
            entry: boom
            nodes:
              - { id: boom, type: boomNode }
              - { id: after, type: afterNode }
            edges:
              - { from: boom, to: after }
            """);
        registry.register("boomNode", (state, ctx) -> {
            throw new NoClassDefFoundError("com/lswq/missing/Klass");
        });
        registry.register("afterNode", (state, ctx) -> {
            throw new AssertionError("downstream ran after Error");
        });

        TaskInstance result = engine.submit(yaml.toString(), "fatal-error-1", new State());

        assertThat(result.overall()).isEqualTo(NodeStatus.FAILED);
        // 修复前 Error 穿过 worker 的 Future 被丢弃: 节点停在 RUNNING, 错误信息为空.
        assertThat(result.statusOf("boom")).isEqualTo(NodeStatus.FAILED);
        assertThat(result.errorOf("boom")).contains("NoClassDefFoundError").contains("com/lswq/missing/Klass");
        assertThat(result.statusOf("after")).isEqualTo(NodeStatus.SKIPPED);
    }

    @Test
    void engine_propagates_typed_exceptions_without_wrapping(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("typed.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: typed-error
            entry: a
            nodes:
              - { id: a, type: typedNode }
            """);
        registry.register("typedNode", (state, ctx) -> NodeResult.success());
        engine.submit(yaml.toString(), "typed-error-1", new State());

        // 调用方需要按异常类型分支, 而不是拆 RuntimeException 的 cause.
        Files.writeString(yaml, Files.readString(yaml).replace("1.0.0", "2.0.0"));
        assertThatThrownBy(() -> engine.submit(yaml.toString(), "typed-error-1", new State()))
                .isInstanceOf(IncompatibleGraphVersionException.class)
                .hasMessageContaining("stored=1.0.0, current=2.0.0");

        Files.writeString(yaml, Files.readString(yaml).replace("2.0.0", "1.0.0").replace("typedNode", "typedNodeV2"));
        registry.register("typedNodeV2", (state, ctx) -> NodeResult.success());
        assertThatThrownBy(() -> engine.resume("typed-error-1"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Graph YAML hash mismatch");
    }

    @Test
    void conflict_without_cancel_marker_propagates_as_optimistic_lock(@TempDir Path tmp) throws Exception {
        Path yaml = writeChainFlow(tmp, "conflict-plain");
        registry.register("conflictNode", (state, ctx) -> NodeResult.success());
        // 模拟另一 JVM 抢先推进版本: 框架不得把它转成取消或静默吞掉.
        store.failNextSavesWithConflict(1);

        assertThatThrownBy(() -> engine.submit(yaml.toString(), "conflict-plain-1", new State()))
                .isInstanceOf(OptimisticLockException.class)
                .hasMessageContaining("instanceId=conflict-plain-1");
    }

    @Test
    void terminal_checkpoint_conflict_replay_is_bounded(@TempDir Path tmp) throws Exception {
        Path yaml = writeChainFlow(tmp, "conflict-budget");
        AtomicInteger runs = new AtomicInteger();
        registry.register("conflictNode", (state, ctx) -> {
            runs.incrementAndGet();
            // 节点收尾后所有落盘都撞锁: 终态重放必须有预算上限, 不能无限重试拖住调用方.
            store.failNextSavesWithConflict(50);
            return NodeResult.success();
        });

        assertThatThrownBy(() -> engine.submit(yaml.toString(), "conflict-budget-1", new State()))
                .isInstanceOf(OptimisticLockException.class)
                .hasMessageContaining("instanceId=conflict-budget-1");
        assertThat(runs).hasValue(1);
    }

    @Test
    void cancel_during_conflicting_run_still_persists_terminal_state(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("cancel-conflict.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: cancel-conflict
            entry: a
            nodes:
              - { id: a, type: parkNode }
              - { id: b, type: neverNode }
            edges:
              - { from: a, to: b }
            """);
        CountDownLatch entered = new CountDownLatch(1);
        registry.register("parkNode", (state, ctx) -> {
            entered.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!ctx.cancellationRequested() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            if (!ctx.cancellationRequested()) throw new AssertionError("cancel signal was not observed");
            // 取消写与节点收尾落盘争抢版本, 制造真实的乐观锁冲突 (预算小于重放上限).
            store.failNextSavesWithConflict(2);
            return NodeResult.success();
        });
        registry.register("neverNode", (state, ctx) -> {
            throw new AssertionError("downstream ran after cancellation");
        });

        var future = engine.submitAsync(yaml.toString(), "cancel-conflict-1", new State());
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        engine.cancel("cancel-conflict-1");
        TaskInstance result = future.get(5, TimeUnit.SECONDS);

        assertThat(result.overall()).isEqualTo(NodeStatus.FAILED);
        TaskInstance onDisk = store.load("cancel-conflict-1").orElseThrow();
        assertThat(onDisk.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(onDisk.errorOf("__cancel__")).isEqualTo("cancelled by user");
        assertThat(onDisk.nodeStatusMap().values()).doesNotContain(NodeStatus.RUNNING);
    }

    private Path writeChainFlow(Path tmp, String graphId) throws Exception {
        Path yaml = tmp.resolve(graphId + ".yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: %s
            entry: a
            nodes:
              - { id: a, type: conflictNode }
              - { id: b, type: conflictNode }
            edges:
              - { from: a, to: b }
            """.formatted(graphId));
        return yaml;
    }
}