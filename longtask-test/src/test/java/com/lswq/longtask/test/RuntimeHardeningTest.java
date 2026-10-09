package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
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
}