package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.ReservedKeys;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * SKIPPED 溯源与 resume 复位: 只有"因上游失败/中止而从未执行"的节点会被复位重跑,
 * 条件边剪枝产生的 SKIPPED 必须保持原样.
 */
class SkippedProvenanceTest extends BaseEngineTest {

    @Test
    void retry_of_failed_node_reruns_unrelated_skipped_sibling(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("sibling.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: skipped-sibling
            entry: root
            nodes:
              - { id: root, type: okNode }
              - { id: bad, type: badNode }
              - { id: slow, type: slowNode }
              - { id: tail, type: tailNode }
            edges:
              - { from: root, to: bad }
              - { from: root, to: slow }
              - { from: slow, to: tail }
            """);
        AtomicInteger tailRuns = new AtomicInteger();
        AtomicInteger badRuns = new AtomicInteger();
        CountDownLatch slowEntered = new CountDownLatch(1);
        CountDownLatch slowRelease = new CountDownLatch(1);
        registry.register("okNode", (state, ctx) -> NodeResult.success());
        registry.register("badNode", (state, ctx) -> {
            badRuns.incrementAndGet();
            throw new IllegalStateException("boom-" + badRuns.get());
        });
        // slow 卡到 bad 已落终态才返回: 协调线程此后不再派发, tail 保证停在 PENDING.
        registry.register("slowNode", (state, ctx) -> {
            slowEntered.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (System.nanoTime() < deadline
                    && engine.status("skipped-sibling-1").statusOf("bad") != NodeStatus.FAILED) {
                Thread.sleep(10);
            }
            assertThat(slowRelease.await(3, TimeUnit.SECONDS)).isTrue();
            return NodeResult.success();
        });
        registry.register("tailNode", (state, ctx) -> {
            tailRuns.incrementAndGet();
            return NodeResult.success();
        });

        var future = engine.submitAsync(yaml.toString(), "skipped-sibling-1", new State());
        assertThat(slowEntered.await(2, TimeUnit.SECONDS)).isTrue();
        slowRelease.countDown();

        TaskInstance first = future.get(5, TimeUnit.SECONDS);
        assertThat(first.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(first.statusOf("tail")).isEqualTo(NodeStatus.SKIPPED);
        assertThat(first.errorOf("tail")).startsWith(ReservedKeys.SKIPPED_BY_FAILURE);

        // 标记必须落盘, 否则换 JVM 接管时无法区分"未跑"与"剪枝".
        TaskInstance onDisk = store.load("skipped-sibling-1").orElseThrow();
        assertThat(onDisk.errorOf("tail"))
                .startsWith(ReservedKeys.SKIPPED_BY_FAILURE)
                .contains("bad");

        // 修好业务后重试失败节点: tail 不在 bad 的下游闭包里, 只有靠标记才能被复位.
        registry.register("badNode", (state, ctx) -> NodeResult.success());
        TaskInstance retried = engine.retry("skipped-sibling-1", "bad");

        assertThat(retried.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(retried.statusOf("tail")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(tailRuns).hasValue(1);
        assertThat(retried.errorOf("tail")).isNull();
    }

    @Test
    void resume_keeps_condition_pruned_node_skipped(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("prune.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: pruned-branch
            entry: route
            nodes:
              - { id: route, type: routeNode }
              - { id: pass, type: passNode }
              - { id: reject, type: rejectNode }
            edges:
              - { from: route, to: pass, condition: { stateKey: verdict, equals: GO } }
              - { from: route, to: reject, condition: { stateKey: verdict, equals: NO } }
            """);
        AtomicInteger rejectRuns = new AtomicInteger();
        registry.register("routeNode", (state, ctx) -> NodeResult.of(Map.of("verdict", "GO")));
        registry.register("passNode", (state, ctx) -> NodeResult.success());
        registry.register("rejectNode", (state, ctx) -> {
            rejectRuns.incrementAndGet();
            return NodeResult.success();
        });

        TaskInstance first = engine.submit(yaml.toString(), "pruned-branch-1", new State());
        assertThat(first.statusOf("reject")).isEqualTo(NodeStatus.SKIPPED);
        // 剪枝不写失败标记.
        assertThat(first.errorOf("reject")).isNull();

        TaskInstance resumed = engine.resume("pruned-branch-1");
        assertThat(resumed.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(resumed.statusOf("reject")).isEqualTo(NodeStatus.SKIPPED);
        assertThat(rejectRuns).hasValue(0);
    }

    @Test
    void resume_after_cancel_reruns_nodes_never_executed(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("cancel-resume.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: cancel-then-resume
            entry: a
            nodes:
              - { id: a, type: parkNode }
              - { id: b, type: tailNode }
            edges:
              - { from: a, to: b }
            """);
        CountDownLatch entered = new CountDownLatch(1);
        AtomicInteger bRuns = new AtomicInteger();
        registry.register("parkNode", (state, ctx) -> {
            entered.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!ctx.cancellationRequested() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            return NodeResult.success();
        });
        registry.register("tailNode", (state, ctx) -> {
            bRuns.incrementAndGet();
            return NodeResult.success();
        });

        var future = engine.submitAsync(yaml.toString(), "cancel-resume-1", new State());
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        engine.cancel("cancel-resume-1");
        TaskInstance cancelled = future.get(5, TimeUnit.SECONDS);
        assertThat(cancelled.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(cancelled.statusOf("b")).isEqualTo(NodeStatus.SKIPPED);
        assertThat(cancelled.errorOf("b")).startsWith(ReservedKeys.SKIPPED_BY_FAILURE);

        TaskInstance resumed = engine.resume("cancel-resume-1");
        assertThat(resumed.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(resumed.statusOf("b")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(bRuns).hasValue(1);
        assertThat(resumed.errorOf(ReservedKeys.CANCEL)).isNull();
    }

    @Test
    void retry_of_skipped_node_with_still_failed_upstream_leaves_it_pending(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("retry-self.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: retry-skipped-self
            entry: a
            nodes:
              - { id: a, type: badNode }
              - { id: b, type: tailNode }
            edges:
              - { from: a, to: b }
            """);
        AtomicInteger tailRuns = new AtomicInteger();
        registry.register("badNode", (state, ctx) -> {
            throw new IllegalStateException("boom");
        });
        registry.register("tailNode", (state, ctx) -> {
            tailRuns.incrementAndGet();
            return NodeResult.success();
        });

        TaskInstance first = engine.submit(yaml.toString(), "retry-skipped-self-1", new State());
        assertThat(first.statusOf("b")).isEqualTo(NodeStatus.SKIPPED);
        assertThat(first.errorOf("b")).startsWith(ReservedKeys.SKIPPED_BY_FAILURE);

        // 只重试被跳过的下游, 上游 a 仍是 FAILED: resetForRetry 会复位并清掉标记, 而本轮没有新失败,
        // 收尾不再重写 SKIPPED —— b 停在 PENDING, 不会留下"已跳过"的过期声明.
        TaskInstance retried = engine.retry("retry-skipped-self-1", "b");

        assertThat(retried.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(retried.statusOf("b")).isEqualTo(NodeStatus.PENDING);
        assertThat(retried.errorOf("b")).isNull();
        assertThat(tailRuns).hasValue(0);
    }
}
