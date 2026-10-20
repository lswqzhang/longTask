package com.lswq.longtask.test;

import com.lswq.longtask.api.exception.OptimisticLockException;
import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * H2: owner 认领与落盘权防御.
 *
 * <p>每次 run 派发任何节点之前, 调度器以 per-run 随机 ownerToken 做一笔带版本认领写;
 * 版本已被他人推进就拒绝派发. 终态落盘撞锁时回查最新快照: holder 若是别人的 token,
 * 说明所有权已被 takeover, 终态写必须放弃 (graph.finalClaimLost), 不许覆盖接管者进度.</p>
 */
class OwnerClaimTest extends BaseEngineTest {

    /** T1: 认领写是派发前的第一笔带版本写 —— 撞锁即零节点执行、零状态覆写. */
    @Test
    void claim_conflict_refuses_to_dispatch_any_node(@TempDir Path tmp) throws Exception {
        Path yaml = writeChainFlow(tmp, "claim-refuse");
        AtomicInteger runs = new AtomicInteger();
        registry.register("countNode", (state, ctx) -> {
            runs.incrementAndGet();
            return NodeResult.success();
        });
        // 模拟另一 JVM 已抢先推进版本: 框架在认领这一步就中止, 而不是跑完再在检查点炸.
        store.failNextSavesWithConflict(1);

        assertThatThrownBy(() -> engine.submit(yaml.toString(), "claim-refuse-1", new State()))
                .isInstanceOf(OptimisticLockException.class)
                .hasMessageContaining("instanceId=claim-refuse-1");
        assertThat(runs).as("认领失败后不得派发任何节点").hasValue(0);
        assertThat(store.load("claim-refuse-1")).as("认领失败不得留下半写快照").isEmpty();
    }

    /** T2: 运行中被 takeover —— 终态写发现 holder 是外人, 放弃落盘并抛冲突. */
    @Test
    void terminal_write_is_abandoned_when_ownership_taken_over(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("takeover.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: takeover
            entry: a
            nodes:
              - { id: a, type: parkNode }
              - { id: b, type: neverNode }
            edges:
              - { from: a, to: b }
            """);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        registry.register("parkNode", (state, ctx) -> {
            entered.countDown();
            release.await(5, TimeUnit.SECONDS);
            return NodeResult.success();
        });
        registry.register("neverNode", (state, ctx) -> NodeResult.success());

        Future<TaskInstance> future = engine.submitAsync(yaml.toString(), "takeover-1", new State());
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();

        // 注入"接管者": 直接改写落盘快照的 ownerToken 并推进版本 (unconditional save 模拟
        // 接管方已带着新 token 继续推进). 此后原调度器的任何带版本写都会撞锁.
        TaskInstance snap = store.load("takeover-1").orElseThrow();
        String intruderToken = "intruder-token";
        snap.setOwnerToken(intruderToken);
        snap.setNodeStatus("a", NodeStatus.PENDING);
        store.save(snap);

        release.countDown();
        assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(OptimisticLockException.class);

        // 关键断言: 落盘权已归接管者, 原调度器的终态 (FAILED + SKIPPED 覆盖) 一个字节都不许写回.
        TaskInstance onDisk = store.load("takeover-1").orElseThrow();
        assertThat(onDisk.ownerToken()).isEqualTo(intruderToken);
        assertThat(onDisk.statusOf("a")).isEqualTo(NodeStatus.PENDING);
        assertThat(onDisk.nodeStatusMap().get("b")).isNotEqualTo(NodeStatus.SKIPPED);
    }

    /** T3: 崩溃接管 —— 持有死 token 的快照, resume 认领应当成功并换新 token. */
    @Test
    void resume_replaces_dead_owner_token_after_takeover(@TempDir Path tmp) throws Exception {
        Path yaml = writeChainFlow(tmp, "dead-owner");
        AtomicInteger runs = new AtomicInteger();
        registry.register("countNode", (state, ctx) -> {
            runs.incrementAndGet();
            return NodeResult.success();
        });

        TaskInstance first = engine.submit(yaml.toString(), "dead-owner-1", new State());
        assertThat(first.overall()).isEqualTo(NodeStatus.SUCCESS);

        // 伪造"上一任 owner 崩溃"的落盘现场: 遗留 RUNNING + 死 token.
        TaskInstance crashed = store.load("dead-owner-1").orElseThrow();
        crashed.setOwnerToken("dead-owner-token");
        crashed.setNodeStatus("a", NodeStatus.RUNNING);
        crashed.setNodeStatus("b", NodeStatus.PENDING);
        crashed.setOverall(NodeStatus.FAILED);
        store.save(crashed);

        TaskInstance resumed = engine.resume("dead-owner-1");
        assertThat(resumed.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(runs).hasValue(4);
        TaskInstance onDisk = store.load("dead-owner-1").orElseThrow();
        assertThat(onDisk.ownerToken()).isNotNull().isNotEqualTo("dead-owner-token");
        assertThat(onDisk.overall()).isEqualTo(NodeStatus.SUCCESS);
    }

    /** T4: 串行重入 —— 同一实例先后两次 submit, 认领写不得自撞乐观锁. */
    @Test
    void sequential_resubmit_claims_without_conflict(@TempDir Path tmp) throws Exception {
        Path yaml = writeChainFlow(tmp, "resubmit");
        AtomicInteger runs = new AtomicInteger();
        registry.register("countNode", (state, ctx) -> {
            runs.incrementAndGet();
            return NodeResult.success();
        });

        TaskInstance first = engine.submit(yaml.toString(), "resubmit-1", new State());
        assertThat(first.overall()).isEqualTo(NodeStatus.SUCCESS);
        String firstToken = store.load("resubmit-1").orElseThrow().ownerToken();
        assertThat(firstToken).isNotNull();

        // 第二次 submit 走"加载 → 认领"路径: loadedVersion 与 store 版本对齐, 认领必过;
        // 全部节点已终态 → 不重跑, 幂等返回 SUCCESS.
        TaskInstance second = engine.submit(yaml.toString(), "resubmit-1", new State());
        assertThat(second.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(runs).hasValue(2);
        assertThat(store.load("resubmit-1").orElseThrow().ownerToken())
                .isNotNull().isNotEqualTo(firstToken);
    }

    private Path writeChainFlow(Path tmp, String graphId) throws Exception {
        Path yaml = tmp.resolve(graphId + ".yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: %s
            entry: a
            nodes:
              - { id: a, type: countNode }
              - { id: b, type: countNode }
            edges:
              - { from: a, to: b }
            """.formatted(graphId));
        return yaml;
    }
}
