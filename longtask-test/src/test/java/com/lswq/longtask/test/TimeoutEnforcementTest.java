package com.lswq.longtask.test;

import com.lswq.longtask.api.exception.RetryableException;
import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.engine.DefaultLongTaskEngine;
import com.lswq.longtask.internal.DefaultVersionResolver;
import com.lswq.longtask.parser.YamlGraphParser;
import com.lswq.longtask.test.store.InMemoryStateStore;
import com.lswq.longtask.test.store.SimpleNodeRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * H3: 节点 timeout 强制执行. 两步裁决 —— 超期先 interrupt ({@code node.timeout.interrupt}),
 * 宽限期 (2s) 内仍未交信号则判弃 ({@code node.timeout.abandoned}): 调度器替节点写
 * FAILED(timeout), 整图收敛, 僵尸 worker 之后的任何落盘被拒绝. 超时截止期按 attempt 心跳刷新,
 * 重试的后续 attempt 不会出生在过期截止期之下.
 */
class TimeoutEnforcementTest extends BaseEngineTest {

    /** T1: 可中断节点 —— 超时的第一拍 interrupt 就走常规 FAILED 路径, 无需判弃. */
    @Test
    void interruptible_node_fails_via_interrupt(@TempDir Path tmp) throws Exception {
        Path yaml = writeFlow(tmp, "intr", "hangNode", 500, null);
        CountDownLatch entered = new CountDownLatch(1);
        registry.register("hangNode", (state, ctx) -> {
            entered.countDown();
            while (true) {
                Thread.sleep(20); // 响应 cancel(true) 的中断, 从 runNode 的 Throwable 分支落 FAILED
            }
        });
        registry.register("tailNode", (state, ctx) -> {
            throw new AssertionError("downstream ran after timeout");
        });

        long t0 = System.nanoTime();
        TaskInstance result = engine.submit(yaml.toString(), "intr-1", new State());
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);

        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(result.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(result.statusOf("a")).isEqualTo(NodeStatus.FAILED);
        assertThat(result.errorOf("a")).startsWith("InterruptedException");
        assertThat(elapsedMs).as("timeout(500ms)+grace(2s) 内必须收敛").isLessThan(3500);
        assertThat(store.load("intr-1").orElseThrow().nodeStatusMap().values())
                .doesNotContain(NodeStatus.RUNNING);
    }

    /** T2: 吞中断的僵尸节点 —— 判弃后整图收敛, 僵尸迟到的 SUCCESS 回写被拒, 磁盘终态守住. */
    @Test
    void uninterruptible_node_is_abandoned_and_its_late_writes_are_refused(@TempDir Path tmp) throws Exception {
        Path yaml = writeFlow(tmp, "zomb", "zombieNode", 500, null);
        CountDownLatch entered = new CountDownLatch(1);
        Gate gate = new Gate();
        registry.register("zombieNode", (state, ctx) -> {
            entered.countDown();
            while (!gate.release) {
                // 忙等, 既不检查也不响应中断: interrupt 第一拍无效, 只能走判弃第二拍.
            }
            return NodeResult.success();
        });
        registry.register("tailNode", (state, ctx) -> {
            throw new AssertionError("downstream ran after abandonment");
        });

        long t0 = System.nanoTime();
        TaskInstance result = engine.submit(yaml.toString(), "zomb-1", new State());
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);

        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(result.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(elapsedMs).as("timeout(500ms)+grace(2s) 内必须收敛").isBetween(2500L, 4000L);

        TaskInstance onDisk = store.load("zomb-1").orElseThrow();
        long versionAfterAbandon = onDisk.version();
        assertThat(onDisk.statusOf("a")).isEqualTo(NodeStatus.FAILED);
        assertThat(onDisk.errorOf("a")).contains("TimeoutException").contains("abandoned");

        // 放行僵尸: 它返回 SUCCESS, 落盘必须被 persistGuarded 拒绝 —— 磁盘版本与终态纹丝不动.
        gate.release = true;
        Thread.sleep(500);
        TaskInstance afterZombie = store.load("zomb-1").orElseThrow();
        assertThat(afterZombie.version()).isEqualTo(versionAfterAbandon);
        assertThat(afterZombie.statusOf("a")).isEqualTo(NodeStatus.FAILED);
        assertThat(afterZombie.errorOf("a")).contains("TimeoutException");
    }

    /** T3: 心跳按 attempt 刷新 —— 每段都低于 timeout 的三次重试总时长超一个 timeout 也应成功. */
    @Test
    void per_attempt_heartbeat_lets_retries_run_past_total_elapsed_timeout(@TempDir Path tmp) throws Exception {
        Path yaml = writeFlow(tmp, "beat", "flakyNode", 700, "retry: { maxAttempts: 3, intervalMs: 0 }");
        AtomicInteger attempts = new AtomicInteger();
        registry.register("flakyNode", (state, ctx) -> {
            int n = attempts.incrementAndGet();
            Thread.sleep(400); // 单段 400ms < 700ms; 三段总 1200ms > 700ms
            if (n < 3) throw new RetryableException("attempt " + n + " flaky");
            return NodeResult.success();
        });
        registry.register("tailNode", (state, ctx) -> NodeResult.success());

        TaskInstance result = engine.submit(yaml.toString(), "beat-1", new State());
        assertThat(result.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(attempts).hasValue(3);
        assertThat(store.load("beat-1").orElseThrow().nodeAttempts().get("a")).isEqualTo(3);
    }

    /** T4: 开关关闭 —— timeout 退回纯声明性元数据, 超过声明值的慢节点照常成功. */
    @Test
    void enforcement_disabled_keeps_timeout_declarative(@TempDir Path tmp) throws Exception {
        Path yaml = writeFlow(tmp, "off", "slowNode", 500, null);

        InMemoryStateStore store2 = new InMemoryStateStore();
        SimpleNodeRegistry registry2 = new SimpleNodeRegistry();
        var exec2 = java.util.concurrent.Executors.newFixedThreadPool(4);
        try {
            registry2.register("slowNode", (state, ctx) -> {
                Thread.sleep(1300); // 2.6 倍声明超时; 关闭强制后不得有任何裁决
                return NodeResult.success();
            });
            registry2.register("tailNode", (state, ctx) -> NodeResult.success());
            DefaultLongTaskEngine engine2 = new DefaultLongTaskEngine(store2, registry2,
                    new DefaultVersionResolver(), exec2, 4, new YamlGraphParser(), false);
            TaskInstance result = engine2.submit(yaml.toString(), "off-1", new State());
            assertThat(result.overall()).isEqualTo(NodeStatus.SUCCESS);
            assertThat(result.statusOf("a")).isEqualTo(NodeStatus.SUCCESS);
        } finally {
            exec2.shutdownNow();
        }
    }

    /** 释放旋钮的盒子: lambda 里只读写它, 规避 effectively-final 限制. */
    private static final class Gate { volatile boolean release; }

    private Path writeFlow(Path tmp, String graphId, String nodeType,
                           long timeoutMs, String extraNodeYaml) throws Exception {
        Path yaml = tmp.resolve(graphId + ".yaml");
        String extra = extraNodeYaml == null ? "" : ", " + extraNodeYaml;
        Files.writeString(yaml, """
            version: "1.0.0"
            id: %s
            entry: a
            nodes:
              - { id: a, type: %s, timeout: %d%s }
              - { id: b, type: tailNode }
            edges:
              - { from: a, to: b }
            """.formatted(graphId, nodeType, timeoutMs, extra));
        return yaml;
    }
}
