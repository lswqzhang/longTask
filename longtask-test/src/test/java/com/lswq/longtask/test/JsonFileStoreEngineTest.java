package com.lswq.longtask.test;

import com.lswq.longtask.api.LongTaskEngine;
import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.engine.DefaultLongTaskEngine;
import com.lswq.longtask.internal.DefaultVersionResolver;
import com.lswq.longtask.store.json.JsonFileStateStore;
import com.lswq.longtask.test.store.SimpleNodeRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 把引擎接到生产 {@link JsonFileStateStore} 上跑, 覆盖带版本写 (集群) 路径的收尾语义.
 * 内存替身实现无条件 save 时, 这条路径曾在引擎级完全无覆盖.
 */
class JsonFileStoreEngineTest {

    private LongTaskEngine newEngine(JsonFileStateStore store, SimpleNodeRegistry registry) {
        ThreadPoolExecutor exec = (ThreadPoolExecutor) Executors.newFixedThreadPool(4);
        return new DefaultLongTaskEngine(store, registry, new DefaultVersionResolver(), exec, 4);
    }

    @Test
    void cancelledRunReturnsFailedInstanceAndLeavesNoRunningNodeOnDisk(@TempDir Path tmp) throws Exception {
        JsonFileStateStore store = new JsonFileStateStore(tmp.resolve("store"));
        SimpleNodeRegistry registry = new SimpleNodeRegistry();
        LongTaskEngine engine = newEngine(store, registry);

        Path yaml = tmp.resolve("cancel.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: ondisk-cancel
            entry: a
            nodes:
              - { id: a, type: slowNode }
              - { id: b, type: neverNode }
            edges:
              - { from: a, to: b }
            """);
        CountDownLatch entered = new CountDownLatch(1);
        registry.register("slowNode", (state, ctx) -> {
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

        Future<TaskInstance> future = engine.submitAsync(yaml.toString(), "ondisk-cancel-1", new State());
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        engine.cancel("ondisk-cancel-1");

        TaskInstance returned = future.get(5, TimeUnit.SECONDS);
        assertThat(returned.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(returned.statusOf("b")).isEqualTo(NodeStatus.SKIPPED);
        assertThat(returned.errorOf("__cancel__")).isEqualTo("cancelled by user");

        TaskInstance onDisk = store.load("ondisk-cancel-1").orElseThrow();
        assertThat(onDisk.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(onDisk.errorOf("__cancel__")).isEqualTo("cancelled by user");
        // 终态检查点必须真正落盘: 节点不能永远停在 RUNNING.
        assertThat(onDisk.nodeStatusMap().values()).doesNotContain(NodeStatus.RUNNING);
        assertThat(onDisk.statusOf("a")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(onDisk.statusOf("b")).isEqualTo(NodeStatus.SKIPPED);
    }

    @Test
    void resumedInstanceFromDiskStatusesRecoverRunningToPending(@TempDir Path tmp) throws Exception {
        JsonFileStateStore store = new JsonFileStateStore(tmp.resolve("store"));
        SimpleNodeRegistry registry = new SimpleNodeRegistry();
        LongTaskEngine engine = newEngine(store, registry);

        Path yaml = tmp.resolve("run.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: ondisk-recover
            entry: a
            nodes:
              - { id: a, type: countNode }
              - { id: b, type: countNode }
            edges:
              - { from: a, to: b }
            """);
        java.util.concurrent.atomic.AtomicInteger runs = new java.util.concurrent.atomic.AtomicInteger();
        registry.register("countNode", (state, ctx) -> {
            runs.incrementAndGet();
            return NodeResult.success();
        });

        TaskInstance first = engine.submit(yaml.toString(), "ondisk-recover-1", new State());
        assertThat(first.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(runs).hasValue(2);

        // 模拟进程崩溃: 直接把落盘快照改成"a 停在 RUNNING, b 未跑", 再走 resume.
        TaskInstance crashed = store.load("ondisk-recover-1").orElseThrow();
        crashed.setNodeStatus("a", NodeStatus.RUNNING);
        crashed.setNodeStatus("b", NodeStatus.PENDING);
        crashed.setOverall(NodeStatus.FAILED);
        store.save(crashed);

        TaskInstance resumed = engine.resume("ondisk-recover-1");
        assertThat(resumed.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(runs).hasValue(4);
        assertThat(store.load("ondisk-recover-1").orElseThrow().nodeStatusMap().values())
                .doesNotContain(NodeStatus.RUNNING);
    }
}
