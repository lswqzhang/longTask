package com.lswq.longtask.scheduler;

import com.lswq.longtask.api.exception.IncompatibleGraphVersionException;
import com.lswq.longtask.api.model.GraphNode;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.StateGraph;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.api.spi.NodeRegistry;
import com.lswq.longtask.api.spi.StateStore;
import com.lswq.longtask.api.spi.VersionDecision;
import com.lswq.longtask.api.spi.VersionResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * DAG 拓扑调度器:
 * - 维护一个就绪队列, 节点所有上游 SUCCESS 时入队
 * - 线程池并发执行; 节点结束立刻 persist
 * - 任一节点 FAILED 时整图 FAILED(后续未跑节点置 SKIPPED)
 * - resume 时跳过 SUCCESS 节点, 续跑 PENDING / FAILED 节点
 *
 * <h2>集群 / per-JVM 约束</h2>
 *
 * 本类是 per-JVM 调度器, 假定调用方对传入的 {@link TaskInstance} 持有独占所有权.
 * 跨 JVM 之间不通过本类协调; 业务侧应通过共享 {@link StateStore} (带乐观锁) 与
 * 消息队列 / 任务派发层确保每个实例在同一时间仅由一个 JVM 持有. 框架在
 * {@link #persist(TaskInstance)} 处调用 {@link StateStore#save(TaskInstance, long)},
 * 若持久化层检测到版本冲突将抛 {@link com.lswq.longtask.api.exception.OptimisticLockException},
 * 本类不捕获, 直接向上传播.
 */
public final class DagScheduler {

    private static final Logger log = LoggerFactory.getLogger(DagScheduler.class);

    private final StateStore store;
    private final NodeRegistry registry;
    private final RetryExecutor retryExecutor;
    private final VersionResolver versionResolver;
    private final ExecutorService executor;
    private final int parallelism;

    public DagScheduler(StateStore store, NodeRegistry registry, VersionResolver versionResolver,
                        ExecutorService executor, int parallelism) {
        this.store = store;
        this.registry = registry;
        this.retryExecutor = new RetryExecutor(registry);
        this.versionResolver = versionResolver;
        this.executor = executor;
        this.parallelism = Math.max(1, parallelism);
    }

    /**
     * 执行整张图(阻塞). 整图 SUCCESS 或 FAILED 时返回最终 TaskInstance.
     */
    public TaskInstance run(TaskInstance instance, StateGraph graph) throws Exception {
        log.info("graph.start instanceId={} graphId={} graphVersion={} nodes={} parallelism={}",
                instance.instanceId(), graph.id(), graph.version(), graph.nodes().size(), parallelism);

        instance.setOverall(NodeStatus.RUNNING);
        persist(instance);

        AtomicBoolean failed = new AtomicBoolean(false);
        ConcurrentLinkedQueue<GraphNode> ready = new ConcurrentLinkedQueue<>();
        pushReady(instance, graph, ready);

        while (true) {
            List<GraphNode> batch = new ArrayList<>();
            GraphNode n;
            while ((n = ready.poll()) != null) batch.add(n);
            if (batch.isEmpty()) break;

            CountDownLatch latch = new CountDownLatch(batch.size());
            for (GraphNode node : batch) {
                if (failed.get()) {
                    instance.setNodeStatus(node.id(), NodeStatus.SKIPPED);
                    persist(instance);
                    latch.countDown();
                    continue;
                }
                executor.submit(() -> {
                    try {
                        retryExecutor.runNode(instance, graph, instance.state(), node.id());
                        if (!failed.get()) {
                            pushReady(instance, graph, ready);
                        }
                    } catch (Exception e) {
                        failed.set(true);
                        log.error("graph.nodeFailure nodeId={} cause={}", node.id(), e.getMessage());
                    } finally {
                        latch.countDown();
                    }
                });
            }
            latch.await();
        }

        NodeStatus overall;
        if (failed.get()) {
            markUnreachedAsSkipped(instance, graph);
            overall = NodeStatus.FAILED;
        } else if (allReachedTerminal(instance, graph)) {
            overall = NodeStatus.SUCCESS;
        } else {
            overall = NodeStatus.FAILED;
        }
        instance.setOverall(overall);
        persist(instance);

        if (overall == NodeStatus.SUCCESS) {
            log.info("graph.success instanceId={} graphId={}", instance.instanceId(), graph.id());
        } else {
            log.warn("graph.failed instanceId={} graphId={}", instance.instanceId(), graph.id());
        }
        return instance;
    }

    /** 在 resume / retry 入口做版本检查. */
    public void checkVersion(TaskInstance existing, StateGraph currentGraph) {
        VersionDecision d = versionResolver.decide(existing.graphVersion(), currentGraph.version());
        switch (d) {
            case REJECT -> throw new IncompatibleGraphVersionException(
                    String.valueOf(existing.graphVersion()), String.valueOf(currentGraph.version()));
            case WARN -> log.warn("graph.version_drift instanceId={} stored={} current={}",
                    existing.instanceId(), existing.graphVersion(), currentGraph.version());
            case ACCEPT -> { /* noop */ }
        }
    }

    private void pushReady(TaskInstance instance, StateGraph graph, ConcurrentLinkedQueue<GraphNode> queue) {
        for (GraphNode node : graph.nodes().values()) {
            NodeStatus st = instance.statusOf(node.id());
            if (st == NodeStatus.SUCCESS || st == NodeStatus.RUNNING || st == NodeStatus.SKIPPED || st == NodeStatus.FAILED) {
                continue;
            }
            boolean depsOk = true;
            for (String up : graph.upstreamOf(node.id())) {
                if (instance.statusOf(up) != NodeStatus.SUCCESS) {
                    depsOk = false;
                    break;
                }
            }
            if (depsOk) queue.offer(node);
        }
    }

    private boolean allReachedTerminal(TaskInstance instance, StateGraph graph) {
        for (GraphNode node : graph.nodes().values()) {
            NodeStatus st = instance.statusOf(node.id());
            if (st != NodeStatus.SUCCESS && st != NodeStatus.SKIPPED) return false;
        }
        return true;
    }

    private void markUnreachedAsSkipped(TaskInstance instance, StateGraph graph) {
        for (GraphNode node : graph.nodes().values()) {
            NodeStatus st = instance.statusOf(node.id());
            if (st == NodeStatus.PENDING || st == NodeStatus.RUNNING) {
                instance.setNodeStatus(node.id(), NodeStatus.SKIPPED);
            }
        }
    }

    private synchronized void persist(TaskInstance instance) {
        // 集群下使用带版本号的 save, 由 StateStore 实现负责 WHERE-version 校验.
        // 冲突时抛 OptimisticLockException, 本方法不捕获, 向上传播至 submit().
        // expectedVersion = loadedVersion (加载瞬间的磁盘版本), 而不是当前 in-memory version.
        store.save(instance, instance.loadedVersion());
        // 持久化成功后, 推进 loadedVersion, 下次 save 以新基线校验.
        instance.setLoadedVersion(instance.version());
    }
}