package com.lswq.longtask.scheduler;

import com.lswq.longtask.api.exception.IncompatibleGraphVersionException;
import com.lswq.longtask.api.model.GraphEdge;
import com.lswq.longtask.api.model.GraphNode;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.ReservedKeys;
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
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * DAG 拓扑调度器:
 * - 维护一个就绪队列, 节点所有上游 SUCCESS 时入队
 * - 线程池并发执行, 按空闲槽位持续派发(流水线化, 不等整批); 节点结束立刻 persist
 * - 任一节点 FAILED 时整图 FAILED(后续未跑节点置 SKIPPED)
 * - resume 时跳过 SUCCESS 节点, 续跑 PENDING、遗留 RUNNING 与带失败溯源标记的 SKIPPED;
 *   FAILED 是终态、不会被重新调度 —— Engine.resume 入口对残余 FAILED 节点直接抛
 *   IllegalStateException (硬拒绝, 避免"空转一圈原样 FAILED"的假续跑),
 *   重跑失败节点或救回兄弟分支都请走 Engine.retry
 *
 * <h2>集群 / per-JVM 约束</h2>
 *
 * 本类是 per-JVM 调度器. 每次 {@link #run} 开工前以随机 ownerToken 做一次"认领"(claim):
 * 带版本写入 overall=RUNNING + 本 token, 冲突即拒绝派发任何节点; 终态落盘撞锁时回查
 * 最新快照, 若 holder 是别人的 token 说明已被 takeover, 放弃终态写并抛
 * {@link com.lswq.longtask.api.exception.OptimisticLockException} (graph.finalClaimLost),
 * 不会覆盖接管者的进度. 跨 JVM 之间不通过本类协调; 业务侧仍应通过共享 {@link StateStore}
 * (带真实版本校验, 见 {@link StateStore#supportsVersionedSave()}) 与消息队列 / 任务派发层
 * 确保每个实例在同一时间仅由一个 JVM 主动调度. 运行中的节点边界检查点若持久化层检测到
 * 版本冲突将抛 {@link com.lswq.longtask.api.exception.OptimisticLockException},
 * 本类不捕获, 直接向上传播.
 */
public final class DagScheduler {

    private static final Logger log = LoggerFactory.getLogger(DagScheduler.class);

    /** worker 结束时投给协调线程的信号体, 内容无意义, 只用于唤醒. */
    private static final Object DONE_SIGNAL = new Object();

    /** store 无版本校验时的一次性 WARN 标记: 认领防御失效必须可见, 但不能刷屏. */
    private static final AtomicBoolean VERSIONLESS_WARNED = new AtomicBoolean(false);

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
        // per-run 认领令牌: 同 JVM 两个调度器、跨 JVM 接管, 都以此区分"谁还拥有落盘权".
        String claimToken = UUID.randomUUID().toString();
        CancellationRegistry.register(instance.instanceId(), () -> {
            TaskInstance current = store.load(instance.instanceId()).orElse(null);
            return current != null && ReservedKeys.CANCELLED_BY_USER.equals(current.errorOf(ReservedKeys.CANCEL));
        });
        try {
            return runManaged(instance, graph, claimToken);
        } finally {
            CancellationRegistry.clear(instance.instanceId());
        }
    }

    private TaskInstance runManaged(TaskInstance instance, StateGraph graph, String claimToken) throws Exception {
        log.info("graph.start instanceId={} graphId={} graphVersion={} nodes={} parallelism={}",
                instance.instanceId(), graph.id(), graph.version(), graph.nodes().size(), parallelism);

        claimOwner(instance, claimToken);

        AtomicBoolean failed = new AtomicBoolean(false);
        ConcurrentLinkedQueue<GraphNode> ready = new ConcurrentLinkedQueue<>();
        Set<String> scheduled = ConcurrentHashMap.newKeySet();
        AtomicInteger inFlight = new AtomicInteger();
        BlockingQueue<Object> workerDone = new LinkedBlockingQueue<>();
        pushReady(instance, graph, ready, scheduled);

        // 流水线调度: 有空闲槽位就补节点, 不等整批. worker 结束后投信号唤醒本线程,
        // 其下游随即进入 ready 并被派发 —— 慢节点不再拖住同批快节点的下游.
        while (true) {
            if (failed.get()) {
                while (inFlight.get() > 0) {
                    awaitWorkerSignal(instance, inFlight, workerDone);
                }
                break;
            }

            int slots = parallelism - inFlight.get();
            List<GraphNode> batch = new ArrayList<>();
            if (slots > 0) {
                GraphNode n;
                while (batch.size() < slots && (n = ready.poll()) != null) batch.add(n);
            }
            if (batch.isEmpty()) {
                if (inFlight.get() == 0) break;
                awaitWorkerSignal(instance, inFlight, workerDone);
                continue;
            }

            for (GraphNode node : batch) {
                if (failed.get()) break;
                inFlight.incrementAndGet();
                try {
                    executor.submit(() -> {
                        try {
                            retryExecutor.runNode(instance, graph, instance.state(), node.id(), () -> persist(instance));
                            if (!failed.get()) {
                                markInactiveBranches(instance, graph);
                                pushReady(instance, graph, ready, scheduled);
                            }
                        } catch (Throwable t) {
                            // 接 Throwable 而非 Exception: Error 若从 lambda 逃逸会被 ExecutorService
                            // 的 Future 吞掉, 协调线程永远收不到失败信号, 只能靠 noSignal 超时兜底.
                            failed.set(true);
                            log.error("graph.nodeFailure nodeId={} cause={}", node.id(), t.toString());
                        } finally {
                            inFlight.decrementAndGet();
                            workerDone.offer(DONE_SIGNAL);
                        }
                    });
                } catch (RejectedExecutionException rejected) {
                    // 线程池已关闭: 必须回滚在途计数, 否则协调线程永远等不到信号.
                    inFlight.decrementAndGet();
                    failed.set(true);
                    log.error("graph.submitRejected instanceId={} nodeId={} cause={}",
                            instance.instanceId(), node.id(), rejected.getMessage());
                    break;
                }
            }
        }
        log.info("graph.runComplete instanceId={} statuses={}", instance.instanceId(),
                nodeStatusSummary(instance));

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
        persistFinal(instance, claimToken);

        if (overall == NodeStatus.SUCCESS) {
            log.info("graph.success instanceId={} graphId={}", instance.instanceId(), graph.id());
        } else {
            log.warn("graph.failed instanceId={} graphId={}", instance.instanceId(), graph.id());
        }
        return instance;
    }

    /**
     * 等待任意一个 worker 结束. 超时只为兜住"信号丢失"这类理论缺陷 —— 超时后回到主循环重新
     * 检查在途数, 不会静默永久阻塞.
     */
    private void awaitWorkerSignal(TaskInstance instance, AtomicInteger inFlight,
                                   BlockingQueue<Object> signals) throws InterruptedException {
        if (signals.poll(60, TimeUnit.SECONDS) == null && inFlight.get() > 0) {
            log.warn("scheduler.noSignal instanceId={} inFlight={}", instance.instanceId(), inFlight.get());
        }
    }

    /**
     * owner 认领 (H2): 派发任何节点之前, 把 per-run 令牌与 {@code overall=RUNNING} 一起
     * 做带版本写. 两个调度器 (同 JVM 双 engine 或跨 JVM) 抢同一实例时, 后到者在 store 上
     * 版本已推进 → 此处即抛 {@link com.lswq.longtask.api.exception.OptimisticLockException}
     * 中止, 零节点派发、零状态覆写; 崩溃接管则天然通过 (无人推进版本).
     * 冲突时先查取消标记: 被取消的实例不该再以 OLE 面目出现, 沿用 {@code TaskCancelledException}.
     */
    private void claimOwner(TaskInstance instance, String claimToken) {
        instance.setOwnerToken(claimToken);
        instance.setOverall(NodeStatus.RUNNING);
        try {
            store.save(instance, instance.loadedVersion());
            instance.setLoadedVersion(instance.version());
        } catch (com.lswq.longtask.api.exception.OptimisticLockException e) {
            TaskInstance latest = store.load(instance.instanceId()).orElse(null);
            if (latest != null && ReservedKeys.CANCELLED_BY_USER.equals(latest.errorOf(ReservedKeys.CANCEL))) {
                throw new com.lswq.longtask.api.exception.TaskCancelledException(instance.instanceId(), "*");
            }
            log.warn("graph.claimConflict instanceId={} expectedVersion={} actualVersion={} "
                            + "-- another writer holds this instance; refusing to dispatch any node",
                    instance.instanceId(), e.expectedVersion(), e.actualVersion());
            throw e;
        }
        if (!store.supportsVersionedSave() && VERSIONLESS_WARNED.compareAndSet(false, true)) {
            log.warn("graph.versionlessStore -- StateStore 未实现带版本写 (save(instance, v) 走默认转发): "
                    + "owner 认领与取消传播的乐观锁防御全部失效, 集群/多 engine 场景必须由业务侧保证单 JVM 拥有");
        }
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

    public void checkDefinition(TaskInstance existing, StateGraph currentGraph, String currentYamlHash) {
        checkVersion(existing, currentGraph);
        if (existing.yamlHash() != null && !existing.yamlHash().equals(currentYamlHash)) {
            throw new IllegalStateException("Graph YAML hash mismatch for instance " + existing.instanceId()
                    + ": stored=" + existing.yamlHash() + ", current=" + currentYamlHash);
        }
    }

    /**
     * 把上次进程遗留的未完成状态恢复为可续跑: RUNNING -&gt; PENDING, 以及因上游失败被兜底
     * 置 SKIPPED 的节点 (带 {@link ReservedKeys#SKIPPED_BY_FAILURE} 标记) -&gt; PENDING.
     * 条件边剪枝产生的 SKIPPED 不带标记, 保持原样, 否则 resume 会把本该跳过的分支重新拉起.
     */
    public void recoverInterrupted(TaskInstance instance) {
        boolean changed = false;
        for (Map.Entry<String, NodeStatus> entry : instance.nodeStatusMap().entrySet()) {
            String nodeId = entry.getKey();
            if (entry.getValue() == NodeStatus.RUNNING) {
                instance.setNodeStatus(nodeId, NodeStatus.PENDING);
                changed = true;
            } else if (entry.getValue() == NodeStatus.SKIPPED
                    && ReservedKeys.isSkippedByFailure(instance.errorOf(nodeId))) {
                instance.setNodeStatus(nodeId, NodeStatus.PENDING);
                instance.setError(nodeId, null);
                instance.setAttempts(nodeId, 0);
                changed = true;
            }
        }
        if (changed) {
            instance.setOverall(NodeStatus.PENDING);
            persist(instance);
        }
    }

    private void pushReady(TaskInstance instance, StateGraph graph, ConcurrentLinkedQueue<GraphNode> queue,
                           Set<String> scheduled) {
        Map<String, Object> snapshot = instance.state().snapshot();
        for (GraphNode node : graph.nodes().values()) {
            NodeStatus st = instance.statusOf(node.id());
            if (st == NodeStatus.SUCCESS || st == NodeStatus.RUNNING || st == NodeStatus.SKIPPED || st == NodeStatus.FAILED) {
                continue;
            }
            List<String> upstreams = graph.upstreamOf(node.id());
            boolean hasActiveUpstream = false;
            boolean ready = true;
            for (String up : upstreams) {
                GraphEdge edge = graph.edge(up, node.id());
                if (!edge.isActive(snapshot)) continue;
                // 当存在另一条 *活跃* 上游边 V -> N, 且 V 在图中能到达 U 时, U 是可选的
                // "替代路径" 场景: 例如 finalizeSlide 同时存在 compareVisualQuality->finalizeSlide
                // (条件 PASS) 与 degrade->finalizeSlide (无条件), 当 compareVisualQuality 已
                // SUCCESS 而 degrade 仍是 PENDING 时, 我们仍允许 finalizeSlide 触发.
                boolean alternative = isAlternativeUpstream(graph, node.id(), up, snapshot);
                hasActiveUpstream = true;
                if (!alternative && instance.statusOf(up) != NodeStatus.SUCCESS) {
                    ready = false;
                    break;
                }
            }
            if ((upstreams.isEmpty() || hasActiveUpstream) && ready && scheduled.add(node.id())) {
                queue.offer(node);
            }
        }
    }

    /**
     * 当 {@code upstream} 与节点 {@code nodeId} 的边在当前快照下激活, 且存在另一个上游
     * {@code other} 同样有指向 {@code nodeId} 的活跃边, 并且图中存在从 {@code other} 到
     * {@code upstream} 的可达路径时, 返回 true (代表 upstream 是替代路径, 不阻塞下游).
     */
    private boolean isAlternativeUpstream(StateGraph graph, String nodeId, String upstream,
                                         Map<String, Object> snapshot) {
        List<String> upstreams = graph.upstreamOf(nodeId);
        for (String other : upstreams) {
            if (other.equals(upstream)) continue;
            GraphEdge otherEdge = graph.edge(other, nodeId);
            if (!otherEdge.isActive(snapshot)) continue;
            if (graph.isReachable(other, upstream)) {
                return true;
            }
        }
        return false;
    }

    private void markInactiveBranches(TaskInstance instance, StateGraph graph) {
        Map<String, Object> snapshot = instance.state().snapshot();
        for (GraphNode node : graph.nodes().values()) {
            if (instance.statusOf(node.id()) != NodeStatus.PENDING) continue;
            // 仅当所有上游边都在 *终态* (SUCCESS/FAILED/SKIPPED) 且有边不活跃时才把本节点
            // 标为 SKIPPED. 上游仍是 PENDING/RUNNING 的边应等到其落定后再判断, 避免在
            // 条件路由场景下过早剪枝(上游还没来得及把决策键写进 State).
            boolean allTerminal = true;
            List<String> unsatisfiedEdges = new ArrayList<>();
            for (String up : graph.upstreamOf(node.id())) {
                NodeStatus ups = instance.statusOf(up);
                if (ups != NodeStatus.SUCCESS && ups != NodeStatus.FAILED && ups != NodeStatus.SKIPPED) {
                    allTerminal = false;
                    break;
                }
                String reason = graph.edge(up, node.id()).unsatisfiedReason(snapshot);
                if (reason != null) {
                    unsatisfiedEdges.add(reason);
                }
            }
            if (allTerminal && !unsatisfiedEdges.isEmpty()) {
                // 分支被剪掉是"静默少干活"的高发区: 把未激活的原因落到日志, 尤其是键从未被写入的情形.
                log.warn("graph.branchPruned instanceId={} nodeId={} unsatisfiedEdges={}",
                        instance.instanceId(), node.id(), unsatisfiedEdges);
                instance.setNodeStatus(node.id(), NodeStatus.SKIPPED);
                persist(instance);
            }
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
        String triggers = graph.nodes().values().stream()
                .filter(n -> instance.statusOf(n.id()) == NodeStatus.FAILED)
                .map(GraphNode::id)
                .collect(Collectors.joining(","));
        for (GraphNode node : graph.nodes().values()) {
            NodeStatus st = instance.statusOf(node.id());
            if (st == NodeStatus.PENDING || st == NodeStatus.RUNNING) {
                // 带溯源标记的 SKIPPED 表示"从未真正执行", resume 时可复位重跑;
                // 条件边剪枝走 markInactiveBranches, 不写此标记, 剪枝结果被保留.
                // triggers 必须在把任何节点置 SKIPPED 之前算好 (见循环外), 否则归因会漏掉后续被翻转的失败节点.
                // 这里不夹 persist: 两个 setter 各自 touch, 终态统一由 persistFinal 落一次盘.
                instance.setNodeStatus(node.id(), NodeStatus.SKIPPED);
                instance.setError(node.id(), ReservedKeys.skippedByFailure(triggers));
            }
        }
    }

    private void persist(TaskInstance instance) {
        instance.mutateAndCheckpoint(() -> { }, () -> persistCheckpoint(instance));
    }

    /**
     * 终态检查点. 与节点边界的 {@link #persistCheckpoint} 不同: 此处已没有"需要被取消拦住的后续动作",
     * 抛出乐观锁冲突只会让终态永远落不了盘 (节点停在 RUNNING), 并把软取消变成 submit 的裸异常.
     * 因此冲突时以 store 最新快照重放版本基线后重试, 并把取消标记带回本地实例.
     * 重放基线意味着本终态覆盖并发写方的版本推进 —— 与运行中检查点一致, 前提是同一实例仅由 owner JVM 调度.
     * H2: 该前提现在可验证 —— 每次 run 以随机 ownerToken 认领实例 (见 {@link #claimOwner}),
     * 冲突快照里 holder 是别人的 token 时说明所有权已被 takeover, 终态写入必须放弃并原样抛出,
     * 否则会把接管者正在跑的进度覆盖成上一任的过期终态.
     */
    private void persistFinal(TaskInstance instance, String claimToken) {
        com.lswq.longtask.api.exception.OptimisticLockException lastConflict = null;
        for (int attempt = 1; attempt <= 5; attempt++) {
            try {
                store.save(instance, instance.loadedVersion());
                instance.setLoadedVersion(instance.version());
                return;
            } catch (com.lswq.longtask.api.exception.OptimisticLockException e) {
                lastConflict = e;
                TaskInstance latest = store.load(instance.instanceId()).orElse(null);
                if (latest == null) {
                    throw e;
                }
                String holder = latest.ownerToken();
                if (holder != null && !holder.equals(claimToken)) {
                    log.warn("graph.finalClaimLost instanceId={} expectedVersion={} actualVersion={} "
                                    + "-- ownership taken by another scheduler; abandoning terminal write",
                            instance.instanceId(), e.expectedVersion(), e.actualVersion());
                    throw e;
                }
                // 整图已跑完 (SUCCESS) 时不采纳取消标记: 实际执行结果优先于取消意图.
                if (instance.overall() != NodeStatus.SUCCESS
                        && ReservedKeys.CANCELLED_BY_USER.equals(latest.errorOf(ReservedKeys.CANCEL))) {
                    instance.setError(ReservedKeys.CANCEL, ReservedKeys.CANCELLED_BY_USER);
                }
                log.warn("graph.finalCheckpointConflict instanceId={} attempt={} expectedVersion={} actualVersion={}",
                        instance.instanceId(), attempt, e.expectedVersion(), e.actualVersion());
                instance.setLoadedVersion(latest.version());
            }
        }
        throw lastConflict;
    }

    /**
     * 单次检查点写入. 若遇乐观锁冲突 (跨进程取消或并发节点导致的版本不一致),
     * 重新加载检查取消标记: 已取消则抛 {@link com.lswq.longtask.api.exception.TaskCancelledException}
     * 让 {@link RetryExecutor} 不再做后续 checkpoint 与重试; 否则向上传播, 由调用方决策.
     */
    private void persistCheckpoint(TaskInstance instance) {
        try {
            // 集群下使用带版本号的 save, 由 StateStore 实现负责 WHERE-version 校验.
            // expectedVersion 是最近一次成功落盘的版本；检查点之间其他节点造成的版本增量
            // 会随同一个实例快照一起落盘，并由本次成功保存统一推进基线。
            store.save(instance, instance.loadedVersion());
            instance.setLoadedVersion(instance.version());
        } catch (com.lswq.longtask.api.exception.OptimisticLockException e) {
            if (isCancelMarker(instance.instanceId())) {
                throw new com.lswq.longtask.api.exception.TaskCancelledException(instance.instanceId(), "*");
            }
            throw e;
        }
    }

    /** 通过共享 StateStore 检测取消标记, 兼容跨 JVM 取消场景. */
    private boolean isCancelMarker(String instanceId) {
        try {
            com.lswq.longtask.api.model.TaskInstance latest =
                    store.load(instanceId).orElse(null);
            return latest != null
                    && ReservedKeys.CANCELLED_BY_USER.equals(latest.errorOf(ReservedKeys.CANCEL));
        } catch (RuntimeException ignored) {
            return false;
        }
    }

    private static String nodeStatusSummary(TaskInstance instance) {
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (java.util.Map.Entry<String, NodeStatus> entry : instance.nodeStatusMap().entrySet()) {
            if (!first) sb.append(',');
            sb.append(entry.getKey()).append('=').append(entry.getValue());
            first = false;
        }
        sb.append('}');
        return sb.toString();
    }
}