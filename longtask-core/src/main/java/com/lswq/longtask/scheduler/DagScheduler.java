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
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * DAG 拓扑调度器:
 * - 维护一个就绪队列: 节点的全部**活跃**上游边都落定时入队 —— 上游要么 SUCCESS,
 *   要么已被条件剪枝 (SKIPPED 且无失败标记, 即"该分支无人再走"), 且至少一个活跃上游 SUCCESS
 *   (水流确实到达过); 死分支的纯下游由 markInactiveBranches 级联剪枝, 不留永久 PENDING (M3)
 * - 线程池并发执行, 按空闲槽位持续派发(流水线化, 不等整批); 节点结束立刻 persist
 * - 任一节点 FAILED 时整图 FAILED(后续未跑节点置 SKIPPED)
 * - resume 时跳过 SUCCESS 节点, 续跑 PENDING、遗留 RUNNING 与带失败溯源标记的 SKIPPED;
 *   FAILED 是终态、不会被重新调度 —— Engine.resume 入口对残余 FAILED 节点直接抛
 *   IllegalStateException (硬拒绝, 避免"空转一圈原样 FAILED"的假续跑),
 *   重跑失败节点或救回兄弟分支都请走 Engine.retry
 * - 节点 timeout 按 attempt 强制执行(H3): 超期先 Future.cancel(true) 中断,
 *   宽限期(2s)后仍未交信号则判弃 —— 调度器替节点落 FAILED(timeout)、整图收敛,
 *   僵尸 worker 之后的落盘被 persistGuarded 拒绝(外部副作用可能仍在跑, 节点须幂等)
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
 * 协调线程自有落盘 (超时判弃终态、剪枝 SKIPPED) 例外 (M2): 失败记 ERROR
 * {@code scheduler.persistDegraded} 后继续调度 —— 协调线程是全图唯一收敛路径, 不能被
 * 单次落盘失败击穿; 内存终态统一由 {@code persistFinal} 兜底落盘.
 */
public final class DagScheduler {

    private static final Logger log = LoggerFactory.getLogger(DagScheduler.class);

    /** worker 结束时投给协调线程的信号体, 内容无意义, 只用于唤醒. */
    private static final Object DONE_SIGNAL = new Object();

    /** store 无版本校验时的一次性 WARN 标记: 认领防御失效必须可见, 但不能刷屏. */
    private static final AtomicBoolean VERSIONLESS_WARNED = new AtomicBoolean(false);

    /** H3 超时裁决: interrupt 之后给节点体的宽限期, 仍未交信号则判弃. */
    private static final long TIMEOUT_GRACE_NANOS = TimeUnit.SECONDS.toNanos(2);

    /** 无在途截止期时的常规等待窗口, 也是 scheduler.noSignal WARN 的判定门槛. */
    private static final long NO_SIGNAL_WAIT_MS = 60_000L;

    private final StateStore store;
    private final NodeRegistry registry;
    private final RetryExecutor retryExecutor;
    private final VersionResolver versionResolver;
    private final ExecutorService executor;
    private final int parallelism;
    /** false 时 timeout 回到纯声明性元数据 (H3 之前的行为), 调度器不做任何裁决. */
    private final boolean timeoutEnforcement;

    public DagScheduler(StateStore store, NodeRegistry registry, VersionResolver versionResolver,
                        ExecutorService executor, int parallelism) {
        this(store, registry, versionResolver, executor, parallelism, true);
    }

    public DagScheduler(StateStore store, NodeRegistry registry, VersionResolver versionResolver,
                        ExecutorService executor, int parallelism, boolean timeoutEnforcement) {
        this.store = store;
        this.registry = registry;
        this.retryExecutor = new RetryExecutor(registry);
        this.versionResolver = versionResolver;
        this.executor = executor;
        this.parallelism = Math.max(1, parallelism);
        this.timeoutEnforcement = timeoutEnforcement;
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
        // H3: 在途节点从"计数"升级为"句柄表" —— 超时裁决需要 future/deadline, 放弃等待需要
        // 把僵尸 worker 从在途集合剔除而不误减计数.
        Map<String, NodeHandle> handles = new ConcurrentHashMap<>();
        BlockingQueue<Object> workerDone = new LinkedBlockingQueue<>();
        pushReady(instance, graph, ready, scheduled);

        // 流水线调度: 有空闲槽位就补节点, 不等整批. worker 结束后投信号唤醒本线程,
        // 其下游随即进入 ready 并被派发 —— 慢节点不再拖住同批快节点的下游.
        while (true) {
            if (failed.get()) {
                while (liveWorkers(handles) > 0) {
                    awaitWorkerSignal(instance, handles, workerDone, failed);
                }
                break;
            }

            int slots = parallelism - liveWorkers(handles);
            List<GraphNode> batch = new ArrayList<>();
            if (slots > 0) {
                GraphNode n;
                while (batch.size() < slots && (n = ready.poll()) != null) batch.add(n);
            }
            if (batch.isEmpty()) {
                if (liveWorkers(handles) == 0) break;
                awaitWorkerSignal(instance, handles, workerDone, failed);
                continue;
            }

            for (GraphNode node : batch) {
                if (failed.get()) break;
                NodeHandle h = new NodeHandle(node.id(), node.timeout().toMillis(), timeoutEnforcement);
                handles.put(node.id(), h);
                try {
                    h.future = executor.submit(() -> {
                        // 清掉前一个任务被 cancel(true) 后可能残留在池线程上的中断标记,
                        // 避免"上一次超时的刀"砍到本不该受影响的下一次尝试.
                        Thread.interrupted();
                        try {
                            retryExecutor.runNode(instance, graph, instance.state(), node.id(),
                                    snapshot -> persistGuarded(instance, h, snapshot));
                            if (!failed.get() && !h.abandoned.get()) {
                                markInactiveBranches(instance, graph);
                                pushReady(instance, graph, ready, scheduled);
                            }
                        } catch (Throwable t) {
                            // 接 Throwable 而非 Exception: Error 若从 lambda 逃逸会被 ExecutorService
                            // 的 Future 吞掉, 协调线程永远收不到失败信号, 只能靠 noSignal 超时兜底.
                            failed.set(true);
                            log.error("graph.nodeFailure nodeId={} cause={}", node.id(), t.toString());
                        } finally {
                            h.finished.set(true);
                            workerDone.offer(DONE_SIGNAL);
                        }
                    });
                } catch (RejectedExecutionException rejected) {
                    // 线程池已关闭: 必须撤下句柄, 否则协调线程永远等不到信号.
                    handles.remove(node.id());
                    failed.set(true);
                    log.error("graph.submitRejected instanceId={} nodeId={} cause={}",
                            instance.instanceId(), node.id(), rejected.getMessage());
                    break;
                }
            }
        }
        // 僵尸节点可能在放弃后才把 SUCCESS 写回共享实例 (内存态): 收尾前按放弃名单强制改回
        // FAILED(timeout), 让 persistFinal 落的是裁决结果. 与 persistFinal 序列化之间仅剩
        // 微秒级窗口, 磁盘侧另有 persistGuarded 拒写兜底 (见方法注释).
        reassertAbandoned(instance, handles);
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
     * 有界等待 worker 信号: 等待窗口收缩到最近的节点超时截止期 (H3), 每轮返回前做一次
     * 超时裁决 ({@link #enforceTimeouts}). 60s 无信号且无在途截止期才是 {@code noSignal}
     * 异常形态; 存在近截止期时短轮询属正常, 不刷屏.
     */
    private void awaitWorkerSignal(TaskInstance instance, Map<String, NodeHandle> handles,
                                   BlockingQueue<Object> signals, AtomicBoolean failed)
            throws InterruptedException {
        long waitMs = enforceTimeouts(instance, handles, failed);
        if (signals.poll(waitMs, TimeUnit.MILLISECONDS) == null
                && waitMs >= NO_SIGNAL_WAIT_MS && liveWorkers(handles) > 0) {
            log.warn("scheduler.noSignal instanceId={} inFlight={}",
                    instance.instanceId(), liveWorkers(handles));
        }
    }

    /**
     * 对超期的在途节点执行两步裁决, 返回下一轮建议等待毫秒数.
     * 第一拍: 超过 attempt 截止期 → WARN {@code node.timeout.interrupt} + {@code future.cancel(true)},
     * 给可响应中断的节点体面失败的机会 (走常规 markFailed 路径).
     * 第二拍: 宽限期内仍没交信号 → 判弃: 节点直接写 FAILED(timeout), 从在途集合剔除,
     * 僵尸之后的任何落盘被 {@link #persistGuarded} 拒绝.
     */
    private long enforceTimeouts(TaskInstance instance, Map<String, NodeHandle> handles, AtomicBoolean failed) {
        long now = System.nanoTime();
        long waitMs = NO_SIGNAL_WAIT_MS;
        for (NodeHandle h : handles.values()) {
            if (h.settled()) continue;
            long due = h.interruptedAtNanos < 0 ? h.deadlineNanos : h.interruptedAtNanos + TIMEOUT_GRACE_NANOS;
            if (now >= due) {
                fireNodeTimeout(instance, h, failed, now);
                if (!h.abandoned.get()) {
                    // 第一拍 interrupt 刚发出: 本轮回调里该句柄的下一到期点 = 宽限期终点,
                    // 必须立刻收缩等待窗口 —— 否则僵尸(永不交信号)会把第二拍拖满 60s 常规窗口.
                    waitMs = Math.min(waitMs, TIMEOUT_GRACE_NANOS / 1_000_000L);
                }
            } else {
                waitMs = Math.min(waitMs, Math.max(1L, (due - now) / 1_000_000L));
            }
        }
        // 本轮可能刚判弃: 已无人在途可等时窗口归零, 让主循环立刻重查收敛, 不再空等满窗口.
        if (liveWorkers(handles) == 0) return 0L;
        return waitMs;
    }

    private void fireNodeTimeout(TaskInstance instance, NodeHandle h, AtomicBoolean failed, long now) {
        if (h.interruptedAtNanos < 0) {
            h.interruptedAtNanos = now;
            log.warn("node.timeout.interrupt instanceId={} nodeId={} timeoutMs={} cause={}",
                    instance.instanceId(), h.nodeId, h.timeoutMillis,
                    "attempt exceeded declared timeout; interrupt sent, grace 2000ms");
            Future<?> f = h.future;
            if (f != null) f.cancel(true);
            return;
        }
        h.abandoned.set(true);
        failed.set(true);
        log.warn("node.timeout.abandoned instanceId={} nodeId={} timeoutMs={} cause={}",
                instance.instanceId(), h.nodeId, h.timeoutMillis,
                "no signal within grace after interrupt; node abandoned, worker thread may still be running");
        // 先让 failed 生效再落终态: 阻断僵尸 worker 的下游派发 (worker 侧同时查 h.abandoned).
        String cause = "TimeoutException: node exceeded " + h.timeoutMillis
                + "ms; interrupted and abandoned (side effects may still be running)";
        try {
            instance.mutateAndCheckpoint(() -> {
                instance.setError(h.nodeId, cause);
                instance.setNodeStatus(h.nodeId, NodeStatus.FAILED);
            }, snapshot -> persistCheckpoint(instance, snapshot));
        } catch (RuntimeException persistError) {
            // M2: 协调线程是全图唯一的收敛路径, 单次落盘失败不得把它炸掉 ——
            // 判弃已在内存生效 (abandoned + FAILED), 磁盘终态由 persistFinal 兜底.
            log.error("scheduler.persistDegraded instanceId={} nodeId={} op=timeoutAbandon cause={} "
                            + "-- terminal FAILED kept in memory; persistFinal will retry the landing",
                    instance.instanceId(), h.nodeId, persistError.toString(), persistError);
        }
    }

    /**
     * 僵尸兜底: 放弃后共享实例仍可能被僵尸 worker 翻成 SUCCESS (mutate 不受落盘拒绝影响),
     * 收尾前按放弃名单强制改回 FAILED(timeout 文本). 与 {@code persistFinal} 序列化之间
     * 残留微秒级窗口 —— 磁盘一致性由 {@link #persistGuarded} 拒写守住, 这里守返回对象内存态.
     */
    private void reassertAbandoned(TaskInstance instance, Map<String, NodeHandle> handles) {
        for (NodeHandle h : handles.values()) {
            if (!h.abandoned.get()) continue;
            if (instance.statusOf(h.nodeId) != NodeStatus.FAILED) {
                instance.setError(h.nodeId, h.causeText);
                instance.setNodeStatus(h.nodeId, NodeStatus.FAILED);
            }
        }
    }

    /**
     * 需等待的在途 worker 数 (H3 放弃语义): worker 只有没跑完且**未被放弃**才算在途 ——
     * 僵尸的最终信号既不需要也不该等 (等一个永不返回的节点会把排水循环拖成 60s/轮).
     * 原 AtomicInteger inFlight 即此语义的计数版.
     */
    private static int liveWorkers(Map<String, NodeHandle> handles) {
        int n = 0;
        for (NodeHandle h : handles.values()) if (!h.finished.get() && !h.abandoned.get()) n++;
        return n;
    }

    /**
     * worker 侧检查点 (H3): 被放弃的节点拒绝任何后续落盘 (含"超时后才跑完"的 SUCCESS 回写),
     * 每次通过检查的跃迁同时刷新本 attempt 的截止期 (心跳) —— 超时按 attempt 计,
     * 重试不会让第二个 attempt 出生在过期截止期之下.
     * M1: 本回调收到的是 monitor 内拷贝的快照副本, 落盘已在实例 monitor 之外进行.
     */
    private void persistGuarded(TaskInstance instance, NodeHandle h, TaskInstance snapshot) {
        if (h.abandoned.get()) {
            throw new NodeAbandonedException(instance.instanceId(), h.nodeId, h.timeoutMillis);
        }
        h.touchDeadline();
        persistCheckpoint(instance, snapshot);
    }

    /** per-run 在途节点句柄. 字段全 volatile: 协调线程与 worker 线程各自读写. */
    private static final class NodeHandle {
        final String nodeId;
        final long timeoutMillis;
        final String causeText;
        volatile Future<?> future;
        volatile long deadlineNanos;
        volatile long interruptedAtNanos = -1L;
        final AtomicBoolean abandoned = new AtomicBoolean(false);
        final AtomicBoolean finished = new AtomicBoolean(false);

        NodeHandle(String nodeId, long timeoutMillis, boolean enforcement) {
            this.nodeId = nodeId;
            this.timeoutMillis = timeoutMillis;
            this.causeText = "TimeoutException: node exceeded " + timeoutMillis
                    + "ms; interrupted and abandoned (side effects may still be running)";
            this.deadlineNanos = enforcement
                    ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
                    : Long.MAX_VALUE;
        }

        void touchDeadline() {
            if (deadlineNanos != Long.MAX_VALUE) {
                deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
            }
        }

        boolean settled() { return finished.get() || abandoned.get(); }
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
        instance.runExclusiveIo(() -> {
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
        });
        if (!store.supportsVersionedSave() && VERSIONLESS_WARNED.compareAndSet(false, true)) {
            log.warn("graph.versionlessStore -- StateStore 的 save(instance, v) 未做真实版本校验 "
                    + "(supportsVersionedSave()=false): "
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
            boolean arrived = false;
            boolean blocked = false;
            for (String up : upstreams) {
                GraphEdge edge = graph.edge(up, node.id());
                if (!edge.isActive(snapshot)) continue;
                NodeStatus us = instance.statusOf(up);
                if (us == NodeStatus.SUCCESS) {
                    arrived = true;
                    continue;
                }
                // M3: 已被条件剪枝的上游 (SKIPPED 且无失败标记) 意味着"该分支不会有人走了",
                // 不再阻塞汇聚节点 —— 剪枝本身就是落定, 无须再靠结构可达性启发式去猜替代路径。
                // 带 __skipped_by_failure__ 标记的 SKIPPED 不豁免: 那是失败兜底, 语义是"欠执行"。
                if (us == NodeStatus.SKIPPED && !ReservedKeys.isSkippedByFailure(instance.errorOf(up))) {
                    continue;
                }
                blocked = true;
                break;
            }
            // 有入边但没有任何活跃边: 不点火, 交给 markInactiveBranches 剪枝 (含级联);
            // 活跃边全在但一条都没走完 (尚无 SUCCESS 上游): 同样等待, 不许空转点火。
            boolean ready = !blocked && (upstreams.isEmpty() || arrived);
            if (ready && scheduled.add(node.id())) {
                queue.offer(node);
            }
        }
    }

    /**
     * 条件边剪枝 (含 M3 级联): 把"永远不会有点火机会"的 PENDING 节点置 SKIPPED (无失败标记).
     * 两类判据, 均要求全部上游已落定:
     * 1. 存在不满足的条件边 (既有语义) —— 分支未被选中;
     * 2. 级联: 没有任何活跃上游 SUCCESS (水流没到达), 且至少一条活跃边来自已剪枝上游
     *    (分支源头已死) —— 死分支的下游同样死, 迭代到不动点以覆盖多级链.
     * 缺了 2, 被剪上游的无条件下游会永远 PENDING → allReachedTerminal=false →
     * 零节点 FAILED 的整图被判 FAILED (旧版靠 isAlternativeUpstream 启发式只救多上游汇聚,
     * 单链与结构可达不成立的场景漏救且误放行, M3 修复记录见 CODE_REVIEW).
     */
    private void markInactiveBranches(TaskInstance instance, StateGraph graph) {
        Map<String, Object> snapshot = instance.state().snapshot();
        boolean changed;
        do {
            changed = false;
            for (GraphNode node : graph.nodes().values()) {
                if (instance.statusOf(node.id()) != NodeStatus.PENDING) continue;
                // 上游仍是 PENDING/RUNNING 的边应等到其落定后再判断, 避免在
                // 条件路由场景下过早剪枝(上游还没来得及把决策键写进 State). 级联同理:
                // 剪一个, 下一轮就能判它的下游, 直到不再变化.
                boolean allTerminal = true;
                boolean activeSuccess = false;
                boolean activePrunedUpstream = false;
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
                        continue;
                    }
                    if (ups == NodeStatus.SUCCESS) {
                        activeSuccess = true;
                    } else if (ups == NodeStatus.SKIPPED && !ReservedKeys.isSkippedByFailure(instance.errorOf(up))) {
                        activePrunedUpstream = true;
                    }
                }
                if (!allTerminal || activeSuccess) continue;
                if (!unsatisfiedEdges.isEmpty()) {
                    // 分支被剪掉是"静默少干活"的高发区: 把未激活的原因落到日志, 尤其是键从未被写入的情形.
                    log.warn("graph.branchPruned instanceId={} nodeId={} unsatisfiedEdges={}",
                            instance.instanceId(), node.id(), unsatisfiedEdges);
                } else if (activePrunedUpstream) {
                    log.warn("graph.branchPruned instanceId={} nodeId={} upstreamPruned=true -- "
                                    + "死分支的下游级联剪枝, 无任何活跃上游成功可点火",
                            instance.instanceId(), node.id());
                } else {
                    continue; // 活跃上游只剩 FAILED: 归因走 failed 标志与 markUnreachedAsSkipped, 不在此冒充剪枝
                }
                instance.setNodeStatus(node.id(), NodeStatus.SKIPPED);
                changed = true;
                try {
                    persist(instance);
                } catch (RuntimeException persistError) {
                    // M2: 剪枝落盘失败不该伪装成节点业务失败 (worker 会把它记进 graph.nodeFailure);
                    // 内存 SKIPPED 已生效, 由 persistFinal 统一落盘.
                    log.error("scheduler.persistDegraded instanceId={} nodeId={} op=branchPruned cause={}",
                            instance.instanceId(), node.id(), persistError.toString(), persistError);
                }
            }
        } while (changed);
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
        instance.mutateAndCheckpoint(() -> { }, snapshot -> persistCheckpoint(instance, snapshot));
    }

    /**
     * 终态检查点. 与节点边界的 {@link #persistCheckpoint} 不同: 此处已没有"需要被取消拦住的后续动作",
     * 抛出乐观锁冲突只会让终态永远落不了盘 (节点停在 RUNNING), 并把软取消变成 submit 的裸异常.
     * 因此冲突时以 store 最新快照重放版本基线后重试, 并把取消标记带回本地实例.
     * 重放基线意味着本终态覆盖并发写方的版本推进 —— 与运行中检查点一致, 前提是同一实例仅由 owner JVM 调度.
     * H2: 该前提现在可验证 —— 每次 run 以随机 ownerToken 认领实例 (见 {@link #claimOwner}),
     * 冲突快照里 holder 是别人的 token 时说明所有权已被 takeover, 终态写入必须放弃并原样抛出,
     * 否则会把接管者正在跑的进度覆盖成上一任的过期终态.
     * M1: 整个终态写在本实例 ioMutex 下执行 —— 与任何检查点落盘严格互斥,
     * 收尾写不再与在途检查点的写盘交错.
     */
    private void persistFinal(TaskInstance instance, String claimToken) {
        instance.runExclusiveIo(() -> {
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
        });
    }

    /**
     * 单次检查点写入 (M1: 写的是 monitor 内拷贝的快照副本, 本方法在实例 ioMutex 下执行).
     * expectedVersion 是最近一次成功落盘的版本; 检查点之间其他节点造成的版本增量随同一个
     * 快照一起落盘, 基线推进一律用**快照自身的版本** (不得读活实例 —— IO 期间可能有并发 touch).
     * 若遇乐观锁冲突 (跨进程取消或并发写), 重新加载检查取消标记: 已取消则抛
     * {@link com.lswq.longtask.api.exception.TaskCancelledException}
     * 让 {@link RetryExecutor} 不再做后续 checkpoint 与重试; 否则向上传播, 由调用方决策.
     */
    private void persistCheckpoint(TaskInstance instance, TaskInstance snapshot) {
        try {
            store.save(snapshot, instance.loadedVersion());
            instance.setLoadedVersion(snapshot.version());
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