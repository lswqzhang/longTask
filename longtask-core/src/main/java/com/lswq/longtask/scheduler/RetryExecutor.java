package com.lswq.longtask.scheduler;

import com.lswq.longtask.api.exception.RetryableException;
import com.lswq.longtask.api.exception.TaskCancelledException;
import com.lswq.longtask.api.model.GraphNode;
import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.RetryPolicy;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.StateGraph;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.api.spi.NodeRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.util.HexFormat;
import java.util.function.Consumer;

/**
 * 节点执行 + 重试封装.
 * - 抛出 RetryableException(或子类)时按 RetryPolicy 退避重试
 * - 其他异常直接终态 FAILED, 不重试
 * - 框架内部打 SLF4J 日志: node.start / node.success / node.retry / node.failed
 * - 检查点落盘失败(M2): 一律 ERROR 级可见, 不再静默 WARN;
 *   节点体成功但检查点写不进 = 判 FAILED 并写明 persist 归因 (见 node.success.persist_error)
 *
 * <h2>集群 / per-JVM owner-only</h2>
 *
 * 本类为 per-JVM 实例, 通过 SLF4J MDC (instanceId / graphId / graphVersion /
 * nodeId / attempt) 维护节点级日志上下文, MDC 是 thread-local, 不会跨线程传播.
 * 同一 JVM 内多线程 worker 可并发调用; 跨 JVM 之间不通过本类协调, 业务侧应通过
 * 共享 {@link com.lswq.longtask.api.spi.StateStore} 与派发器保证单 JVM 拥有.
 */
public final class RetryExecutor {

    private static final Logger log = LoggerFactory.getLogger(RetryExecutor.class);

    private final NodeRegistry registry;

    public RetryExecutor(NodeRegistry registry) {
        this.registry = registry;
    }

    /**
     * 执行指定 ID 的节点一次完整流程(含重试).
     * 成功: 节点 SUCCESS + 返回 NodeResult; 失败: 抛异常, 节点已被置为 FAILED.
     */
    public NodeResult runNode(TaskInstance instance, StateGraph graph, State sharedState, String nodeId) throws Exception {
        return runNode(instance, graph, sharedState, nodeId, snapshot -> { });
    }

    /**
     * @param checkpoint 检查点回调, 收到本次跃迁后的不可变快照副本 (M1) —— 落盘在实例
     *                   monitor 之外、实例 IO 串行锁之内完成, 回调不得反向持有 monitor.
     */
    public NodeResult runNode(TaskInstance instance, StateGraph graph, State sharedState,
                              String nodeId, Consumer<TaskInstance> checkpoint) throws Exception {
        GraphNode node = graph.node(nodeId);
        RetryPolicy policy = node.retry();
        int maxAttempts = policy.maxAttempts();

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            if (CancellationRegistry.isCancelled(instance.instanceId())) {
                throw new TaskCancelledException(instance.instanceId(), nodeId);
            }
            final int currentAttempt = attempt;
            instance.mutateAndCheckpoint(() -> {
                instance.setNodeStatus(nodeId, NodeStatus.RUNNING);
                instance.setAttempts(nodeId, currentAttempt);
            }, checkpoint);
            NodeContext ctx = NodeContext.of(
                    instance.instanceId(),
                    instance.graphId(),
                    instance.graphVersion(),
                    nodeId,
                    attempt,
                    node.timeout()
            );
            putMdc(instance, nodeId, attempt);
            log.info("node.start nodeId={} attempt={} timeoutMs={} maxAttempts={}",
                    nodeId, attempt, node.timeout().toMillis(), maxAttempts);
            long t0 = System.nanoTime();
            try {
                NodeExecutor exec = registry.get(node.type());
                NodeResult result = exec.execute(sharedState, ctx);
                long ms = (System.nanoTime() - t0) / 1_000_000L;
                try {
                    instance.mutateAndCheckpoint(() -> {
                        if (result.stateUpdates() != null) {
                            sharedState.putAll(result.stateUpdates());
                        }
                        instance.setError(nodeId, null);
                        instance.setNodeStatus(nodeId, NodeStatus.SUCCESS);
                    }, checkpoint);
                } catch (TaskCancelledException cancelled) {
                    // 检查点检出取消标记: 取消语义原样传播, 不做 persist 归因.
                    throw cancelled;
                } catch (RuntimeException persistError) {
                    // M2: 节点体已成功, 但 SUCCESS 检查点落不下去 —— 写不进盘的成功无法对
                    // resume 负责, 仍 fail-fast 判 FAILED, 但归因写清是 persist 失败而非业务失败.
                    // 注意 stateUpdates 已进共享 State (mutation 先于落盘执行), 本节点 resume
                    // 重跑会再 putAll 一遍 —— 业务必须幂等 (见 DESIGN「检查点失败语义」).
                    log.error("node.success.persist_error instanceId={} nodeId={} attempt={} cause={} "
                                    + "-- node succeeded but checkpoint not persisted; marking FAILED",
                            instance.instanceId(), nodeId, currentAttempt, persistError.toString(), persistError);
                    markFailed(instance, nodeId, currentAttempt, persistError, ms, checkpoint,
                            "CheckpointPersistException: node succeeded but checkpoint persist failed: "
                                    + persistError.getClass().getSimpleName() + ": " + persistError.getMessage());
                    throw new CheckpointPersistFailure(persistError);
                }
                log.info("node.success nodeId={} attempt={} durationMs={}", nodeId, attempt, ms);
                clearMdc();
                return result;
            } catch (TaskCancelledException e) {
                clearMdc();
                throw e;
            } catch (CheckpointPersistFailure e) {
                // 成功路径已完成 FAILED 落盘归因, 这里只传播, 不得再进 markFailed 业务分支.
                clearMdc();
                throw e;
            } catch (RetryableException e) {
                long ms = (System.nanoTime() - t0) / 1_000_000L;
                if (attempt >= maxAttempts) {
                    markFailed(instance, nodeId, attempt, e, ms, checkpoint);
                    clearMdc();
                    throw e;
                }
                long backoff = policy.backoffMillis(attempt);
                log.warn("node.retry nodeId={} attempt={} nextAttempt={} backoffMs={} cause={}",
                        nodeId, attempt, attempt + 1, backoff, e.getMessage());
                if (backoff > 0) Thread.sleep(backoff);
            } catch (Throwable e) {
                // Error (NoClassDefFoundError / StackOverflowError 等) 同样要落终态:
                // 若只接 Exception, 它会穿过 worker 的 Future 被静默丢弃, 节点永远停在 RUNNING.
                // Error 不参与重试, 与业务异常一样直接 FAILED.
                long ms = (System.nanoTime() - t0) / 1_000_000L;
                markFailed(instance, nodeId, attempt, e, ms, checkpoint);
                clearMdc();
                throw e;
            }
        }
        // 不可达分支, 编译期保留以满足签名
        throw new IllegalStateException("unreachable: retry loop exited without result");
    }

    private void markFailed(TaskInstance instance, String nodeId, int attempt, Throwable e,
                            long durationMs, Consumer<TaskInstance> checkpoint) {
        markFailed(instance, nodeId, attempt, e, durationMs, checkpoint,
                e.getClass().getSimpleName() + ": " + e.getMessage());
    }

    /**
     * @param errorText 写入 {@code nodeErrors[nodeId]} 的终态文案. 成功路径 (M2) 用它把
     *                  "检查点落盘失败" 与业务失败区分开.
     */
    private void markFailed(TaskInstance instance, String nodeId, int attempt, Throwable e,
                            long durationMs, Consumer<TaskInstance> checkpoint, String errorText) {
        String stackHash = shortHash(e);
        try {
            instance.mutateAndCheckpoint(() -> {
                instance.setError(nodeId, errorText);
                instance.setNodeStatus(nodeId, NodeStatus.FAILED);
            }, checkpoint);
        } catch (com.lswq.longtask.api.exception.TaskCancelledException cancelled) {
            // 在 save() 检测到取消标记时, 不再覆盖节点失败状态, 直接传播取消.
            throw cancelled;
        } catch (RuntimeException persistError) {
            // M2: mutation 在 checkpoint 抛出前已执行 —— 内存侧已是 FAILED, 只是没落到盘上.
            // 终态依赖 DagScheduler.persistFinal 收尾统一落盘; 若那也失败, 磁盘会停在
            // RUNNING/PENDING, resume 时 recoverInterrupted 复位重跑, error 文案只剩本日志可查,
            // 所以必须 ERROR 级并带全上下文, 不能像旧版一样用 WARN 吞掉.
            log.error("node.failed.persist_error instanceId={} nodeId={} attempt={} cause={} "
                            + "-- FAILED kept in memory only; persistFinal is the last chance to land it",
                    instance.instanceId(), nodeId, attempt, persistError.toString(), persistError);
        }
        log.error("node.failed nodeId={} attempts={} durationMs={} stackHash={} cause={}",
                nodeId, attempt, durationMs, stackHash, e.getMessage(), e);
    }

    /**
     * M2 内部包装: 节点体成功但检查点落盘失败. 仅用于让 runNode 的外层归因链把这条路径
     * 与业务异常区分开 (不进 markFailed 业务分支), 不对外抛出到包外.
     */
    private static final class CheckpointPersistFailure extends RuntimeException {
        CheckpointPersistFailure(Throwable cause) {
            super(cause);
        }
    }

    private static String shortHash(Throwable e) {
        int h = (e.getClass().getName() + ":" + e.getMessage()).hashCode();
        return HexFormat.of().toHexDigits(h);
    }

    private static void putMdc(TaskInstance instance, String nodeId, int attempt) {
        MDC.put("instanceId", instance.instanceId() == null ? "" : instance.instanceId());
        MDC.put("graphId", instance.graphId() == null ? "" : instance.graphId());
        MDC.put("graphVersion", instance.graphVersion() == null ? "" : instance.graphVersion().toString());
        MDC.put("nodeId", nodeId);
        MDC.put("attempt", String.valueOf(attempt));
    }

    private static void clearMdc() {
        MDC.remove("instanceId");
        MDC.remove("graphId");
        MDC.remove("graphVersion");
        MDC.remove("nodeId");
        MDC.remove("attempt");
    }
}