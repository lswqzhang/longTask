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

/**
 * 节点执行 + 重试封装.
 * - 抛出 RetryableException(或子类)时按 RetryPolicy 退避重试
 * - 其他异常直接终态 FAILED, 不重试
 * - 框架内部打 SLF4J 日志: node.start / node.success / node.retry / node.failed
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
        return runNode(instance, graph, sharedState, nodeId, () -> { });
    }

    public NodeResult runNode(TaskInstance instance, StateGraph graph, State sharedState,
                             String nodeId, Runnable checkpoint) throws Exception {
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
                instance.mutateAndCheckpoint(() -> {
                    if (result.stateUpdates() != null) {
                        sharedState.putAll(result.stateUpdates());
                    }
                    instance.setError(nodeId, null);
                    instance.setNodeStatus(nodeId, NodeStatus.SUCCESS);
                }, checkpoint);
                log.info("node.success nodeId={} attempt={} durationMs={}", nodeId, attempt, ms);
                clearMdc();
                return result;
            } catch (TaskCancelledException e) {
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

    private void markFailed(TaskInstance instance, String nodeId, int attempt, Throwable e, long durationMs, Runnable checkpoint) {
        String stackHash = shortHash(e);
        try {
            instance.mutateAndCheckpoint(() -> {
                instance.setError(nodeId, e.getClass().getSimpleName() + ": " + e.getMessage());
                instance.setNodeStatus(nodeId, NodeStatus.FAILED);
            }, checkpoint);
        } catch (com.lswq.longtask.api.exception.TaskCancelledException cancelled) {
            // 在 save() 检测到取消标记时, 不再覆盖节点失败状态, 直接传播取消.
            throw cancelled;
        } catch (RuntimeException persistError) {
            // checkpoint 失败但非取消场景: 记录错误, 保留节点 RUNNING/PENDING 状态,
            // 让上层 DagScheduler 决定后续动作.
            log.warn("node.failed.persist_error nodeId={} cause={}", nodeId, persistError.getMessage());
        }
        log.error("node.failed nodeId={} attempts={} durationMs={} stackHash={} cause={}",
                nodeId, attempt, durationMs, stackHash, e.getMessage(), e);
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