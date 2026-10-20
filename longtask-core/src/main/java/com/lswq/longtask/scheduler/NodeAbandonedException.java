package com.lswq.longtask.scheduler;

/**
 * 节点已被调度器按超时放弃 (H3) 后, 其残余写入共享实例检查点路径的落盘请求一律被拒绝,
 * 抛本异常。语义与 {@link com.lswq.longtask.api.exception.TaskCancelledException} 同族:
 * "让出执行权、不要再把我的状态写进 store" —— 区别只是放弃原因是超时裁决而非用户取消。
 *
 * <p>包内异常, 业务侧不需要 (也不应该) 捕获: worker lambda 的 {@code catch (Throwable)}
 * 与 {@code RetryExecutor.markFailed} 的 persistError 兜底就是它的终点。</p>
 */
final class NodeAbandonedException extends RuntimeException {

    NodeAbandonedException(String instanceId, String nodeId, long timeoutMillis) {
        super("Node write refused: nodeId=" + nodeId + " was abandoned after timeout ("
                + timeoutMillis + "ms exceeded, grace elapsed) of instance " + instanceId
                + "; terminal state already decided by the scheduler");
    }
}
