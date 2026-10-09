package com.lswq.longtask.scheduler;

import com.lswq.longtask.api.model.SemVer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;

/**
 * 框架传给业务节点的执行上下文.
 *
 * @param instanceId   任务实例 ID
 * @param graphId      流程 ID
 * @param graphVersion 流程 SemVer
 * @param nodeId       当前节点 ID
 * @param attempt      第几次尝试(从 1 开始)
 * @param timeout      节点超时
 * @param logger       SLF4J Logger(已绑定 instanceId/nodeId MDC)
 * @param attrs        节点附加属性(预留)
 */
public record NodeContext(
        String instanceId,
        String graphId,
        SemVer graphVersion,
        String nodeId,
        int attempt,
        Duration timeout,
        Logger logger,
        Map<String, Object> attrs,
        CancellationProbe cancellationProbe
) {
    public NodeContext {
        attrs = attrs == null ? Collections.emptyMap() : Collections.unmodifiableMap(attrs);
    }

    public static NodeContext of(String instanceId, String graphId, SemVer graphVersion,
                                 String nodeId, int attempt, Duration timeout) {
        Logger log = LoggerFactory.getLogger("longtask.node." + nodeId);
        return new NodeContext(instanceId, graphId, graphVersion, nodeId, attempt, timeout, log, Collections.emptyMap(),
                () -> CancellationRegistry.isCancelled(instanceId));
    }

    public boolean cancellationRequested() {
        return cancellationProbe != null && cancellationProbe.isCancelled();
    }

    @FunctionalInterface
    public interface CancellationProbe {
        boolean isCancelled();
    }
}