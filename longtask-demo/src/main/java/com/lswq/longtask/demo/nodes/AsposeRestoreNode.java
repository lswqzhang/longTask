package com.lswq.longtask.demo.nodes;

import com.lswq.longtask.api.exception.RetryableException;
import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.scheduler.NodeContext;
import com.lswq.longtask.scheduler.NodeExecutor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.Marker;
import org.apache.logging.log4j.MarkerManager;
import org.apache.logging.log4j.ThreadContext;
import org.springframework.stereotype.Component;

/**
 * Aspose 还原. 与 imageInfoNode 并行执行.
 */
@Component("asposeRestoreNode")
public class AsposeRestoreNode implements NodeExecutor {

    private static final Logger log = LogManager.getLogger(AsposeRestoreNode.class);

    @Override
    public NodeResult execute(State state, NodeContext ctx) {
        ThreadContext.put("instanceId", ctx.instanceId());
        ThreadContext.put("nodeId", ctx.nodeId());
        try {
            log.info("aspose.restore.start attempt={}", ctx.attempt());
            // 故意做得较慢, 便于测试并行
            sleep(400);
            if (Boolean.TRUE.equals(state.get("failAspose"))) {
                throw new RetryableException("simulated aspose failure");
            }
            state.put("restoredPath", "/tmp/restored.pptx");
            log.info("aspose.restore.success outputPath={}", (Object) state.get("restoredPath"));
            return NodeResult.empty();
        } finally {
            ThreadContext.clearAll();
        }
    }

    static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}