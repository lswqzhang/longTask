package com.lswq.longtask.demo.nodes;

import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.scheduler.NodeContext;
import com.lswq.longtask.scheduler.NodeExecutor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;
import org.springframework.stereotype.Component;

@Component("insertImageNode")
public class InsertImageNode implements NodeExecutor {

    private static final Logger log = LogManager.getLogger(InsertImageNode.class);

    @Override
    public NodeResult execute(State state, NodeContext ctx) {
        ThreadContext.put("instanceId", ctx.instanceId());
        ThreadContext.put("nodeId", ctx.nodeId());
        try {
            log.info("insert.image.start");
            sleep(100);
            state.put("insertedDoc", "/tmp/inserted.pptx");
            log.info("insert.image.success path={}", (Object) state.get("insertedDoc"));
            return NodeResult.empty();
        } finally {
            ThreadContext.clearAll();
        }
    }

    static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}