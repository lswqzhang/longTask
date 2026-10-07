package com.lswq.longtask.demo.nodes;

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
 * 加载 PPT 文件.
 */
@Component("pptLoadNode")
public class PptLoadNode implements NodeExecutor {

    private static final Logger log = LogManager.getLogger(PptLoadNode.class);

    @Override
    public NodeResult execute(State state, NodeContext ctx) {
        ThreadContext.put("instanceId", ctx.instanceId());
        ThreadContext.put("nodeId", ctx.nodeId());
        try {
            String inputPath = state.get("inputPath");
            log.info("ppt.load.start inputPath={}", inputPath);
            // 模拟读取耗时
            sleep(200);
            state.put("pptBytes", "fake-bytes-" + System.currentTimeMillis());
            log.info("ppt.load.success sizeBytes={}", state.<String>get("pptBytes").length());
            return NodeResult.empty();
        } finally {
            ThreadContext.clearAll();
        }
    }

    static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}