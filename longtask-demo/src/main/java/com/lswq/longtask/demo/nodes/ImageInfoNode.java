package com.lswq.longtask.demo.nodes;

import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.scheduler.NodeContext;
import com.lswq.longtask.scheduler.NodeExecutor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Component("imageInfoNode")
public class ImageInfoNode implements NodeExecutor {

    private static final Logger log = LogManager.getLogger(ImageInfoNode.class);

    @Override
    public NodeResult execute(State state, NodeContext ctx) {
        ThreadContext.put("instanceId", ctx.instanceId());
        ThreadContext.put("nodeId", ctx.nodeId());
        try {
            log.info("image.info.start");
            sleep(120);
            List<String> imgs = state.get("images_ppt_original");
            Map<String, Object> meta = new LinkedHashMap<>();
            meta.put("count", imgs == null ? 0 : imgs.size());
            meta.put("source", "ppt_original");
            state.put("imageMeta", meta);
            log.info("image.info.success count={}", meta.get("count"));
            return NodeResult.empty();
        } finally {
            ThreadContext.clearAll();
        }
    }

    static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}