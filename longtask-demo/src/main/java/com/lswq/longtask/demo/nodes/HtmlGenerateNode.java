package com.lswq.longtask.demo.nodes;

import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.scheduler.NodeContext;
import com.lswq.longtask.scheduler.NodeExecutor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;
import org.springframework.stereotype.Component;

import java.util.List;

@Component("htmlGenerateNode")
public class HtmlGenerateNode implements NodeExecutor {

    private static final Logger log = LogManager.getLogger(HtmlGenerateNode.class);

    @Override
    public NodeResult execute(State state, NodeContext ctx) {
        ThreadContext.put("instanceId", ctx.instanceId());
        ThreadContext.put("nodeId", ctx.nodeId());
        try {
            log.info("html.generate.start");
            sleep(100);
            List<String> urls = state.get("uploadedUrls");
            state.put("htmlPath", "/tmp/out.html");
            state.put("htmlImageCount", urls == null ? 0 : urls.size());
            log.info("html.generate.success path={} imageCount={}",
                    (Object) state.get("htmlPath"), state.get("htmlImageCount"));
            return NodeResult.empty();
        } finally {
            ThreadContext.clearAll();
        }
    }

    static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}