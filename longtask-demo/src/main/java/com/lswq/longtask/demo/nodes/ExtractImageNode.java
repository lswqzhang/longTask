package com.lswq.longtask.demo.nodes;

import com.lswq.longtask.api.exception.RetryableException;
import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.scheduler.NodeContext;
import com.lswq.longtask.scheduler.NodeExecutor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.MarkerManager;
import org.apache.logging.log4j.ThreadContext;
import org.springframework.stereotype.Component;

/**
 * 抽取图片. 节点 ID 不同则 mode 不同, 模拟"ppt原始图" vs "aspose栅格化图".
 */
@Component("extractImageNode")
public class ExtractImageNode implements NodeExecutor {

    private static final Logger log = LogManager.getLogger(ExtractImageNode.class);

    @Override
    public NodeResult execute(State state, NodeContext ctx) {
        ThreadContext.put("instanceId", ctx.instanceId());
        ThreadContext.put("nodeId", ctx.nodeId());
        try {
            String mode = ctx.nodeId().contains("ppt_original") ? "ppt_original" : "first_pass";
            log.info("image.extract.start mode={} attempt={}", mode, ctx.attempt());
            sleep(300);

            // 故障注入: 通过 state.failExtract=true 触发 RetryableException, 配合重试策略做集成测试
            if (Boolean.TRUE.equals(state.get("failExtract"))) {
                throw new RetryableException("simulated extract failure for " + ctx.nodeId());
            }

            state.put("images_" + mode, java.util.List.of("img-1.png", "img-2.png"));
            log.info("image.extract.success mode={} count=2", mode);
            return NodeResult.empty();
        } finally {
            ThreadContext.clearAll();
        }
    }

    static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}