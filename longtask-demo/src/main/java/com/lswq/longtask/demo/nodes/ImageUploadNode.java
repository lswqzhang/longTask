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

import java.util.ArrayList;
import java.util.List;

/**
 * 上传图片. 内置故障注入开关: state.failUpload=true 抛 RetryableException.
 * 集成测试用 BAD_CASE marker 区分关键错误日志.
 */
@Component("imageUploadNode")
public class ImageUploadNode implements NodeExecutor {

    private static final Logger log = LogManager.getLogger(ImageUploadNode.class);
    private static final Marker BAD_CASE = MarkerManager.getMarker("BAD_CASE");

    @Override
    public NodeResult execute(State state, NodeContext ctx) {
        ThreadContext.put("instanceId", ctx.instanceId());
        ThreadContext.put("nodeId", ctx.nodeId());
        try {
            int fileCount;
            Object imgs = state.get("asposeImages");
            if (imgs instanceof java.util.List<?> l) {
                fileCount = l.size();
            } else {
                fileCount = 0;
            }
            log.info("upload.start fileCount={} batchId={}", fileCount, state.get("batchId"));

            Integer failTimes = state.get("failUploadTimes");
            int attempted = ctx.attempt();
            if (failTimes != null && attempted <= failTimes) {
                if (attempted >= 5) {
                    throw new IllegalStateException("simulated upload failure attempt=" + attempted);
                }
                throw new RetryableException("simulated upload failure attempt=" + attempted);
            }
            sleep(150);
            List<String> urls = new ArrayList<>();
            for (int i = 0; i < fileCount; i++) urls.add("https://cdn.example.com/" + i + ".png");
            state.put("uploadedUrls", urls);
            log.info("upload.success uploaded={}", urls.size());
            return NodeResult.empty();
        } catch (RetryableException e) {
            log.warn("upload.retry cause={} nextAttempt={}", e.getMessage(), ctx.attempt() + 1);
            throw e;
        } catch (Exception e) {
            log.error(BAD_CASE, "upload.badcase scenario=image_upload_error msg={}", e.getMessage(), e);
            throw e;
        } finally {
            ThreadContext.clearAll();
        }
    }

    static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}