package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 中途"崩溃"模拟: 先跑一次让 extract_aspose_raster SUCCESS,
 * 然后人为把 upload_image 标记为 PENDING, 调 resume() 续跑.
 */
class ResumeTest extends BaseEngineTest {

    @Test
    void resume_after_upload_pending() {
        State init = new State().put("inputPath", "/tmp/a.pptx");
        engine.submit(flowYamlPath(), "resume-1", init);

        TaskInstance saved = store.load("resume-1").orElseThrow();
        assertThat(saved.overall()).isEqualTo(NodeStatus.SUCCESS);

        // 模拟"upload 还没跑就崩溃": 把 upload / html / overall 改回 PENDING
        saved.setNodeStatus("upload_image", NodeStatus.PENDING);
        saved.setNodeStatus("html", NodeStatus.PENDING);
        saved.setAttempts("upload_image", 0);
        saved.setError("upload_image", null);
        saved.setOverall(NodeStatus.PENDING);
        store.save(saved);

        // 续跑
        TaskInstance resumed = engine.resume("resume-1");
        assertThat(resumed.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(resumed.statusOf("extract_aspose_raster")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(resumed.statusOf("upload_image")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(resumed.statusOf("html")).isEqualTo(NodeStatus.SUCCESS);
    }

    // H1: FAILED 是终态, pushReady 不重排它. 修复前: 类头注释声称"续跑 FAILED 节点",
    // 而代码空转一圈原样落回 FAILED, 与静默失败不可区分. 修复后: resume 入口对残余 FAILED
    // 节点硬拒绝 (IllegalStateException), 且拒绝零副作用 —— 不动 store、不改状态;
    // 重跑失败节点用 retry (定向闭包语义由 SkippedProvenanceTest 钉住, 此处再钉整图收敛).
    @Test
    void resume_refuses_failed_nodes_and_retry_finishes_the_graph(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("fail-then-retry.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: fail-then-retry
            entry: a
            nodes:
              - { id: a, type: flakyNode }
              - { id: b, type: tailNode }
            edges:
              - { from: a, to: b }
            """);
        AtomicBoolean shouldFail = new AtomicBoolean(true);
        registry.register("flakyNode", (state, ctx) -> {
            if (shouldFail.getAndSet(false)) throw new IllegalStateException("transient boom");
            return NodeResult.success();
        });
        registry.register("tailNode", (state, ctx) -> NodeResult.success());

        TaskInstance first = engine.submit(yaml.toString(), "fail-retry-1", new State());
        assertThat(first.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(first.statusOf("a")).isEqualTo(NodeStatus.FAILED);
        assertThat(first.errorOf("b")).startsWith(com.lswq.longtask.api.model.ReservedKeys.SKIPPED_BY_FAILURE);

        assertThatThrownBy(() -> engine.resume("fail-retry-1"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("FAILED terminal nodes [a]")
                .hasMessageContaining("retry(instanceId, nodeId)");
        // 拒绝必须零副作用: store 原样, a 仍 FAILED、b 仍带标记 SKIPPED, error 未被抹掉.
        TaskInstance untouched = store.load("fail-retry-1").orElseThrow();
        assertThat(untouched.statusOf("a")).isEqualTo(NodeStatus.FAILED);
        assertThat(untouched.errorOf("a")).contains("transient boom");
        assertThat(untouched.statusOf("b")).isEqualTo(NodeStatus.SKIPPED);

        // 合法出路: retry 复位 a 及其下游, b 的过期 SKIPPED 标记被清, 整图收敛.
        TaskInstance retried = engine.retry("fail-retry-1", "a");
        assertThat(retried.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(retried.statusOf("b")).isEqualTo(NodeStatus.SUCCESS);
    }
}