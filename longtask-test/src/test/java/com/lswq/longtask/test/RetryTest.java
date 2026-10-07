package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** upload_image 5 次重试均失败 -> 整体 FAILED, attempts=5. */
class RetryTest extends BaseEngineTest {

    @Test
    void upload_fails_all_retries_then_instance_failed() {
        State init = new State().put("inputPath", "/tmp/a.pptx")
                .put("failUploadTimes", 99);   // 远超 maxAttempts=5
        TaskInstance ti = engine.submit(flowYamlPath(), "retry-1", init);
        assertThat(ti.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(ti.statusOf("upload_image")).isEqualTo(NodeStatus.FAILED);
        assertThat(ti.attemptsOf("upload_image")).isEqualTo(5);
        // 上游 SKIPPED: extract_aspose_raster SUCCESS, 但 upload_image 失败 -> html 应被 SKIPPED
        assertThat(ti.statusOf("html")).isEqualTo(NodeStatus.SKIPPED);
    }
}