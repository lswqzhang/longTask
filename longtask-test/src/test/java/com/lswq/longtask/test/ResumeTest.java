package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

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
}