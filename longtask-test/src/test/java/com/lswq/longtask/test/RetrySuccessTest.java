package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** 前 2 次失败, 第 3 次成功 -> upload SUCCESS, 整体 SUCCESS. */
class RetrySuccessTest extends BaseEngineTest {

    @Test
    void upload_fails_twice_then_succeeds() {
        State init = new State().put("inputPath", "/tmp/a.pptx")
                .put("failUploadTimes", 2);
        TaskInstance ti = engine.submit(flowYamlPath(), "retry-success-1", init);
        assertThat(ti.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(ti.statusOf("upload_image")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(ti.attemptsOf("upload_image")).isEqualTo(3);
        assertThat(ti.statusOf("html")).isEqualTo(NodeStatus.SUCCESS);
    }
}