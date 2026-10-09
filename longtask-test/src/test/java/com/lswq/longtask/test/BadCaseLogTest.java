package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** 故障注入最终必须进入 BAD_CASE 对应的确定性失败分支。 */
class BadCaseLogTest extends BaseEngineTest {

    @Test
    void exhaustedUploadAttemptsReachFailedTerminalState() {
        TaskInstance ti = engine.submit(flowYamlPath(), "bad-1",
                new State().put("failUploadTimes", 99));

        assertThat(ti.overall()).isEqualTo(NodeStatus.FAILED);
        assertThat(ti.statusOf("upload_image")).isEqualTo(NodeStatus.FAILED);
        assertThat(ti.attemptsOf("upload_image")).isEqualTo(5);
        assertThat(ti.errorOf("upload_image")).contains("simulated upload failure attempt=5");
    }
}
