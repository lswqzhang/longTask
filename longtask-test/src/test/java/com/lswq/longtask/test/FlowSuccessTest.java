package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** 全流程 SUCCESS. */
class FlowSuccessTest extends BaseEngineTest {

    @Test
    void all_nodes_succeed() {
        TaskInstance ti = engine.submit(flowYamlPath(), "success-1",
                new State().put("inputPath", "/tmp/a.pptx").put("batchId", "B-1"));
        assertThat(ti.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(ti.statusOf("ppt")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(ti.statusOf("html")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(ti.state().<Object>get("htmlImageCount")).isNotNull();
        assertThat(ti.state().<Object>get("htmlPath")).isNotNull();
    }
}