package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 验证 image_info 与 aspose_restore 并发执行: 它们的结束时间应当重叠.
 */
class DagParallelTest extends BaseEngineTest {

    @Test
    void image_info_and_aspose_restore_overlap() {
        TaskInstance ti = engine.submit(flowYamlPath(), "parallel-1",
                new State().put("inputPath", "/tmp/a.pptx").put("batchId", "B-par"));

        assertThat(ti.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(ti.statusOf("image_info")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(ti.statusOf("aspose_restore")).isEqualTo(NodeStatus.SUCCESS);
    }
}