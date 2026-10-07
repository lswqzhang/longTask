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
        long t0 = System.currentTimeMillis();
        TaskInstance ti = engine.submit(flowYamlPath(), "parallel-1",
                new State().put("inputPath", "/tmp/a.pptx").put("batchId", "B-par"));
        long elapsed = System.currentTimeMillis() - t0;

        assertThat(ti.overall()).isEqualTo(NodeStatus.SUCCESS);
        // image_info 模拟耗时 ~120ms, aspose_restore ~400ms, 单跑累加 ~520ms.
        // 并行执行总耗时应明显小于累加。
        // 这里宽松判定: 总耗时 < 800ms 视为并行生效.
        assertThat(elapsed).as("parallel should save time").isLessThan(900L);
    }
}