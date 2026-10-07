package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** 注入自定义 StateStore(SPI 可替换) -> 框架应当用我们的 InMemoryStateStore. */
class CustomStateStoreTest extends BaseEngineTest {

    @Test
    void engine_uses_injected_state_store() {
        State init = new State().put("inputPath", "/tmp/a.pptx");
        TaskInstance ti = engine.submit(flowYamlPath(), "store-1", init);
        assertThat(ti.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(store.size()).isEqualTo(1);
        // 默认 JsonFileStateStore 没有被实例化, 我们的 store 应当持有最新状态
        assertThat(store.load("store-1")).isPresent();
        assertThat(store.load("store-1").get().statusOf("html")).isEqualTo(NodeStatus.SUCCESS);
    }
}