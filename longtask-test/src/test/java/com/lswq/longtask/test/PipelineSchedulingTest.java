package com.lswq.longtask.test;

import com.lswq.longtask.api.LongTaskEngine;
import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.engine.DefaultLongTaskEngine;
import com.lswq.longtask.internal.DefaultVersionResolver;
import com.lswq.longtask.test.store.InMemoryStateStore;
import com.lswq.longtask.test.store.SimpleNodeRegistry;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 调度必须流水线化: 慢节点不得把同批快节点的下游拖到自己的终点之后.
 */
class PipelineSchedulingTest {

    private static final String YAML = """
            version: "1.0.0"
            id: pipeline-flow
            entry: slow
            nodes:
              - { id: slow, type: slowNode }
              - { id: fast, type: fastNode }
              - { id: after, type: afterNode }
            edges:
              - { from: fast, to: after }
            """;

    @Test
    void downstream_of_fast_node_starts_while_slow_sibling_still_running() throws Exception {
        Map<String, Long> endNanos = new ConcurrentHashMap<>();
        SimpleNodeRegistry registry = new SimpleNodeRegistry();
        registry.register("slowNode", (state, ctx) -> {
            TimeUnit.MILLISECONDS.sleep(400);
            endNanos.put("slow", System.nanoTime());
            return NodeResult.empty();
        });
        registry.register("fastNode", (state, ctx) -> NodeResult.empty());
        registry.register("afterNode", (state, ctx) -> {
            endNanos.put("after", System.nanoTime());
            return NodeResult.empty();
        });

        Path yaml = Files.createTempFile("pipeline-flow", ".yaml");
        Files.writeString(yaml, YAML);

        ExecutorService nodePool = Executors.newFixedThreadPool(3);
        LongTaskEngine engine = new DefaultLongTaskEngine(new InMemoryStateStore(), registry,
                new DefaultVersionResolver(), nodePool, 3);

        TaskInstance ti = engine.submit(yaml.toString(), "pipeline-1", new State());

        assertThat(ti.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(endNanos).containsKeys("slow", "after");
        assertThat(endNanos.get("after"))
                .as("after 应在 slow 结束之前就跑完, 否则调度仍在等整批屏障")
                .isLessThan(endNanos.get("slow"));

        nodePool.shutdownNow();
        Files.deleteIfExists(yaml);
    }
}
