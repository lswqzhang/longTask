package com.lswq.longtask.test;

import com.lswq.longtask.api.LongTaskEngine;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.engine.DefaultLongTaskEngine;
import com.lswq.longtask.internal.DefaultVersionResolver;
import com.lswq.longtask.test.store.InMemoryStateStore;
import com.lswq.longtask.test.store.SimpleNodeRegistry;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * submitAsync 的外层包装任务不得占用节点 worker 池, 否则并发提交数达到池大小时自死锁.
 */
class AsyncSubmitIsolationTest {

    private static final int POOL_SIZE = 4;
    private static final int SUBMITS = 4;

    private static final String YAML = """
            version: "1.0.0"
            id: async-flow
            entry: slow
            nodes:
              - { id: slow, type: slowNode }
            """;

    @Test
    void concurrent_submitAsync_does_not_starve_node_workers() throws Exception {
        SimpleNodeRegistry registry = new SimpleNodeRegistry();
        registry.register("slowNode", (state, ctx) -> {
            TimeUnit.MILLISECONDS.sleep(100);
            return NodeResult.empty();
        });

        Path yaml = Files.createTempFile("async-flow", ".yaml");
        Files.writeString(yaml, YAML);

        ExecutorService nodePool = Executors.newFixedThreadPool(POOL_SIZE);
        LongTaskEngine engine = new DefaultLongTaskEngine(new InMemoryStateStore(), registry,
                new DefaultVersionResolver(), nodePool, POOL_SIZE);

        List<Future<TaskInstance>> futures = new ArrayList<>();
        for (int i = 0; i < SUBMITS; i++) {
            futures.add(engine.submitAsync(yaml.toString(), "async-" + i, new State()));
        }

        for (int i = 0; i < SUBMITS; i++) {
            TaskInstance ti = futures.get(i).get(15, TimeUnit.SECONDS);
            assertThat(ti.overall()).isEqualTo(NodeStatus.SUCCESS);
        }

        nodePool.shutdownNow();
        Files.deleteIfExists(yaml);
    }
}
