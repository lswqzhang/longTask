package com.lswq.longtask.test;

import com.lswq.longtask.api.LongTaskEngine;
import com.lswq.longtask.api.model.Backoff;
import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.RetryPolicy;
import com.lswq.longtask.api.model.SemVer;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.StateGraph;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.engine.DefaultLongTaskEngine;
import com.lswq.longtask.internal.DefaultVersionResolver;
import com.lswq.longtask.parser.YamlGraphParser;
import com.lswq.longtask.test.store.InMemoryStateStore;
import com.lswq.longtask.test.store.SimpleNodeRegistry;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;

import static org.assertj.core.api.Assertions.assertThat;

/** 图级默认 timeout / retry 的 fallback, 以及节点级声明的覆盖. */
class GraphDefaultsTest {

    private static final String YAML = """
            version: "1.0.0"
            id: defaults-flow
            entry: plain
            nodes:
              - { id: plain, type: plainNode }
              - id: explicit
                type: explicitNode
                timeout: 7000
                retry:
                  maxAttempts: 4
                  intervalMs: 250
                  backoff: EXPONENTIAL
            """;

    @Test
    void parser_applies_configured_defaults_and_respects_node_overrides() {
        YamlGraphParser parser = new YamlGraphParser(
                Duration.ofSeconds(30), new RetryPolicy(2, 500L, Backoff.FIXED));

        StateGraph graph = parser.parse(YAML);

        assertThat(graph.node("plain").timeout()).isEqualTo(Duration.ofSeconds(30));
        assertThat(graph.node("plain").retry()).isEqualTo(new RetryPolicy(2, 500L, Backoff.FIXED));

        assertThat(graph.node("explicit").timeout()).isEqualTo(Duration.ofSeconds(7));
        assertThat(graph.node("explicit").retry())
                .isEqualTo(new RetryPolicy(4, 250L, Backoff.EXPONENTIAL));
    }

    @Test
    void no_arg_parser_keeps_legacy_defaults() {
        StateGraph graph = new YamlGraphParser().parse(YAML);

        assertThat(graph.node("plain").timeout()).isEqualTo(Duration.ofMinutes(5));
        assertThat(graph.node("plain").retry()).isEqualTo(RetryPolicy.NONE);
    }

    @Test
    void engine_routes_injected_defaults_into_node_context() throws Exception {
        // 每个节点把框架给自己的 timeout 写回 State, 证明配置真的流到了执行期.
        Map<String, String> observed = new ConcurrentHashMap<>();
        SimpleNodeRegistry registry = new SimpleNodeRegistry();
        registry.register("plainNode", (state, ctx) -> {
            observed.put(ctx.nodeId(), String.valueOf(ctx.timeout()));
            return NodeResult.empty();
        });
        registry.register("explicitNode", (state, ctx) -> {
            observed.put(ctx.nodeId(), String.valueOf(ctx.timeout()));
            return NodeResult.empty();
        });

        Path yaml = Files.createTempFile("defaults-flow", ".yaml");
        Files.writeString(yaml, YAML);

        ThreadPoolExecutor exec = (ThreadPoolExecutor) Executors.newFixedThreadPool(2);
        LongTaskEngine engine = new DefaultLongTaskEngine(new InMemoryStateStore(), registry,
                new DefaultVersionResolver(), exec, 2,
                new YamlGraphParser(Duration.ofSeconds(11), RetryPolicy.NONE));

        TaskInstance ti = engine.submit(yaml.toString(), "defaults-1", new State());

        assertThat(ti.overall()).isEqualTo(com.lswq.longtask.api.model.NodeStatus.SUCCESS);
        assertThat(observed).containsEntry("plain", "PT11S");          // 来自图级默认
        assertThat(observed).containsEntry("explicit", "PT7S");        // 节点级覆盖生效
        assertThat(ti.graphVersion()).isEqualTo(SemVer.parse("1.0.0"));
    }
}
