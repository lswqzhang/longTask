package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * M3 固化: 替代上游启发式被替换为"死分支精确传播"之后钉住四类行为 ——
 * 菱形汇聚照常点火(启发式的初衷)、误放行复现(结构可达但条件不成立的伪替代路径,
 * 下游必须严格等真依赖)、死分支单链级联剪枝(旧版零 FAILED 却整图 FAILED)、
 * 级联剪枝结果 resume 后保持原样。
 */
class AlternativeUpstreamTest extends BaseEngineTest {

    /** 菱形汇聚: cvq→fin 条件 PASS, cvq→degrade 条件 FAIL, degrade→fin 无条件. verdict=PASS 时
     *  degrade 被剪, fin 靠"已剪枝上游不阻塞"点火 —— 这正是旧启发式要保护的形态。 */
    @Test
    void diamond_join_fires_after_sibling_branch_pruned(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("diamond.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: diamond-join
            entry: route
            nodes:
              - { id: route, type: routeNode }
              - { id: cvq, type: okNode }
              - { id: degrade, type: degradeNode }
              - { id: fin, type: finNode }
            edges:
              - { from: route, to: cvq }
              - { from: cvq, to: fin, condition: { stateKey: verdict, equals: PASS } }
              - { from: cvq, to: degrade, condition: { stateKey: verdict, equals: FAIL } }
              - { from: degrade, to: fin }
            """);
        AtomicInteger degradeRuns = new AtomicInteger();
        AtomicInteger finRuns = new AtomicInteger();
        registry.register("routeNode", (state, ctx) -> NodeResult.of(Map.of("verdict", "PASS")));
        registry.register("okNode", (state, ctx) -> NodeResult.success());
        registry.register("degradeNode", (state, ctx) -> {
            degradeRuns.incrementAndGet();
            return NodeResult.success();
        });
        registry.register("finNode", (state, ctx) -> {
            finRuns.incrementAndGet();
            return NodeResult.success();
        });

        TaskInstance done = engine.submit(yaml.toString(), "diamond-join-1", new State());

        assertThat(done.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(done.statusOf("degrade")).isEqualTo(NodeStatus.SKIPPED);
        assertThat(done.errorOf("degrade")).isNull(); // 剪枝, 不写失败标记
        assertThat(done.statusOf("fin")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(degradeRuns).hasValue(0);
        assertThat(finRuns).hasValue(1);
    }

    /** 误放行复现: o→u 的条件边当前不满足, 但结构上 o 可达 u —— 旧启发式把 u 判成"替代上游",
     *  fin 在 u 还是 PENDING 时点火。修复后 u 走 w 的真实依赖必须严格先行。 */
    @Test
    void structurally_reachable_but_unsatisfied_upstream_still_blocks_dispatch(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("misfire.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: misfire-guard
            entry: e
            nodes:
              - { id: e, type: okNode }
              - { id: o, type: okNode }
              - { id: w, type: slowNode }
              - { id: u, type: uNode }
              - { id: n, type: nNode }
            edges:
              - { from: e, to: o }
              - { from: e, to: w }
              - { from: o, to: u, condition: { stateKey: never_written, equals: X } }
              - { from: w, to: u }
              - { from: u, to: n }
              - { from: o, to: n }
            """);
        AtomicInteger nRuns = new AtomicInteger();
        registry.register("okNode", (state, ctx) -> NodeResult.success());
        registry.register("slowNode", (state, ctx) -> {
            Thread.sleep(300);
            return NodeResult.success();
        });
        registry.register("uNode", (state, ctx) -> NodeResult.of(Map.of("u_done", "yes")));
        registry.register("nNode", (state, ctx) -> {
            // 旧启发式在此刻看到的是 null: o 一 SUCCESS, n 就被"替代上游"判词放行。
            assertThat((Object) state.get("u_done")).isEqualTo("yes");
            nRuns.incrementAndGet();
            return NodeResult.success();
        });

        TaskInstance done = engine.submit(yaml.toString(), "misfire-guard-1", new State());

        assertThat(done.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(done.statusOf("u")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(done.statusOf("n")).isEqualTo(NodeStatus.SUCCESS);
        assertThat(nRuns).hasValue(1);
    }

    /** 死分支单链: reject 被剪后, 其无条件下游 tail/tail2 旧版永远 PENDING —— 零节点 FAILED
     *  却整图判 FAILED。修复为级联剪枝: 死分支的纯下游同样置 SKIPPED(无标记), 整图收敛 SUCCESS。 */
    @Test
    void pruned_chain_cascades_and_graph_converges_success(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("dead-chain.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: dead-chain
            entry: route
            nodes:
              - { id: route, type: routeNode }
              - { id: pass, type: passNode }
              - { id: reject, type: rejectNode }
              - { id: tail, type: tailNode }
              - { id: tail2, type: tailNode }
            edges:
              - { from: route, to: pass, condition: { stateKey: verdict, equals: GO } }
              - { from: route, to: reject, condition: { stateKey: verdict, equals: STOP } }
              - { from: reject, to: tail }
              - { from: tail, to: tail2 }
            """);
        AtomicInteger tailRuns = new AtomicInteger();
        registry.register("routeNode", (state, ctx) -> NodeResult.of(Map.of("verdict", "GO")));
        registry.register("passNode", (state, ctx) -> NodeResult.success());
        registry.register("rejectNode", (state, ctx) -> NodeResult.success());
        registry.register("tailNode", (state, ctx) -> {
            tailRuns.incrementAndGet();
            return NodeResult.success();
        });

        TaskInstance done = engine.submit(yaml.toString(), "dead-chain-1", new State());

        assertThat(done.overall()).isEqualTo(NodeStatus.SUCCESS); // 旧版: FAILED
        assertThat(done.statusOf("reject")).isEqualTo(NodeStatus.SKIPPED);
        assertThat(done.statusOf("tail")).isEqualTo(NodeStatus.SKIPPED);
        assertThat(done.statusOf("tail2")).isEqualTo(NodeStatus.SKIPPED);
        assertThat(done.errorOf("tail")).isNull(); // 级联剪枝同属"分支未走", 不写失败标记
        assertThat(tailRuns).hasValue(0);
    }

    /** 级联剪枝的 SKIPPED 与条件剪枝同源(无标记): resume 只复位带失败标记的节点, 死分支保持原样。 */
    @Test
    void resume_keeps_cascade_pruned_nodes_skipped(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("dead-chain-resume.yaml");
        Files.writeString(yaml, """
            version: "1.0.0"
            id: dead-chain-resume
            entry: route
            nodes:
              - { id: route, type: routeNode }
              - { id: pass, type: passNode }
              - { id: reject, type: rejectNode }
              - { id: tail, type: tailNode }
            edges:
              - { from: route, to: pass, condition: { stateKey: verdict, equals: GO } }
              - { from: route, to: reject, condition: { stateKey: verdict, equals: STOP } }
              - { from: reject, to: tail }
            """);
        AtomicInteger tailRuns = new AtomicInteger();
        registry.register("routeNode", (state, ctx) -> NodeResult.of(Map.of("verdict", "GO")));
        registry.register("passNode", (state, ctx) -> NodeResult.success());
        registry.register("rejectNode", (state, ctx) -> NodeResult.success());
        registry.register("tailNode", (state, ctx) -> {
            tailRuns.incrementAndGet();
            return NodeResult.success();
        });

        engine.submit(yaml.toString(), "dead-chain-resume-1", new State());
        TaskInstance resumed = engine.resume("dead-chain-resume-1");

        assertThat(resumed.overall()).isEqualTo(NodeStatus.SUCCESS);
        assertThat(resumed.statusOf("tail")).isEqualTo(NodeStatus.SKIPPED);
        assertThat(tailRuns).hasValue(0);
    }
}
