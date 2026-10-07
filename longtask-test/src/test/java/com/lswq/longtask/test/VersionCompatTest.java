package com.lswq.longtask.test;

import com.lswq.longtask.api.LongTaskEngine;
import com.lswq.longtask.api.exception.IncompatibleGraphVersionException;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.SemVer;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.engine.DefaultLongTaskEngine;
import com.lswq.longtask.internal.DefaultVersionResolver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** SemVer 兼容性: 同 major 续跑 OK; 跨 major 抛异常. */
class VersionCompatTest extends BaseEngineTest {

    @Test
    void resume_same_version_works(@TempDir Path tmp) throws Exception {
        Path yaml = tmp.resolve("flow.yaml");
        Files.writeString(yaml, """
            version: "1.2.3"
            id: ppt-to-html
            entry: ppt
            nodes:
              - { id: ppt, type: pptLoadNode }
            """);

        LongTaskEngine engine = new DefaultLongTaskEngine(store, registry,
                new DefaultVersionResolver(),
                (java.util.concurrent.ThreadPoolExecutor) Executors.newFixedThreadPool(4), 4);

        TaskInstance ti = engine.submit(yaml.toString(), "ver-1", new State());
        assertThat(ti.overall()).isEqualTo(NodeStatus.SUCCESS);

        // resume 同样的 yaml -> 应当 OK
        TaskInstance again = engine.resume("ver-1");
        assertThat(again.overall()).isEqualTo(NodeStatus.SUCCESS);
    }

    @Test
    void cross_major_resume_rejected(@TempDir Path tmp) throws Exception {
        // 先跑 1.x
        Path yamlV1 = tmp.resolve("flow_v1.yaml");
        Files.writeString(yamlV1, """
            version: "1.0.0"
            id: ppt-to-html
            entry: ppt
            nodes:
              - { id: ppt, type: pptLoadNode }
            """);
        LongTaskEngine engine = new DefaultLongTaskEngine(store, registry,
                new DefaultVersionResolver(),
                (java.util.concurrent.ThreadPoolExecutor) Executors.newFixedThreadPool(4), 4);
        engine.submit(yamlV1.toString(), "ver-2", new State());

        // 替换为 2.x 重新解析
        Path yamlV2 = tmp.resolve("flow_v2.yaml");
        Files.writeString(yamlV2, """
            version: "2.0.0"
            id: ppt-to-html
            entry: ppt
            nodes:
              - { id: ppt, type: pptLoadNode }
            """);
        // resume 时它会从 instance.yamlPath 读, 这里直接手动覆盖 yamlPath
        TaskInstance saved = store.load("ver-2").orElseThrow();
        saved.setYamlPath(yamlV2.toString());
        store.save(saved);

        assertThatThrownBy(() -> engine.resume("ver-2"))
                .isInstanceOf(IncompatibleGraphVersionException.class);
    }

    @Test
    void semver_parsing() {
        assertThat(SemVer.parse("1.0.0").major()).isEqualTo(1);
        assertThat(SemVer.parse("1.0.0").toString()).isEqualTo("1.0.0");
        assertThat(SemVer.parse("1.0.0").compareTo(SemVer.parse("1.0.1"))).isNegative();
        assertThat(SemVer.parse("2.0.0").compareTo(SemVer.parse("1.99.99"))).isPositive();
    }
}