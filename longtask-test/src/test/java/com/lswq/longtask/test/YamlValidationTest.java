package com.lswq.longtask.test;

import com.lswq.longtask.api.exception.GraphValidationException;
import com.lswq.longtask.parser.YamlGraphParser;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** YAML 校验: 缺 version / id 重复 / 边指向未知节点 / 有环 / entry 缺失 / name 超长 / 非法 retry.backoff. */
class YamlValidationTest {

    private final YamlGraphParser parser = new YamlGraphParser();

    @Test
    void missing_version() {
        String yaml = """
            id: foo
            entry: a
            nodes:
              - { id: a, type: x }
            """;
        assertThatThrownBy(() -> parser.parse(yaml))
                .isInstanceOf(GraphValidationException.class)
                .hasMessageContaining("version");
    }

    @Test
    void duplicate_node_id() {
        String yaml = """
            version: "1.0.0"
            id: foo
            entry: a
            nodes:
              - { id: a, type: x }
              - { id: a, type: y }
            """;
        assertThatThrownBy(() -> parser.parse(yaml))
                .isInstanceOf(GraphValidationException.class)
                .hasMessageContaining("Duplicate");
    }

    @Test
    void edge_to_unknown_node() {
        String yaml = """
            version: "1.0.0"
            id: foo
            entry: a
            nodes:
              - { id: a, type: x }
            edges:
              - { from: a, to: ghost }
            """;
        assertThatThrownBy(() -> parser.parse(yaml))
                .isInstanceOf(GraphValidationException.class)
                .hasMessageContaining("ghost");
    }

    @Test
    void cycle_is_detected() {
        String yaml = """
            version: "1.0.0"
            id: foo
            entry: a
            nodes:
              - { id: a, type: x }
              - { id: b, type: y }
            edges:
              - { from: a, to: b }
              - { from: b, to: a }
            """;
        assertThatThrownBy(() -> parser.parse(yaml))
                .isInstanceOf(GraphValidationException.class)
                .hasMessageContaining("cycle");
    }

    @Test
    void entry_missing() {
        String yaml = """
            version: "1.0.0"
            id: foo
            entry: ghost
            nodes:
              - { id: a, type: x }
            """;
        assertThatThrownBy(() -> parser.parse(yaml))
                .isInstanceOf(GraphValidationException.class)
                .hasMessageContaining("entry");
    }

    @Test
    void name_too_long() {
        String name = "x".repeat(65);
        String yaml = """
            version: "1.0.0"
            id: foo
            entry: a
            nodes:
              - { id: a, name: '""" + name + """
', type: x }
            """;
        assertThatThrownBy(() -> parser.parse(yaml))
                .isInstanceOf(GraphValidationException.class)
                .hasMessageContaining("name");
    }

    @Test
    void illegal_retry_backoff() {
        String yaml = """
            version: "1.0.0"
            id: foo
            entry: a
            nodes:
              - id: a
                type: x
                retry:
                  maxAttempts: 3
                  intervalMs: 1000
                  backoff: LINEAR
            """;
        assertThatThrownBy(() -> parser.parse(yaml))
                .isInstanceOf(GraphValidationException.class)
                .hasMessageContaining("retry.backoff");
    }
}