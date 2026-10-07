package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 验证框架层 SLF4J 输出的 node.start / node.success / node.failed 事件,
 * 以及 Demo 层 BAD_CASE marker 触发的 ERROR 事件.
 */
class LoggingTest extends BaseEngineTest {

    private TestAppender appender;

    @BeforeEach
    void attachAppender() {
        appender = new TestAppender();
        appender.start();
        Configurator.setLevel("com.lswq.longtask", org.apache.logging.log4j.Level.DEBUG);
        ((Logger) LogManager.getLogger("com.lswq.longtask")).addAppender(appender);
        ((Logger) LogManager.getLogger("com.lswq.longtask.demo")).addAppender(appender);
    }

    @AfterEach
    void detachAppender() {
        ((Logger) LogManager.getLogger("com.lswq.longtask")).removeAppender(appender);
        ((Logger) LogManager.getLogger("com.lswq.longtask.demo")).removeAppender(appender);
        appender.stop();
    }

    @Test
    void framework_logs_node_start_and_success() {
        TaskInstance ti = engine.submit(flowYamlPath(), "log-1",
                new State().put("inputPath", "/tmp/a.pptx").put("batchId", "B-log"));
        assertThat(ti.overall()).isEqualTo(NodeStatus.SUCCESS);
        List<String> msgs = appender.messages;
        assertThat(msgs).anyMatch(m -> m.contains("node.start") && m.contains("nodeId=ppt"));
        assertThat(msgs).anyMatch(m -> m.contains("node.success") && m.contains("nodeId=ppt"));
        assertThat(msgs).anyMatch(m -> m.contains("graph.start"));
        assertThat(msgs).anyMatch(m -> m.contains("graph.success"));
    }

    @Test
    void demo_badcase_marker_on_permanent_failure() {
        TaskInstance ti = engine.submit(flowYamlPath(), "log-bad-1",
                new State().put("failUploadTimes", 99));
        assertThat(ti.overall()).isEqualTo(NodeStatus.FAILED);
        List<String> msgs = appender.messages;
        assertThat(msgs).anyMatch(m -> m.contains("node.failed") && m.contains("nodeId=upload_image"));
    }

    static class TestAppender extends AbstractAppender {
        final List<String> messages = new ArrayList<>();
        private static final AtomicLong IDS = new AtomicLong();

        TestAppender() {
            super("test-" + IDS.incrementAndGet(),
                    null,
                    PatternLayout.newBuilder().withPattern("%msg").build(),
                    false,
                    null);
        }

        @Override
        public void append(org.apache.logging.log4j.core.LogEvent event) {
            synchronized (messages) {
                messages.add(event.getMessage().getFormattedMessage());
            }
        }
    }
}