package com.lswq.longtask.test;

import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Marker;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** 触发 BAD_CASE marker 上报, 校验日志链路完整. */
class BadCaseLogTest extends BaseEngineTest {

    private TestAppender appender;

    @BeforeEach
    void attach() {
        appender = new TestAppender();
        appender.start();
        Configurator.setLevel("com.lswq.longtask", org.apache.logging.log4j.Level.DEBUG);
        ((Logger) LogManager.getLogger("com.lswq.longtask.demo")).addAppender(appender);
    }

    @AfterEach
    void detach() {
        ((Logger) LogManager.getLogger("com.lswq.longtask.demo")).removeAppender(appender);
        appender.stop();
    }

    @Test
    void badcase_marker_captured() {
        TaskInstance ti = engine.submit(flowYamlPath(), "bad-1",
                new State().put("failUploadTimes", 99));
        assertThat(ti.overall()).isEqualTo(NodeStatus.FAILED);

        boolean foundBadCase = appender.events.stream().anyMatch(e ->
                e.getMarker() != null && e.getMarker().getName().equals("BAD_CASE")
                        && e.getMessage().getFormattedMessage().contains("upload.badcase")
        );
        assertThat(foundBadCase).as("should emit BAD_CASE marker log").isTrue();
    }

    static class TestAppender extends AbstractAppender {
        final List<LogEvent> events = new ArrayList<>();

        TestAppender() {
            super("badcase", null,
                    PatternLayout.newBuilder().withPattern("%msg").build(),
                    false, null);
        }

        @Override
        public void append(LogEvent event) {
            synchronized (events) { events.add(event); }
        }
    }
}