package com.lswq.longtask.demo;

import com.lswq.longtask.api.LongTaskEngine;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Component;

import java.nio.file.Path;

/** Demo 启动后跑一次完整流程, 默认关掉(--longtask.demo.enabled=true 开启). */
@Component
public class DemoRunner implements CommandLineRunner {

    private final LongTaskEngine engine;
    private final boolean enabled;

    public DemoRunner(LongTaskEngine engine, @Value("${longtask.demo.enabled:true}") boolean enabled) {
        this.engine = engine;
        this.enabled = enabled;
    }

    @Override
    public void run(String... args) throws Exception {
        if (!enabled) return;
        Resource yamlRes = new org.springframework.core.io.ClassPathResource("flow.yaml");
        Path yamlPath = yamlRes.getFile().toPath();
        State initial = new State().put("inputPath", "/data/sample.pptx").put("batchId", "demo-" + System.currentTimeMillis());
        String instanceId = "demo-" + System.currentTimeMillis();
        TaskInstance ti = engine.submit(yamlPath.toString(), instanceId, initial);
        System.out.println("[DemoRunner] instance " + ti.instanceId() + " overall=" + ti.overall());
    }
}