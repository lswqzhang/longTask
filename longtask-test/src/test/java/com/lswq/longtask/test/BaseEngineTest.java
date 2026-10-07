package com.lswq.longtask.test;

import com.lswq.longtask.api.LongTaskEngine;
import com.lswq.longtask.engine.DefaultLongTaskEngine;
import com.lswq.longtask.internal.DefaultVersionResolver;
import com.lswq.longtask.test.store.InMemoryStateStore;
import com.lswq.longtask.test.store.SimpleNodeRegistry;
import org.junit.jupiter.api.BeforeEach;

import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * 测试基类, 提供轻量的 LongTaskEngine(内存 StateStore + 简单 NodeRegistry).
 */
public abstract class BaseEngineTest {

    protected InMemoryStateStore store;
    protected SimpleNodeRegistry registry;
    protected LongTaskEngine engine;

    @BeforeEach
    void setUpEngine() {
        store = new InMemoryStateStore();
        registry = new SimpleNodeRegistry();
        ThreadPoolExecutor exec = (ThreadPoolExecutor) Executors.newFixedThreadPool(8);
        engine = new DefaultLongTaskEngine(store, registry, new DefaultVersionResolver(), exec, 8);
    }

    protected String flowYamlPath() {
        // 由 src/test/resources 加载
        return "src/test/resources/flow.yaml";
    }
}