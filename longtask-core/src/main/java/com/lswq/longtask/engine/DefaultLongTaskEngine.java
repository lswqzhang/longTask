package com.lswq.longtask.engine;

import com.lswq.longtask.api.LongTaskEngine;
import com.lswq.longtask.api.exception.GraphValidationException;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.StateGraph;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.api.spi.NodeRegistry;
import com.lswq.longtask.api.spi.StateStore;
import com.lswq.longtask.api.spi.VersionResolver;
import com.lswq.longtask.internal.YamlHash;
import com.lswq.longtask.parser.YamlGraphParser;
import com.lswq.longtask.scheduler.DagScheduler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

/**
 * 框架默认的 LongTaskEngine 实现.
 */
public final class DefaultLongTaskEngine implements LongTaskEngine {

    private static final Logger log = LoggerFactory.getLogger(DefaultLongTaskEngine.class);

    private final StateStore store;
    private final NodeRegistry registry;
    private final VersionResolver versionResolver;
    private final YamlGraphParser parser;
    private final DagScheduler scheduler;
    private final ExecutorService asyncExecutor;

    public DefaultLongTaskEngine(StateStore store, NodeRegistry registry, VersionResolver versionResolver,
                                 ExecutorService asyncExecutor, int parallelism) {
        this.store = store;
        this.registry = registry;
        this.versionResolver = versionResolver;
        this.parser = new YamlGraphParser();
        this.asyncExecutor = asyncExecutor;
        this.scheduler = new DagScheduler(store, registry, versionResolver, asyncExecutor, parallelism);
    }

    @Override
    public TaskInstance submit(String yamlPath, String instanceId, State initial) {
        try {
            String yaml = YamlHash.yamlText(yamlPath);
            StateGraph graph = parser.parse(yaml);
            String hash = YamlHash.sha256(yaml);

            Optional<TaskInstance> existingOpt = store.load(instanceId);
            TaskInstance instance;
            if (existingOpt.isPresent()) {
                TaskInstance existing = existingOpt.get();
                scheduler.checkVersion(existing, graph);
                existing.setYamlHash(hash);
                existing.setYamlPath(yamlPath);
                if (initial != null) existing.state().putAll(initial.snapshot());
                instance = existing;
            } else {
                instance = new TaskInstance(instanceId, graph.id(), graph.version(), hash);
                instance.setYamlPath(yamlPath);
                if (initial != null) instance.state().putAll(initial.snapshot());
                for (var n : graph.nodes().values()) {
                    instance.setNodeStatus(n.id(), NodeStatus.PENDING);
                }
            }
            return scheduler.run(instance, graph);
        } catch (GraphValidationException e) {
            log.error("engine.submit.graphValidation msg={}", e.getMessage());
            throw e;
        } catch (Exception e) {
            log.error("engine.submit.error msg={}", e.getMessage(), e);
            throw new RuntimeException(e);
        }
    }

    @Override
    public Future<TaskInstance> submitAsync(String yamlPath, String instanceId, State initial) {
        return asyncExecutor.submit(() -> submit(yamlPath, instanceId, initial));
    }

    @Override
    public TaskInstance resume(String instanceId) {
        try {
            TaskInstance instance = store.load(instanceId).orElseThrow(() ->
                    new IllegalArgumentException("Instance not found: " + instanceId));
            String yamlPath = instance.yamlPath();
            if (yamlPath == null) {
                throw new IllegalStateException("yamlPath not recorded for instance " + instanceId);
            }
            String yaml = YamlHash.yamlText(yamlPath);
            StateGraph graph = parser.parse(yaml);
            scheduler.checkVersion(instance, graph);
            return scheduler.run(instance, graph);
        } catch (Exception e) {
            log.error("engine.resume.error msg={}", e.getMessage(), e);
            throw new RuntimeException(e);
        }
    }

    @Override
    public TaskInstance retry(String instanceId, String nodeId) {
        TaskInstance instance = store.load(instanceId).orElseThrow(() ->
                new IllegalArgumentException("Instance not found: " + instanceId));
        instance.setNodeStatus(nodeId, NodeStatus.PENDING);
        instance.setError(nodeId, null);
        instance.setAttempts(nodeId, 0);
        for (String n : instance.nodeStatusMap().keySet()) {
            NodeStatus s = instance.statusOf(n);
            if (s == NodeStatus.RUNNING) instance.setNodeStatus(n, NodeStatus.PENDING);
        }
        // owner-only: 单 JVM 调用, 用版本号 save 强制保护; 集群下请走业务侧 StateStore.
        // expectedVersion = loadedVersion (load 时的磁盘版本).
        store.save(instance, instance.loadedVersion());
        instance.setLoadedVersion(instance.version());
        return resume(instanceId);
    }

    @Override
    public TaskInstance status(String instanceId) {
        return store.load(instanceId).orElseThrow(() ->
                new IllegalArgumentException("Instance not found: " + instanceId));
    }

    @Override
    public TaskInstance cancel(String instanceId) {
        TaskInstance instance = store.load(instanceId).orElseThrow(() ->
                new IllegalArgumentException("Instance not found: " + instanceId));
        instance.setOverall(NodeStatus.FAILED);
        instance.setError("__cancel__", "cancelled by user");
        // owner-only: 同 retry; 跨 JVM 取消应直接通过 StateStore 修改 overall.
        store.save(instance, instance.loadedVersion());
        instance.setLoadedVersion(instance.version());
        return instance;
    }
}