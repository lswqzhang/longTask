package com.lswq.longtask.engine;

import com.lswq.longtask.api.LongTaskEngine;
import com.lswq.longtask.api.exception.GraphValidationException;
import com.lswq.longtask.api.exception.IncompatibleGraphVersionException;
import com.lswq.longtask.api.exception.OptimisticLockException;
import com.lswq.longtask.api.model.GraphNode;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.StateGraph;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.api.spi.NodeRegistry;
import com.lswq.longtask.api.spi.StateStore;
import com.lswq.longtask.api.spi.VersionResolver;
import com.lswq.longtask.internal.YamlHash;
import com.lswq.longtask.parser.YamlGraphParser;
import com.lswq.longtask.scheduler.CancellationRegistry;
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
        this(store, registry, versionResolver, asyncExecutor, parallelism, new YamlGraphParser());
    }

    /**
     * @param parser 已注入图级默认值(timeout / retry fallback)的解析器, 通常由
     *               {@code LongTaskAutoConfiguration} 依据 {@code longtask.*} 配置构造.
     */
    public DefaultLongTaskEngine(StateStore store, NodeRegistry registry, VersionResolver versionResolver,
                                 ExecutorService asyncExecutor, int parallelism, YamlGraphParser parser) {
        this.store = store;
        this.registry = registry;
        this.versionResolver = versionResolver;
        this.parser = parser;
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
                scheduler.checkDefinition(existing, graph, hash);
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
            scheduler.checkDefinition(instance, graph, YamlHash.sha256(yaml));
            if (instance.errorOf("__cancel__") != null) {
                instance.setError("__cancel__", null);
                instance.setOverall(NodeStatus.PENDING);
                for (String nodeId : instance.nodeStatusMap().keySet()) {
                    if (instance.statusOf(nodeId) == NodeStatus.RUNNING
                            || instance.statusOf(nodeId) == NodeStatus.FAILED) {
                        instance.setNodeStatus(nodeId, NodeStatus.PENDING);
                        instance.setError(nodeId, null);
                    }
                }
                store.save(instance, instance.loadedVersion());
                instance.setLoadedVersion(instance.version());
            }
            scheduler.recoverInterrupted(instance);
            return scheduler.run(instance, graph);
        } catch (IncompatibleGraphVersionException e) {
            log.error("engine.resume.error msg={}", e.getMessage());
            throw e;
        } catch (Exception e) {
            log.error("engine.resume.error msg={}", e.getMessage(), e);
            throw new RuntimeException(e);
        }
    }

    @Override
    public TaskInstance retry(String instanceId, String nodeId) {
        TaskInstance instance = store.load(instanceId).orElseThrow(() ->
                new IllegalArgumentException("Instance not found: " + instanceId));
        StateGraph graph = loadGraph(instance);
        resetForRetry(instance, graph, nodeId);
        instance.setOverall(NodeStatus.PENDING);
        store.save(instance, instance.loadedVersion());
        instance.setLoadedVersion(instance.version());
        return resume(instanceId);
    }

    private StateGraph loadGraph(TaskInstance instance) {
        String yaml = YamlHash.yamlText(instance.yamlPath());
        StateGraph graph = parser.parse(yaml);
        scheduler.checkDefinition(instance, graph, YamlHash.sha256(yaml));
        return graph;
    }

    private void resetForRetry(TaskInstance instance, StateGraph graph, String nodeIdOrType) {
        // 重置目标节点及其传递下游为 PENDING. 接受 node id 或 type, 让 retry-slide 这类
        // 入口可以传入稳定的 type 常量 (例如 SlidesNode.TYPE) 而不依赖 yaml 中的节点 id.
        GraphNode target = graph.resolveNode(nodeIdOrType);
        java.util.ArrayDeque<String> queue = new java.util.ArrayDeque<>();
        java.util.Set<String> seen = new java.util.HashSet<>();
        queue.add(target.id());
        while (!queue.isEmpty()) {
            String current = queue.removeFirst();
            if (!seen.add(current)) continue;
            instance.setNodeStatus(current, NodeStatus.PENDING);
            instance.setError(current, null);
            instance.setAttempts(current, 0);
            queue.addAll(graph.downstreamOf(current));
        }
    }

    @Override
    public TaskInstance status(String instanceId) {
        return store.load(instanceId).orElseThrow(() ->
                new IllegalArgumentException("Instance not found: " + instanceId));
    }

    @Override
    public TaskInstance cancel(String instanceId) {
        CancellationRegistry.register(instanceId, () -> {
            TaskInstance current = store.load(instanceId).orElse(null);
            return current != null && "cancelled by user".equals(current.errorOf("__cancel__"));
        });
        // 取消写标记可能被正在运行的节点抢占乐观锁; 重试几次, 每次重新加载最新版本.
        OptimisticLockException lastConflict = null;
        for (int attempt = 1; attempt <= 5; attempt++) {
            TaskInstance instance = store.load(instanceId).orElseThrow(() ->
                    new IllegalArgumentException("Instance not found: " + instanceId));
            if (instance.overall() == NodeStatus.SUCCESS || instance.overall() == NodeStatus.SKIPPED) {
                throw new IllegalStateException("Cannot cancel terminal instance " + instanceId
                        + " with status " + instance.overall());
            }
            instance.setOverall(NodeStatus.FAILED);
            instance.setError("__cancel__", "cancelled by user");
            try {
                store.save(instance, instance.loadedVersion());
                instance.setLoadedVersion(instance.version());
                return instance;
            } catch (OptimisticLockException e) {
                lastConflict = e;
                try { Thread.sleep(50L * attempt); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
            }
        }
        throw lastConflict != null ? lastConflict
                : new IllegalStateException("Failed to cancel instance " + instanceId);
    }
}