package com.lswq.longtask.engine;

import com.lswq.longtask.api.LongTaskEngine;
import com.lswq.longtask.api.exception.GraphValidationException;
import com.lswq.longtask.api.exception.IncompatibleGraphVersionException;
import com.lswq.longtask.api.exception.OptimisticLockException;
import com.lswq.longtask.api.model.GraphNode;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.ReservedKeys;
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
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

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
    /**
     * {@link #submitAsync} 的外层包装池. 必须与交给 {@link DagScheduler} 的节点 worker 池分离:
     * 包装任务会阻塞等待整图跑完, 若与节点任务共用固定线程池, 并发提交数达到池大小时
     * 全部包装任务会占满线程并等待永远排不进来的节点任务, 形成自死锁.
     * cached 语义(核心线程数 0)保证未被调用时不占用线程; 线程为守护线程.
     */
    private final ExecutorService dispatchExecutor;

    public DefaultLongTaskEngine(StateStore store, NodeRegistry registry, VersionResolver versionResolver,
                                 ExecutorService nodeExecutor, int parallelism) {
        this(store, registry, versionResolver, nodeExecutor, parallelism, new YamlGraphParser());
    }

    /**
     * @param parser 已注入图级默认值(timeout / retry fallback)的解析器, 通常由
     *               {@code LongTaskAutoConfiguration} 依据 {@code longtask.*} 配置构造.
     */
    public DefaultLongTaskEngine(StateStore store, NodeRegistry registry, VersionResolver versionResolver,
                                 ExecutorService nodeExecutor, int parallelism, YamlGraphParser parser) {
        this(store, registry, versionResolver, nodeExecutor, parallelism, parser, true);
    }

    /**
     * @param timeoutEnforcement false 时节点的 {@code timeout} 退回纯声明性元数据
     *                           (H3 之前的行为: 挂死节点会无限占用调度槽位).
     */
    public DefaultLongTaskEngine(StateStore store, NodeRegistry registry, VersionResolver versionResolver,
                                 ExecutorService nodeExecutor, int parallelism, YamlGraphParser parser,
                                 boolean timeoutEnforcement) {
        this.store = store;
        this.registry = registry;
        this.versionResolver = versionResolver;
        this.parser = parser;
        this.dispatchExecutor = newCachedDispatchPool();
        this.scheduler = new DagScheduler(store, registry, versionResolver, nodeExecutor, parallelism,
                timeoutEnforcement);
    }

    private static ExecutorService newCachedDispatchPool() {
        AtomicInteger seq = new AtomicInteger();
        ThreadFactory factory = runnable -> {
            Thread t = new Thread(runnable, "longtask-dispatch-" + seq.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
        return Executors.newCachedThreadPool(factory);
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
        } catch (RuntimeException | Error e) {
            // 类型化异常 (IncompatibleGraphVersionException / OptimisticLockException /
            // TaskCancelledException 等) 都是 RuntimeException 的子类, 必须原样抛出,
            // 让调用方能按类型分支处理; 只有真正的受检异常才包一层.
            log.error("engine.submit.error msg={}", e.getMessage(), e);
            throw e;
        } catch (Exception e) {
            log.error("engine.submit.error msg={}", e.getMessage(), e);
            throw new RuntimeException(e);
        }
    }

    @Override
    public Future<TaskInstance> submitAsync(String yamlPath, String instanceId, State initial) {
        return dispatchExecutor.submit(() -> submit(yamlPath, instanceId, initial));
    }

    @Override
    public TaskInstance resume(String instanceId) {
        return resumeInternal(instanceId, true);
    }

    /**
     * @param rejectFailedNodes true 时 (公开 {@code resume} 入口) 残余 FAILED 节点直接抛
     *        {@link IllegalStateException}: pushReady 不会重排 FAILED 终态, 放行只会
     *        "空转一圈、原样落回 FAILED" —— 假续跑与静默失败不可区分, 入口必须硬拒绝.
     *        {@code retry} 走 false: 它已把目标闭包复位为 PENDING, 闭包外的 FAILED
     *        保持终态正是定向重试的语义 (SkippedProvenanceTest 钉住);
     *        需要救回带 {@code __skipped_by_failure__} 标记的兄弟分支时,
     *        对兄弟节点 id 调一次 {@code retry} 即可 (recoverInterrupted 会连带复位所有标记节点).
     */
    private TaskInstance resumeInternal(String instanceId, boolean rejectFailedNodes) {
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
            if (instance.errorOf(ReservedKeys.CANCEL) != null) {
                instance.setError(ReservedKeys.CANCEL, null);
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
            // H1: FAILED 是终态、pushReady 不重排, 放行的"续跑"只会空转一圈原样落回 FAILED,
            // 与静默失败不可区分 → 入口硬拒绝. 放在取消清理之后: cancel→resume 场景的
            // RUNNING/FAILED 已被复位, 不属于残余 FAILED. retry 的定向闭包语义
            // (闭包外 FAILED 保持终态) 由 rejectFailedNodes=false 保住, 见 resumeInternal.
            if (rejectFailedNodes) {
                requireNoFailedNodes(instanceId, instance);
            }
            scheduler.recoverInterrupted(instance);
            return scheduler.run(instance, graph);
        } catch (IncompatibleGraphVersionException e) {
            log.error("engine.resume.error msg={}", e.getMessage());
            throw e;
        } catch (RuntimeException | Error e) {
            // 同 submit: 类型化异常原样抛出, 不再裹成 RuntimeException.
            log.error("engine.resume.error msg={}", e.getMessage(), e);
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
        return resumeInternal(instanceId, false);
    }

    /**
     * resume 入口的残余 FAILED 检查. 抛异常前不 mutate、不落盘: 拒绝必须是无副作用的.
     */
    private static void requireNoFailedNodes(String instanceId, TaskInstance instance) {
        java.util.List<String> failedNodes = instance.nodeStatusMap().entrySet().stream()
                .filter(e -> e.getValue() == NodeStatus.FAILED)
                .map(java.util.Map.Entry::getKey)
                .sorted()
                .toList();
        if (!failedNodes.isEmpty()) {
            throw new IllegalStateException("Instance " + instanceId + " has FAILED terminal nodes "
                    + failedNodes + ": resume() does not reschedule them (pushReady skips FAILED), so it "
                    + "would only spin and land back on FAILED. Use retry(instanceId, nodeId) to reset a "
                    + "failed node (and its downstream), or retry(instanceId, siblingNodeId) on a marked-"
                    + "SKIPPED sibling you want to rescue; recoverInterrupted resets all marked siblings too.");
        }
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
        // 不在这里往 CancellationRegistry 注册探测: 本 JVM 若正在跑该实例, DagScheduler.run 入口
        // 已经注册了同样的"查 store"探测; 若没在跑, 注册只会让静态表永久残留一个条目.
        // 取消靠写 ReservedKeys.CANCEL 标记传播, worker 在下一次尝试前/落盘冲突时自行发现.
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
            instance.setError(ReservedKeys.CANCEL, ReservedKeys.CANCELLED_BY_USER);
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