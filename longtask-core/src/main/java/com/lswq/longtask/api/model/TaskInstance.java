package com.lswq.longtask.api.model;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * 一次流程执行的运行态.
 */
public final class TaskInstance {

    private String instanceId;
    private String graphId;
    private SemVer graphVersion;
    private String yamlHash;
    private String yamlPath;
    private Map<String, NodeStatus> nodeStatusMap = new ConcurrentHashMap<>();
    private State state = new State();
    private Map<String, Integer> nodeAttempts = new ConcurrentHashMap<>();
    private Map<String, String> nodeErrors = new ConcurrentHashMap<>();
    private Instant createdAt;
    private Instant updatedAt;
    private NodeStatus overall = NodeStatus.PENDING;
    /**
     * 乐观锁版本号. 每次 {@link #touch()} 自增, 用于
     * {@link com.lswq.longtask.api.spi.StateStore#save(TaskInstance, long)} 的
     * WHERE-version 校验. 集群下由业务侧持久化实现持有, 框架不自维护.
     */
    private long version = 0L;
    /**
     * 加载时的版本号. 等于 {@code toInstance()} 反序列化瞬间持久化的
     * {@link #version}, 加载后随 {@link #touch()} 自增而保持不变, 作为下一次
     * {@code save(instance, expectedVersion)} 的 expectedVersion. 新建实例为 0.
     * 每次 {@code persist()} 成功后由框架写回 {@code version()}.
     */
    private long loadedVersion = 0L;
    /**
     * owner 认领令牌 (H2). 每次 {@code DagScheduler.run} 进入调度前生成一个 per-run 随机值并
     * 随 {@code overall=RUNNING} 检查点一起落盘; 收尾落盘前用它验证"版本被推进"是取消争抢
     * (可重放) 还是认领被夺走 (必须弃写), 防止失主 JVM 把新 owner 的进度覆写成 FAILED/SKIPPED.
     * 旧快照无此字段时为 {@code null}, 收尾检查按"无法判定"降级为既有的重放行为.
     */
    private String ownerToken;

    /**
     * 实例级 IO 串行锁 (M1). 临界区分三段: monitor 只做 mutation + {@link #copy()} 出快照,
     * 落盘在 monitor 外、本锁内完成 —— 慢盘 (FileLock/fsync) 不再卡住其他节点的状态跃迁.
     * 锁序恒定: monitor → (释放) → ioMutex → store 内部锁; 任何路径不得反向持锁.
     */
    private final transient ReentrantLock ioMutex = new ReentrantLock(true);

    public TaskInstance() {}

    public TaskInstance(String instanceId, String graphId, SemVer graphVersion, String yamlHash) {
        this.instanceId = instanceId;
        this.graphId = graphId;
        this.graphVersion = graphVersion;
        this.yamlHash = yamlHash;
        Instant now = Instant.now();
        this.createdAt = now;
        this.updatedAt = now;
    }

    public String instanceId() { return instanceId; }
    public void setInstanceId(String v) { this.instanceId = v; touch(); }

    public String graphId() { return graphId; }
    public void setGraphId(String v) { this.graphId = v; touch(); }

    public SemVer graphVersion() { return graphVersion; }
    public void setGraphVersion(SemVer v) { this.graphVersion = v; touch(); }

    public String yamlHash() { return yamlHash; }
    public void setYamlHash(String v) { this.yamlHash = v; touch(); }

    public String yamlPath() { return yamlPath; }
    public void setYamlPath(String v) { this.yamlPath = v; touch(); }

    public Map<String, NodeStatus> nodeStatusMap() { return nodeStatusMap; }

    public NodeStatus statusOf(String nodeId) {
        return nodeStatusMap.getOrDefault(nodeId, NodeStatus.PENDING);
    }

    public synchronized void setNodeStatus(String nodeId, NodeStatus status) {
        nodeStatusMap.put(nodeId, status);
        touch();
    }

    public State state() { return state; }
    public void setState(State s) { this.state = s; touch(); }

    public Map<String, Integer> nodeAttempts() { return nodeAttempts; }
    public int attemptsOf(String nodeId) { return nodeAttempts.getOrDefault(nodeId, 0); }
    public synchronized void setAttempts(String nodeId, int n) { nodeAttempts.put(nodeId, n); touch(); }

    public Map<String, String> nodeErrors() { return nodeErrors; }
    public String errorOf(String nodeId) { return nodeErrors.get(nodeId); }
    public synchronized void setError(String nodeId, String msg) {
        if (msg == null) nodeErrors.remove(nodeId);
        else nodeErrors.put(nodeId, msg);
        touch();
    }

    public Instant createdAt() { return createdAt; }
    public void setCreatedAt(Instant v) { this.createdAt = v; }

    public Instant updatedAt() { return updatedAt; }
    public void setUpdatedAt(Instant v) { this.updatedAt = v; }

    public NodeStatus overall() { return overall; }
    public void setOverall(NodeStatus s) { this.overall = s; touch(); }

    public long version() { return version; }

    /**
     * 设置版本号. 仅供 {@link com.lswq.longtask.api.spi.StateStore} 反序列化或
     * 持久化层在加载已落盘数据时调用. 正常执行路径上版本号由 {@link #touch()} 自增.
     */
    public void setVersion(long v) { this.version = v; }

    /** 加载时持久化的版本号. 详见 {@link #loadedVersion} 字段说明. */
    public synchronized long loadedVersion() { return loadedVersion; }

    /**
     * 一次"跃迁 + 检查点" (M1 三段式): monitor 内完成 mutation 并 {@link #copy()} 出不可变
     * 快照; 随后**释放 monitor**, 在 {@link #ioMutex} 下把快照交给 checkpoint 回调落盘.
     * 回调收到的是快照副本 —— store 只见副本, 不再回调活实例 (死锁面消除), 落盘期间其他
     * 节点的状态跃迁不被本实例的慢 IO 卡住.
     *
     * <p>乱序守卫: 快照在 monitor 内拷贝、落盘在 ioMutex 内排队, 线程可能在两段之间被调度
     * 推迟, 导致旧快照后到. 由于所有 mutation 都经 monitor 串行、快照为全量嵌套超集,
     * "版本 ≤ 已落基线"的旧快照内容必已被更新快照包含, 直接跳过、不做落盘.</p>
     */
    public void mutateAndCheckpoint(Runnable mutation, Consumer<TaskInstance> checkpoint) {
        TaskInstance snapshot;
        synchronized (this) {
            mutation.run();
            snapshot = copyLocked();
        }
        ioMutex.lock();
        try {
            if (snapshot.version() <= loadedVersion()) {
                return; // 过期快照: 其全部 mutation 已随更新的副本落盘, 写入只会造成版本倒退
            }
            checkpoint.accept(snapshot);
        } finally {
            ioMutex.unlock();
        }
    }

    /**
     * 在 {@link #ioMutex} 下执行一段与检查点落盘互斥的存储交互 (M1): 供调度器的
     * owner 认领写与终态 {@code persistFinal} 使用, 确保任何时刻对本实例只有一路写盘.
     */
    public void runExclusiveIo(Runnable io) {
        ioMutex.lock();
        try {
            io.run();
        } finally {
            ioMutex.unlock();
        }
    }

    /** 当前状态的全量深拷贝 (含 State / ownerToken / 版本), 供检查点落盘与测试 store 使用. */
    public synchronized TaskInstance copy() {
        return copyLocked();
    }

    /** 仅在持有 monitor 时调用: setter 会 {@code touch()}, 版本对齐必须最后做. */
    private TaskInstance copyLocked() {
        TaskInstance dst = new TaskInstance(instanceId, graphId, graphVersion, yamlHash);
        dst.setYamlPath(yamlPath);
        nodeStatusMap.forEach((k, v) -> dst.setNodeStatus(k, v));
        dst.setState(new State(state.snapshot()));
        nodeAttempts.forEach((k, v) -> dst.setAttempts(k, v));
        nodeErrors.forEach((k, v) -> dst.setError(k, v));
        dst.setOverall(overall);
        dst.setCreatedAt(createdAt);
        dst.setUpdatedAt(updatedAt);
        // ownerToken 走 setter (touch 自增), 必须在 setVersion 覆盖之前写入.
        dst.setOwnerToken(ownerToken);
        dst.setVersion(version);
        // 读侧游标不随快照传播: 反序列化瞬间一律对齐到已落盘 version (与 store 侧 copy 同规则).
        dst.setLoadedVersion(version);
        return dst;
    }

    /**
     * 设置 loadedVersion. 仅供反序列化或框架在每次 {@code persist} 成功后调用.
     * 不触发 {@link #touch()}.
     */
    public synchronized void setLoadedVersion(long v) { this.loadedVersion = v; }

    /** owner 认领令牌, 详见 {@link #ownerToken} 字段说明. */
    public String ownerToken() { return ownerToken; }

    /** 认领/接管时写入本轮调度的 owner 令牌. */
    public synchronized void setOwnerToken(String v) { this.ownerToken = v; touch(); }

    /**
     * 标记实例被修改: 同时刷新 {@link #updatedAt} 与自增 {@link #version}.
     * 所有修改状态的 setter 都会调用本方法.
     */
    public synchronized void touch() {
        this.updatedAt = Instant.now();
        this.version++;
    }

    public Map<String, Object> summary() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("instanceId", instanceId);
        m.put("graphId", graphId);
        m.put("graphVersion", String.valueOf(graphVersion));
        m.put("overall", overall);
        m.put("version", version);
        Map<String, String> sm = new LinkedHashMap<>();
        nodeStatusMap.forEach((k, v) -> sm.put(k, v.name()));
        m.put("nodeStatus", sm);
        return Collections.unmodifiableMap(m);
    }
}