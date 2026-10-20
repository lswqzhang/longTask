package com.lswq.longtask.api.model;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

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
    public long loadedVersion() { return loadedVersion; }

    /**
     * 在实例锁内完成一次状态修改和紧随其后的检查点写入，避免并发节点交错产生不一致快照.
     */
    public synchronized void mutateAndCheckpoint(Runnable mutation, Runnable checkpoint) {
        mutation.run();
        checkpoint.run();
    }

    /**
     * 设置 loadedVersion. 仅供反序列化或框架在每次 {@code persist} 成功后调用.
     * 不触发 {@link #touch()}.
     */
    public void setLoadedVersion(long v) { this.loadedVersion = v; }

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