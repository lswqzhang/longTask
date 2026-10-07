package com.lswq.longtask.api.model;

import java.time.Instant;
import java.util.Collections;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 一次流程执行的运行态.
 */
public final class TaskInstance {

    private String instanceId;
    private String graphId;
    private SemVer graphVersion;
    private String yamlHash;
    private String yamlPath;
    private Map<String, NodeStatus> nodeStatusMap = new LinkedHashMap<>();
    private State state = new State();
    private Map<String, Integer> nodeAttempts = new LinkedHashMap<>();
    private Map<String, String> nodeErrors = new LinkedHashMap<>();
    private Instant createdAt;
    private Instant updatedAt;
    private NodeStatus overall = NodeStatus.PENDING;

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

    public void setNodeStatus(String nodeId, NodeStatus status) {
        nodeStatusMap.put(nodeId, status);
        touch();
    }

    public State state() { return state; }
    public void setState(State s) { this.state = s; touch(); }

    public Map<String, Integer> nodeAttempts() { return nodeAttempts; }
    public int attemptsOf(String nodeId) { return nodeAttempts.getOrDefault(nodeId, 0); }
    public void setAttempts(String nodeId, int n) { nodeAttempts.put(nodeId, n); touch(); }

    public Map<String, String> nodeErrors() { return nodeErrors; }
    public String errorOf(String nodeId) { return nodeErrors.get(nodeId); }
    public void setError(String nodeId, String msg) {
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

    public void touch() { this.updatedAt = Instant.now(); }

    public Map<String, Object> summary() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("instanceId", instanceId);
        m.put("graphId", graphId);
        m.put("graphVersion", String.valueOf(graphVersion));
        m.put("overall", overall);
        Map<String, String> sm = new LinkedHashMap<>();
        nodeStatusMap.forEach((k, v) -> sm.put(k, v.name()));
        m.put("nodeStatus", sm);
        return Collections.unmodifiableMap(m);
    }
}