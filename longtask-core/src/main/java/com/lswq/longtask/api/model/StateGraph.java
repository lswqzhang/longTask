package com.lswq.longtask.api.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * DAG 流程定义.
 */
public final class StateGraph {

    private final String id;
    private final SemVer version;
    private final String name;
    private final String entry;
    private final Map<String, GraphNode> nodes;
    private final List<GraphEdge> edges;

    public StateGraph(String id, SemVer version, String name, String entry,
                      Map<String, GraphNode> nodes, List<GraphEdge> edges) {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("graph.id required");
        if (version == null) throw new IllegalArgumentException("graph.version required");
        if (entry == null || entry.isBlank()) throw new IllegalArgumentException("graph.entry required");
        if (nodes == null || nodes.isEmpty()) throw new IllegalArgumentException("graph.nodes required");
        this.id = id;
        this.version = version;
        this.name = name;
        this.entry = entry;
        this.nodes = Collections.unmodifiableMap(new LinkedHashMap<>(nodes));
        this.edges = Collections.unmodifiableList(new ArrayList<>(edges));
    }

    public String id() { return id; }
    public SemVer version() { return version; }
    public String name() { return name; }
    public String entry() { return entry; }
    public Map<String, GraphNode> nodes() { return nodes; }
    public List<GraphEdge> edges() { return edges; }

    public GraphNode node(String nodeId) {
        GraphNode n = nodes.get(nodeId);
        if (n == null) throw new IllegalArgumentException("Node not found: " + nodeId);
        return n;
    }

    /** 通过节点 type 查找节点. 若多个节点同 type, 返回第一个; 找不到抛错. */
    public GraphNode findByType(String type) {
        for (GraphNode n : nodes.values()) {
            if (type != null && type.equals(n.type())) return n;
        }
        throw new IllegalArgumentException("Node not found for type: " + type);
    }

    /** 尝试按 id 找, 找不到再按 type 找. 用于 retry-slide 等传入常量 type 的入口. */
    public GraphNode resolveNode(String idOrType) {
        GraphNode byId = nodes.get(idOrType);
        if (byId != null) return byId;
        return findByType(idOrType);
    }

    /** 入度为 0 的节点(无上游依赖). */
    public List<GraphNode> roots() {
        java.util.Set<String> hasIncoming = new java.util.HashSet<>();
        for (GraphEdge e : edges) hasIncoming.add(e.to());
        List<GraphNode> r = new ArrayList<>();
        for (GraphNode n : nodes.values()) if (!hasIncoming.contains(n.id())) r.add(n);
        return r;
    }

    /** 节点 x 的下游邻居. */
    public List<String> downstreamOf(String nodeId) {
        List<String> down = new ArrayList<>();
        for (GraphEdge e : edges) if (e.from().equals(nodeId)) down.add(e.to());
        return down;
    }

    public GraphEdge edge(String from, String to) {
        for (GraphEdge e : edges) {
            if (e.from().equals(from) && e.to().equals(to)) return e;
        }
        throw new IllegalArgumentException("Edge not found: " + from + " -> " + to);
    }

    /** 节点 x 的上游依赖. */
    public List<String> upstreamOf(String nodeId) {
        List<String> up = new ArrayList<>();
        for (GraphEdge e : edges) if (e.to().equals(nodeId)) up.add(e.from());
        return up;
    }

    /**
     * 图中是否存在从 {@code from} 到 {@code to} 的可达路径 (不含自身环).
     * 用于 DagScheduler 识别替代上游: 当节点 N 同时存在 {@code upstream -> N} 与
     * {@code other -> N} 两条活跃边, 且从 other 可达 upstream 时, upstream 不阻塞 N.
     */
    public boolean isReachable(String from, String to) {
        if (from.equals(to)) return true;
        java.util.Deque<String> stack = new java.util.ArrayDeque<>();
        java.util.Set<String> visited = new java.util.HashSet<>();
        stack.push(from);
        while (!stack.isEmpty()) {
            String cur = stack.pop();
            if (cur.equals(to)) return true;
            if (!visited.add(cur)) continue;
            for (GraphEdge e : edges) {
                if (e.from().equals(cur)) stack.push(e.to());
            }
        }
        return false;
    }
}