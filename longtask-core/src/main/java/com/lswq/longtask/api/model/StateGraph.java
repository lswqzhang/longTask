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

    /** 节点 x 的上游依赖. */
    public List<String> upstreamOf(String nodeId) {
        List<String> up = new ArrayList<>();
        for (GraphEdge e : edges) if (e.to().equals(nodeId)) up.add(e.from());
        return up;
    }
}