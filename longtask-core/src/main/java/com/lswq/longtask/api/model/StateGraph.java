package com.lswq.longtask.api.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * DAG 流程定义. 构造后不可变; 邻接索引 (M3) 首次使用时惰性建立, 之后 {@code edge/upstreamOf/downstreamOf}
 * 均为 O(度数) —— 调度循环每轮都全量重扫边表, 没有索引时整轮是 O(V·E²)。
 */
public final class StateGraph {

    private final String id;
    private final SemVer version;
    private final String name;
    private final String entry;
    private final Map<String, GraphNode> nodes;
    private final List<GraphEdge> edges;

    private volatile Adjacency adjacency;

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
        for (GraphEdge e : adjacency().outgoing(nodeId)) down.add(e.to());
        return down;
    }

    /** (from,to) 边的条件定义; 重复边 (L1 已知问题) 取首条, 与历史线性扫描行为一致. */
    public GraphEdge edge(String from, String to) {
        GraphEdge e = adjacency().edge(from, to);
        if (e == null) throw new IllegalArgumentException("Edge not found: " + from + " -> " + to);
        return e;
    }

    /** 节点 x 的上游依赖 (按边表顺序, 重复边各计一次). */
    public List<String> upstreamOf(String nodeId) {
        List<String> up = new ArrayList<>();
        for (GraphEdge e : adjacency().incoming(nodeId)) up.add(e.from());
        return up;
    }

    /** 惰性邻接索引. 图不可变, 允许竞态下重复构建 (结果等价), volatile 安全发布. */
    private Adjacency adjacency() {
        Adjacency a = adjacency;
        if (a == null) {
            Map<String, List<GraphEdge>> out = new HashMap<>();
            Map<String, List<GraphEdge>> in = new HashMap<>();
            Map<String, GraphEdge> byPair = new HashMap<>();
            for (GraphEdge e : edges) {
                out.computeIfAbsent(e.from(), k -> new ArrayList<>()).add(e);
                in.computeIfAbsent(e.to(), k -> new ArrayList<>()).add(e);
                byPair.putIfAbsent(e.from() + '\u0000' + e.to(), e);
            }
            a = new Adjacency(Map.copyOf(out), Map.copyOf(in), Map.copyOf(byPair));
            adjacency = a;
        }
        return a;
    }

    /** 邻接索引快照: 出边表 / 入边表 / (from,to)->边. 全部不可变. */
    private record Adjacency(Map<String, List<GraphEdge>> outgoing,
                             Map<String, List<GraphEdge>> incoming,
                             Map<String, GraphEdge> byPair) {
        List<GraphEdge> outgoing(String nodeId) {
            return outgoing.getOrDefault(nodeId, List.of());
        }

        List<GraphEdge> incoming(String nodeId) {
            return incoming.getOrDefault(nodeId, List.of());
        }

        GraphEdge edge(String from, String to) {
            return byPair.get(from + '\u0000' + to);
        }
    }
}