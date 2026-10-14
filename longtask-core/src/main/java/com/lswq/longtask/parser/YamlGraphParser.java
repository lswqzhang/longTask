package com.lswq.longtask.parser;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.lswq.longtask.api.exception.GraphValidationException;
import com.lswq.longtask.api.model.Backoff;
import com.lswq.longtask.api.model.GraphEdge;
import com.lswq.longtask.api.model.GraphNode;
import com.lswq.longtask.api.model.RetryPolicy;
import com.lswq.longtask.api.model.SemVer;
import com.lswq.longtask.api.model.StateGraph;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * YAML -> StateGraph.
 * 校验:
 * 1. version 必填, 符合 SemVer
 * 2. 节点 id 唯一
 * 3. edge 端点必须存在
 * 4. DAG 无环(Kahn)
 * 5. entry 节点存在
 * 6. 节点 name 长度 <= 64, 不含控制字符
 *
 * <p>节点未声明 {@code timeout} / {@code retry} 时套用构造时传入的图级默认值.
 */
public final class YamlGraphParser {

    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());

    private final Duration defaultTimeout;
    private final RetryPolicy defaultRetry;

    public YamlGraphParser() {
        this(Duration.ofMinutes(5), RetryPolicy.NONE);
    }

    public YamlGraphParser(Duration defaultTimeout, RetryPolicy defaultRetry) {
        this.defaultTimeout = defaultTimeout == null ? Duration.ofMinutes(5) : defaultTimeout;
        this.defaultRetry = defaultRetry == null ? RetryPolicy.NONE : defaultRetry;
    }

    /** 解析 YAML 字符串. */
    public StateGraph parse(String yaml) {
        if (yaml == null || yaml.isBlank()) {
            throw new GraphValidationException("yaml is empty");
        }
        JsonNode root;
        try {
            root = YAML.readTree(yaml);
        } catch (IOException e) {
            throw new GraphValidationException("Invalid YAML: " + e.getMessage(), e);
        }
        return parseFromJson(root);
    }

    /** 直接解析 JsonNode(便于测试). */
    public StateGraph parseFromJson(JsonNode root) {
        String versionStr = textOrNull(root, "version");
        if (versionStr == null) {
            throw new GraphValidationException("graph.version is required");
        }
        SemVer version;
        try {
            version = SemVer.parse(versionStr);
        } catch (IllegalArgumentException e) {
            throw new GraphValidationException("Invalid graph.version: " + versionStr);
        }
        String id = textOrNull(root, "id");
        if (id == null) throw new GraphValidationException("graph.id is required");
        String name = textOrNull(root, "name");
        String entry = textOrNull(root, "entry");
        if (entry == null) throw new GraphValidationException("graph.entry is required");

        Map<String, GraphNode> nodeMap = new LinkedHashMap<>();
        JsonNode nodesArr = root.path("nodes");
        if (!nodesArr.isArray() || nodesArr.size() == 0) {
            throw new GraphValidationException("graph.nodes must be a non-empty array");
        }
        for (int i = 0; i < nodesArr.size(); i++) {
            JsonNode n = nodesArr.get(i);
            GraphNode node = parseNode(i, n);
            if (nodeMap.containsKey(node.id())) {
                throw new GraphValidationException("Duplicate node id: " + node.id());
            }
            nodeMap.put(node.id(), node);
        }
        if (!nodeMap.containsKey(entry)) {
            throw new GraphValidationException("entry node not found: " + entry);
        }

        List<GraphEdge> edges = new ArrayList<>();
        JsonNode edgesArr = root.path("edges");
        if (edgesArr.isArray()) {
            for (int i = 0; i < edgesArr.size(); i++) {
                JsonNode e = edgesArr.get(i);
                String from = textOrNull(e, "from");
                String to = textOrNull(e, "to");
                if (from == null || to == null) {
                    throw new GraphValidationException("edge must have from/to at index " + i);
                }
                if (!nodeMap.containsKey(from)) {
                    throw new GraphValidationException("edge.from not found: " + from);
                }
                if (!nodeMap.containsKey(to)) {
                    throw new GraphValidationException("edge.to not found: " + to);
                }
                String whenKey = textOrNull(e, "when");
                String whenEquals = null;
                JsonNode condition = e.path("condition");
                if (condition.isObject()) {
                    whenKey = textOrNull(condition, "stateKey");
                    whenEquals = textOrNull(condition, "equals");
                    if (whenKey == null || whenEquals == null) {
                        throw new GraphValidationException("edge.condition requires stateKey/equals at index " + i);
                    }
                }
                if (whenKey != null && whenEquals == null) {
                    throw new GraphValidationException("edge.when requires equals at index " + i);
                }
                edges.add(new GraphEdge(from, to, whenKey, whenEquals));
            }
        }
        validateDag(nodeMap.keySet(), edges);

        return new StateGraph(id, version, name, entry, nodeMap, edges);
    }

    private GraphNode parseNode(int idx, JsonNode n) {
        String id = textOrNull(n, "id");
        if (id == null) throw new GraphValidationException("node[" + idx + "].id is required");
        String nodeName = textOrNull(n, "name");
        if (nodeName != null) {
            if (nodeName.length() > 64) {
                throw new GraphValidationException("node[" + id + "].name length > 64");
            }
            for (int i = 0; i < nodeName.length(); i++) {
                char c = nodeName.charAt(i);
                if (c == '\r' || c == '\n' || c == '\t') {
                    throw new GraphValidationException("node[" + id + "].name contains control char");
                }
            }
        }
        String type = textOrNull(n, "type");
        if (type == null) throw new GraphValidationException("node[" + id + "].type is required");
        Duration timeout = parseTimeout(n.path("timeout"));
        RetryPolicy retry = parseRetry(n.path("retry"));
        return new GraphNode(id, nodeName, type, timeout, retry);
    }

    private Duration parseTimeout(JsonNode t) {
        if (t == null || t.isMissingNode() || t.isNull()) return defaultTimeout;
        if (!t.canConvertToLong()) throw new GraphValidationException("timeout must be integer milliseconds");
        long ms = t.asLong();
        if (ms <= 0) throw new GraphValidationException("timeout must be > 0");
        return Duration.ofMillis(ms);
    }

    private RetryPolicy parseRetry(JsonNode r) {
        if (r == null || r.isMissingNode() || r.isNull()) return defaultRetry;
        int max = r.path("maxAttempts").asInt(1);
        long interval = r.path("intervalMs").asLong(0L);
        String backoffStr = textOrNull(r, "backoff");
        Backoff backoff = Backoff.FIXED;
        if (backoffStr != null) {
            try {
                backoff = Backoff.valueOf(backoffStr.trim().toUpperCase());
            } catch (IllegalArgumentException e) {
                throw new GraphValidationException("retry.backoff must be FIXED or EXPONENTIAL: " + backoffStr);
            }
        }
        return new RetryPolicy(max, interval, backoff);
    }

    private static String textOrNull(JsonNode n, String field) {
        if (n == null) return null;
        JsonNode v = n.path(field);
        if (v.isMissingNode() || v.isNull()) return null;
        if (v.isTextual()) {
            String t = v.asText();
            return (t == null || t.isBlank()) ? null : t;
        }
        return v.asText();
    }

    private static void validateDag(Set<String> nodeIds, List<GraphEdge> edges) {
        Map<String, Integer> indeg = new HashMap<>();
        for (String id : nodeIds) indeg.put(id, 0);
        Map<String, List<String>> adj = new HashMap<>();
        for (String id : nodeIds) adj.put(id, new ArrayList<>());
        for (GraphEdge e : edges) {
            indeg.merge(e.to(), 1, Integer::sum);
            adj.get(e.from()).add(e.to());
        }
        Set<String> removed = new HashSet<>();
        java.util.Deque<String> q = new java.util.ArrayDeque<>();
        for (Map.Entry<String, Integer> en : indeg.entrySet()) {
            if (en.getValue() == 0) q.add(en.getKey());
        }
        while (!q.isEmpty()) {
            String u = q.poll();
            removed.add(u);
            for (String v : adj.get(u)) {
                int d = indeg.merge(v, -1, Integer::sum);
                if (d == 0) q.add(v);
            }
        }
        if (removed.size() != nodeIds.size()) {
            Set<String> cycleNodes = new HashSet<>(nodeIds);
            cycleNodes.removeAll(removed);
            throw new GraphValidationException("DAG contains cycle, unreachable nodes: " + cycleNodes);
        }
    }
}