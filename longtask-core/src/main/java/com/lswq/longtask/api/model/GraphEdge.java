package com.lswq.longtask.api.model;

/**
 * 有向边: from -> to.
 */
public record GraphEdge(String from, String to) {
    public GraphEdge {
        if (from == null || from.isBlank()) {
            throw new IllegalArgumentException("edge.from is required");
        }
        if (to == null || to.isBlank()) {
            throw new IllegalArgumentException("edge.to is required");
        }
    }
}