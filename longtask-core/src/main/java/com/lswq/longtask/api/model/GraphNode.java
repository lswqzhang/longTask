package com.lswq.longtask.api.model;

import java.time.Duration;

/**
 * 节点定义.
 *
 * @param id       节点唯一标识
 * @param name     显示名(可空)
 * @param type     Spring Bean 名, 即 NodeExecutor 实现类的 bean name
 * @param timeout  执行超时
 * @param retry    重试策略
 */
public record GraphNode(
        String id,
        String name,
        String type,
        Duration timeout,
        RetryPolicy retry
) {
    public GraphNode {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("node.id is required");
        }
        if (type == null || type.isBlank()) {
            throw new IllegalArgumentException("node.type is required for node " + id);
        }
        if (retry == null) {
            retry = RetryPolicy.NONE;
        }
        if (timeout == null) {
            timeout = Duration.ofMinutes(5);
        }
    }
}