package com.lswq.longtask.scheduler;

import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.State;

/**
 * 业务节点执行入口. 由用户在 Demo / 业务侧实现, 通过 Spring Bean 注册到 NodeRegistry.
 */
@FunctionalInterface
public interface NodeExecutor {

    /**
     * @param state 共享状态(跨节点)
     * @param ctx   执行上下文, 含 instanceId、attempt、超时、属性
     */
    NodeResult execute(State state, NodeContext ctx) throws Exception;
}