package com.lswq.longtask.api.spi;

import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.TaskInstance;

import java.util.List;
import java.util.Optional;

/**
 * 流程运行状态持久化 SPI.
 * 实现可以是文件/数据库/KV 存储等, 通过 {@code META-INF/services} 自注册或 Spring Bean 注入.
 */
public interface StateStore {

    /** 持久化实例(upsert). */
    void save(TaskInstance instance);

    /** 按 id 加载, 不存在返回 Optional.empty(). */
    Optional<TaskInstance> load(String instanceId);

    /** 删除实例. */
    void delete(String instanceId);

    /** 按状态过滤列出实例. */
    List<TaskInstance> listByStatus(NodeStatus status);
}