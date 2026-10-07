package com.lswq.longtask.api.spi;

import com.lswq.longtask.api.exception.NodeNotFoundException;
import com.lswq.longtask.scheduler.NodeExecutor;

/**
 * 节点执行器注册表: 把 YAML 中声明的 type 映射到 {@link NodeExecutor} 实现.
 */
public interface NodeRegistry {

    /** 按 type 取得 NodeExecutor, 不存在抛 NodeNotFoundException. */
    NodeExecutor get(String type);

    boolean contains(String type);
}