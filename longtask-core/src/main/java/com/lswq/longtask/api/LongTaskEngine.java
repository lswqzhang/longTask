package com.lswq.longtask.api;

import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;

import java.util.concurrent.Future;

/**
 * 流程执行入口(API). 用户通过 Spring Bean 取得.
 */
public interface LongTaskEngine {

    /** 阻塞至完成, 返回最终 TaskInstance. */
    TaskInstance submit(String yamlPath, String instanceId, State initial);

    /** 异步提交. */
    Future<TaskInstance> submitAsync(String yamlPath, String instanceId, State initial);

    /** 从持久化恢复并续跑. */
    TaskInstance resume(String instanceId);

    /** 单节点重跑并续下游. */
    TaskInstance retry(String instanceId, String nodeId);

    /** 查询当前状态(不触发执行). */
    TaskInstance status(String instanceId);

    /** 取消(标记 FAILED, 不中断正在跑的节点). */
    TaskInstance cancel(String instanceId);
}