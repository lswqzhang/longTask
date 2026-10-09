package com.lswq.longtask.api.exception;

/** 任务收到取消请求后停止执行. */
public class TaskCancelledException extends RuntimeException {
    private final String instanceId;
    private final String nodeId;

    public TaskCancelledException(String instanceId, String nodeId) {
        super("Task cancelled: instanceId=" + instanceId + ", nodeId=" + nodeId);
        this.instanceId = instanceId;
        this.nodeId = nodeId;
    }

    public String instanceId() { return instanceId; }
    public String nodeId() { return nodeId; }
}