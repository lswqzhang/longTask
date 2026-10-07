package com.lswq.longtask.api.exception;

/**
 * 找不到节点定义 / Bean / 状态时抛出.
 */
public class NodeNotFoundException extends RuntimeException {
    public NodeNotFoundException(String message) { super(message); }
}