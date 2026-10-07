package com.lswq.longtask.api.exception;

/**
 * YAML 解析 / DAG 校验失败.
 */
public class GraphValidationException extends RuntimeException {

    public GraphValidationException(String message) {
        super(message);
    }

    public GraphValidationException(String message, Throwable cause) {
        super(message, cause);
    }
}