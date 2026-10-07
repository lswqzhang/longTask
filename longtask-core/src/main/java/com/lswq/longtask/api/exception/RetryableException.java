package com.lswq.longtask.api.exception;

/**
 * 标记可重试的异常. 节点抛出该异常(或子类)时, 框架会按 RetryPolicy 进行退避重试.
 * 抛出普通 Exception 将直接 FAILED, 不触发重试.
 */
public class RetryableException extends RuntimeException {

    public RetryableException(String message) {
        super(message);
    }

    public RetryableException(String message, Throwable cause) {
        super(message, cause);
    }
}