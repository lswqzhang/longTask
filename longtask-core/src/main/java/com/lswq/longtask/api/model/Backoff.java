package com.lswq.longtask.api.model;

/**
 * 退避策略.
 */
public enum Backoff {
    /** 固定间隔. */
    FIXED,
    /** 指数退避: interval * 2^(attempt - 1). */
    EXPONENTIAL
}