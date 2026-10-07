package com.lswq.longtask.api.spi;

/**
 * 版本兼容决策.
 */
public enum VersionDecision {
    /** 完全一致, 直接执行. */
    ACCEPT,
    /** 同 major 但 minor/patch 不同, 允许执行并 WARN. */
    WARN,
    /** Major 不一致, 拒绝执行. */
    REJECT
}