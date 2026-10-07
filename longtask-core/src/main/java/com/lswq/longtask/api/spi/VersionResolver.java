package com.lswq.longtask.api.spi;

import com.lswq.longtask.api.model.SemVer;

/**
 * 在 resume / retry 时对持久化版本与当前 YAML 版本做兼容性决策.
 * 默认实现 {@code StrictVersionResolver} 见 internal 包.
 */
public interface VersionResolver {

    VersionDecision decide(SemVer stored, SemVer current);

    static VersionResolver strict() {
        return new com.lswq.longtask.internal.DefaultVersionResolver();
    }
}