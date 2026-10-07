package com.lswq.longtask.internal;

import com.lswq.longtask.api.model.SemVer;
import com.lswq.longtask.api.spi.VersionDecision;
import com.lswq.longtask.api.spi.VersionResolver;

/**
 * 默认严格版本解析: 跨 MAJOR 拒绝; 同 MAJOR 但 MINOR/PATCH 不同 WARN.
 */
public final class DefaultVersionResolver implements VersionResolver {

    @Override
    public VersionDecision decide(SemVer stored, SemVer current) {
        if (stored == null || current == null) return VersionDecision.ACCEPT;
        if (stored.major() != current.major()) return VersionDecision.REJECT;
        if (stored.minor() != current.minor() || stored.patch() != current.patch()) return VersionDecision.WARN;
        return VersionDecision.ACCEPT;
    }
}