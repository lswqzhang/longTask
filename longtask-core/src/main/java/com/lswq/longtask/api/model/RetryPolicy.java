package com.lswq.longtask.api.model;

/**
 * 节点重试策略. 默认 maxAttempts = 1 表示不重试.
 */
public record RetryPolicy(int maxAttempts, long intervalMs, Backoff backoff) {

    public static final RetryPolicy NONE = new RetryPolicy(1, 0L, Backoff.FIXED);

    public RetryPolicy {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
        if (intervalMs < 0) {
            throw new IllegalArgumentException("intervalMs must be >= 0");
        }
        if (backoff == null) {
            backoff = Backoff.FIXED;
        }
    }

    public long backoffMillis(int attempt) {
        if (attempt < 1) {
            return 0L;
        }
        return switch (backoff) {
            case FIXED -> intervalMs;
            case EXPONENTIAL -> {
                long v = intervalMs;
                for (int i = 1; i < attempt; i++) {
                    if (v > Long.MAX_VALUE / 2) {
                        yield Long.MAX_VALUE;
                    }
                    v *= 2L;
                }
                yield Math.min(v, MAX_BACKOFF_MS);
            }
        };
    }

    public static final long MAX_BACKOFF_MS = 5L * 60L * 1000L;
}