package com.lswq.longtask.scheduler;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;

/** 单 JVM 内协作式取消信号. */
public final class CancellationRegistry {
    private static final Map<String, BooleanSupplier> SIGNALS = new ConcurrentHashMap<>();

    private CancellationRegistry() {}

    public static void register(String instanceId, BooleanSupplier signal) {
        SIGNALS.put(instanceId, signal == null ? () -> false : signal);
    }

    public static void clear(String instanceId) {
        SIGNALS.remove(instanceId);
    }

    public static boolean isCancelled(String instanceId) {
        BooleanSupplier signal = SIGNALS.get(instanceId);
        return signal != null && signal.getAsBoolean();
    }
}