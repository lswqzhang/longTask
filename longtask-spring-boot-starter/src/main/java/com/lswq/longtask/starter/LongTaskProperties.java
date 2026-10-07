package com.lswq.longtask.starter;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * longtask.* 配置项.
 */
@ConfigurationProperties(prefix = "longtask")
public class LongTaskProperties {

    private Store store = new Store();
    private Executor executor = new Executor();
    private Duration defaultTimeout = Duration.ofMinutes(5);
    private Retry defaultRetry = new Retry();

    public Store getStore() { return store; }
    public void setStore(Store v) { this.store = v; }
    public Executor getExecutor() { return executor; }
    public void setExecutor(Executor v) { this.executor = v; }
    public Duration getDefaultTimeout() { return defaultTimeout; }
    public void setDefaultTimeout(Duration v) { this.defaultTimeout = v; }
    public Retry getDefaultRetry() { return defaultRetry; }
    public void setDefaultRetry(Retry v) { this.defaultRetry = v; }

    public static class Store {
        /** json / custom(spi/cn). */
        private String type = "json";
        private Map<String, String> json = new HashMap<>();
        public String getType() { return type; }
        public void setType(String v) { this.type = v; }
        public Map<String, String> getJson() { return json; }
        public void setJson(Map<String, String> v) { this.json = v; }
    }

    public static class Executor {
        private int corePoolSize = 8;
        private int maxPoolSize = 16;
        private int queueCapacity = 64;
        public int getCorePoolSize() { return corePoolSize; }
        public void setCorePoolSize(int v) { this.corePoolSize = v; }
        public int getMaxPoolSize() { return maxPoolSize; }
        public void setMaxPoolSize(int v) { this.maxPoolSize = v; }
        public int getQueueCapacity() { return queueCapacity; }
        public void setQueueCapacity(int v) { this.queueCapacity = v; }
    }

    public static class Retry {
        private int maxAttempts = 1;
        private long intervalMs = 1000L;
        private String backoff = "FIXED";
        public int getMaxAttempts() { return maxAttempts; }
        public void setMaxAttempts(int v) { this.maxAttempts = v; }
        public long getIntervalMs() { return intervalMs; }
        public void setIntervalMs(long v) { this.intervalMs = v; }
        public String getBackoff() { return backoff; }
        public void setBackoff(String v) { this.backoff = v; }
    }
}