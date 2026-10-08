package com.lswq.longtask.api.exception;

/**
 * 乐观锁冲突. 当业务侧 {@link com.lswq.longtask.api.spi.StateStore}
 * 检测到 {@code TaskInstance.version} 与持久化版本不一致时抛出.
 *
 * <p>框架内部不捕获此异常, 一律向上传播至调用方 (通常是
 * {@link com.lswq.longtask.api.LongTaskEngine#submit} 或 message-queue 派发层).
 * 由业务侧决定重试 / 退避 / 放弃策略.</p>
 *
 * @see com.lswq.longtask.api.spi.StateStore#save(com.lswq.longtask.api.model.TaskInstance, long)
 */
public class OptimisticLockException extends RuntimeException {

    private final String instanceId;
    private final long expectedVersion;
    private final long actualVersion;

    public OptimisticLockException(String instanceId, long expectedVersion, long actualVersion) {
        super("Optimistic lock conflict on instanceId=" + instanceId
                + " expectedVersion=" + expectedVersion
                + " actualVersion=" + actualVersion);
        this.instanceId = instanceId;
        this.expectedVersion = expectedVersion;
        this.actualVersion = actualVersion;
    }

    public OptimisticLockException(String instanceId, long expectedVersion, long actualVersion, Throwable cause) {
        super("Optimistic lock conflict on instanceId=" + instanceId
                + " expectedVersion=" + expectedVersion
                + " actualVersion=" + actualVersion, cause);
        this.instanceId = instanceId;
        this.expectedVersion = expectedVersion;
        this.actualVersion = actualVersion;
    }

    public String instanceId() { return instanceId; }
    public long expectedVersion() { return expectedVersion; }
    public long actualVersion() { return actualVersion; }
}