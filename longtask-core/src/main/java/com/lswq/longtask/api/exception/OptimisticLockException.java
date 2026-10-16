package com.lswq.longtask.api.exception;

/**
 * 乐观锁冲突. 当业务侧 {@link com.lswq.longtask.api.spi.StateStore}
 * 检测到 {@code TaskInstance.loadedVersion} 与持久化版本不一致时抛出.
 *
 * <p>调度器在节点边界的检查点不吞掉此异常, 会向上传播至调用方 (通常是
 * {@link com.lswq.longtask.api.LongTaskEngine#submit} 或 message-queue 派发层),
 * 由业务侧决定重试 / 退避 / 放弃策略。唯一例外是整图收尾检查点: 它以 store
 * 最新快照重放版本基线后有界重试 (预算用尽仍原样上抛), 以免并发方抢先落盘导致
 * 终态丢失。参见设计文档 §10.2。</p>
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