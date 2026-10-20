package com.lswq.longtask.api.spi;

import com.lswq.longtask.api.exception.OptimisticLockException;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.TaskInstance;

import java.util.List;
import java.util.Optional;

/**
 * 流程运行状态持久化 SPI.
 * 实现可以是文件/数据库/KV 存储等, 通过 {@code META-INF/services} 自注册或 Spring Bean 注入.
 *
 * <h2>集群语义</h2>
 *
 * 框架假定一个 {@link TaskInstance} 由单个 JVM 全权执行, 跨 JVM 通过共享
 * {@code StateStore} 协调. 为支持乐观锁, 实现方应覆盖
 * {@link #save(TaskInstance, long)} 并使用
 * {@code UPDATE ... WHERE instance_id = ? AND version = ?} 形式的条件更新;
 * 行受影响为 0 时抛 {@link OptimisticLockException}.
 *
 * <h2>入参生命周期 (M1)</h2>
 *
 * 检查点路径传入的是 {@link TaskInstance#copy()} 出的不可变快照副本 (DESIGN §4.8):
 * 可安全锁外读取, 但不得持有引用跨调用使用、不得向入参写回; owner 认领与终态收尾
 * 仍传运行中的实例对象 (在实例 IO 串行锁内). 按"用完即弃"处理对两种形态总是正确的.
 *
 * <p>默认实现 {@link #save(TaskInstance, long)} 转发到 {@link #save(TaskInstance)},
 * 不提供乐观锁保护 — 仅适用于单进程测试场景.</p>
 */
public interface StateStore {

    /**
     * 无条件持久化实例. 框架保留此方法以兼容旧实现; 新实现请同时覆盖
     * {@link #save(TaskInstance, long)}.
     */
    void save(TaskInstance instance);

    /**
     * 带版本校验的持久化. 默认实现转发到 {@link #save(TaskInstance)} (无乐观锁);
     * 集群场景下的实现应使用条件更新, 冲突时抛 {@link OptimisticLockException}.
     *
     * <p>注意: 只实现本默认转发的 store 会让框架的 owner 认领 (H2) 与取消传播失效 ——
     * 并发调度同一实例时无人被拒绝, 状态互相覆盖. 实现方必须覆盖本方法并如实
     * {@link #supportsVersionedSave()}.</p>
     *
     * @param instance        要保存的实例
     * @param expectedVersion 期望的乐观锁版本, 等于调用方上次成功落盘/加载时的版本,
     *                        即 {@code instance.loadedVersion()}。注意它通常小于
     *                        {@code instance.version()}: 后者已包含本次修改的 {@code touch()} 自增,
     *                        正是要写入的新版本。
     * @throws OptimisticLockException 当持久化侧版本与 {@code expectedVersion} 不一致
     */
    default void save(TaskInstance instance, long expectedVersion) {
        save(instance);
    }

    /**
     * 本实现是否真正执行 {@link #save(TaskInstance, long)} 的版本校验.
     * 框架在 owner 认领时据此输出一次性 WARN (认领防御失效必须可见);
     * 依赖默认转发 {@code save(instance, v)} 的实现保持 {@code false}.
     */
    default boolean supportsVersionedSave() {
        return false;
    }

    /** 按 id 加载, 不存在返回 Optional.empty(). */
    Optional<TaskInstance> load(String instanceId);

    /** 删除实例. */
    void delete(String instanceId);

    /** 按状态过滤列出实例. */
    List<TaskInstance> listByStatus(NodeStatus status);
}