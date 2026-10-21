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
 * {@code StateStore} 协调. 框架的全部写路径都调用 {@link #save(TaskInstance, long)}
 * (M4 起为唯一必选写口, 无默认转发 —— 只实现无条件写的 store 编译不过, 乐观锁
 * 退化在编译期暴露而非运行期静默发生). 实现必须使用
 * {@code UPDATE ... WHERE instance_id = ? AND version = ?} 形式的条件更新;
 * 行受影响为 0 时抛 {@link OptimisticLockException}.
 * {@link #save(TaskInstance)} 保留为无条件 upsert 原语 (setup/迁移/工具场景),
 * 框架自身不调用它 —— 它的实现可以复用条件写路径, 但不再被框架依赖.
 *
 * <h2>入参生命周期 (M1)</h2>
 *
 * 检查点路径传入的是 {@link TaskInstance#copy()} 出的不可变快照副本 (DESIGN §4.8):
 * 可安全锁外读取, 但不得持有引用跨调用使用、不得向入参写回; owner 认领与终态收尾
 * 仍传运行中的实例对象 (在实例 IO 串行锁内). 按"用完即弃"处理对两种形态总是正确的.
 */
public interface StateStore {

    /**
     * 无条件持久化实例 (upsert). 框架不调用本方法 —— 它服务于 setup、数据迁移与
     * 工具场景; 实现方可复用条件写路径. 集群 store 仍须覆盖
     * {@link #save(TaskInstance, long)} 做真实版本校验.
     */
    void save(TaskInstance instance);

    /**
     * 带版本校验的持久化 —— 框架唯一的写路径 (认领、检查点、终态都走这里), M4 起为
     * 抽象方法: 不存在"默认转发到无条件写"的静默退化选项.
     *
     * <p>覆盖了本方法但忽略 {@code expectedVersion} 的实现仍属谎报, 必须如实
     * {@link #supportsVersionedSave()}: 框架据此打一次性 WARN, owner 认领 (H2)
     * 与取消传播在该 store 上不构成防御.</p>
     *
     * @param instance        要保存的实例
     * @param expectedVersion 期望的乐观锁版本, 等于调用方上次成功落盘/加载时的版本,
     *                        即 {@code instance.loadedVersion()}。注意它通常小于
     *                        {@code instance.version()}: 后者已包含本次修改的 {@code touch()} 自增,
     *                        正是要写入的新版本。
     * @throws OptimisticLockException 当持久化侧版本与 {@code expectedVersion} 不一致
     */
    void save(TaskInstance instance, long expectedVersion);

    /**
     * 本实现是否真正执行 {@link #save(TaskInstance, long)} 的版本校验.
     * 框架在 owner 认领时据此输出一次性 WARN (认领防御失效必须可见);
     * "覆盖了 {@code save(instance, v)} 但忽略 expectedVersion"的实现必须保持 {@code false}.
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