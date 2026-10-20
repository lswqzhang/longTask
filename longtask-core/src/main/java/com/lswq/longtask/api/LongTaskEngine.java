package com.lswq.longtask.api;

import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;

import java.util.concurrent.Future;

/**
 * 流程执行入口(API). 用户通过 Spring Bean 取得.
 *
 * <h2>集群契约 (cluster contract)</h2>
 *
 * 框架定位为长任务执行 JAR, 不内置服务化组件 (无 leader / 无心跳 / 无派发).
 * 业务侧需提供以下基础设施以支持集群部署:
 * <ul>
 *   <li><b>StateStore 实现</b> — 共享存储 (JDBC / Redis / Etcd…),
 *       覆盖 {@link com.lswq.longtask.api.spi.StateStore#save(TaskInstance, long)}
 *       以提供乐观锁.</li>
 *   <li><b>任务派发器</b> — 消息队列 / DB poll / RPC, 决定哪个 JVM 持有某个 instance.</li>
 *   <li><b>失败检测 / 重派发</b> — 检测到 instance 卡死时, 直接改 StateStore 中
 *       RUNNING → PENDING, 然后由派发器重新投递到另一 JVM.</li>
 * </ul>
 *
 * <h3>单 JVM 拥有原则</h3>
 *
 * 一个 {@link TaskInstance} 从开始到结束由同一 JVM 负责; 不同 JVM 之间不会协调
 * 同一个实例. 业务侧必须保证同一时间只有一个 JVM 调用本接口.
 *
 * <h3>框架侧的 owner 认领 (防御, 非替代)</h3>
 *
 * 框架在每次 run 开工前用随机 ownerToken 对实例做一次带版本的认领写: 版本已被他人推进
 * 则拒绝派发任何节点 (抛 {@link com.lswq.longtask.api.exception.OptimisticLockException});
 * 终态落盘撞锁且最新快照 holder 是他人 token 时放弃终态写, 不覆盖接管者进度.
 * 该防御把"双 JVM 同时调度同一实例"从静默互相覆盖变成响亮失败, 但派发正确性仍归业务侧;
 * StateStore 若未实现真实版本校验
 * ({@link com.lswq.longtask.api.spi.StateStore#supportsVersionedSave()} 返回 false),
 * 防御整体失效, 框架只打一次性 WARN.
 *
 * <h3>{@link #submit(String, String, State)} 的可重入性</h3>
 *
 * {@code submit} 是幂等可重入入口: 同一 instance 多次提交效果为
 * "检查版本后从最新持久化状态续跑". 集群下:
 * <ol>
 *   <li>JVM-A 收到 instance-X, 加载 (version=N), 开始执行, 中途崩溃.</li>
 *   <li>业务侧检测到卡死, 在 StateStore 上将 RUNNING 节点重置为 PENDING.</li>
 *   <li>业务侧把 instance-X 派发到 JVM-B.</li>
 *   <li>JVM-B 调 {@code submit(...)} → 加载 (version=M > N) → 续跑.</li>
 * </ol>
 *
 * <h3>{@link #retry}/{@link #resume}/{@link #cancel} 是 owner-only</h3>
 *
 * 这三个方法假定调用 JVM 是该 instance 的当前拥有者, 内部 mutate → 写
 * 共享 StateStore 后立即进入本地调度. 跨 JVM 调用应直接通过 StateStore
 * 修改 {@code overall} 或节点状态, 不通过本接口.
 *
 * <h3>乐观锁策略</h3>
 *
 * 框架不为节点边界检查点自动重试
 * {@link com.lswq.longtask.api.exception.OptimisticLockException}.
 * 调用方 (通常是消息层 / 派发器) 应捕获后决定:
 * <ul>
 *   <li>重新派发到另一 JVM (适用 message redelivery / 双写场景);</li>
 *   <li>在业务侧重试 {@code submit(...)} (适用同 JVM 串行调用);</li>
 *   <li>放弃并记录失败 (适用版本冲突表明长期 stale).</li>
 * </ul>
 */
public interface LongTaskEngine {

    /**
     * 阻塞至完成, 返回最终 TaskInstance.
     * 节点 timeout 按 attempt 强制执行 (DESIGN §4.6): 挂死节点会被中断/判弃, 本调用不会因
     * 单个节点不返回而永久阻塞; 判弃的节点终态是 FAILED, 恢复走 {@link #retry(String, String)}.
     */
    TaskInstance submit(String yamlPath, String instanceId, State initial);

    /** 异步提交. */
    Future<TaskInstance> submitAsync(String yamlPath, String instanceId, State initial);

    /**
     * 从持久化恢复并续跑: 重跑被打断的 RUNNING / PENDING 节点与带 {@code __skipped_by_failure__}
     * 标记的 SKIPPED 节点. FAILED 是终态、不在重调度范围内 —— 若实例残余 FAILED 节点,
     * 直接抛 {@link IllegalStateException} 且不改任何落盘状态 (空转一圈原样 FAILED 的
     * "假续跑"会被拒绝, 而不是静默返回). 重跑失败节点、或救回带标记的兄弟分支, 都用
     * {@link #retry(String, String)}.
     */
    TaskInstance resume(String instanceId);

    /**
     * 单节点重跑并续下游: 把目标节点及其传递下游复位为 PENDING 后进入续跑调度.
     * 复位范围是闭包内, 与目标无上下游关系的兄弟分支保持原状态 (带标记的 SKIPPED 兄弟
     * 会由恢复逻辑一并复位重跑); 闭包外的 FAILED 节点保持终态.
     */
    TaskInstance retry(String instanceId, String nodeId);

    /** 查询当前状态(不触发执行). */
    TaskInstance status(String instanceId);

    /** 取消(标记 FAILED, 不中断正在跑的节点). */
    TaskInstance cancel(String instanceId);
}