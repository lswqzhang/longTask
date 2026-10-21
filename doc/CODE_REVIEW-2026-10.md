# longTask 代码审查报告

- 日期：2026-10-21
- 基线：`da7db11`（工作区 clean）
- 范围：longtask-core / longtask-store-json / longtask-spring-boot-starter / longtask-test（~5053 行 Java，69 个文件）
- 验证：`mvn test` 全模块通过（exit 0）

## 一、总体评价

框架结构清晰：API 模型（StateGraph/TaskInstance/State）、解析（YamlGraphParser）、调度（DagScheduler+RetryExecutor）、存储 SPI（StateStore + JsonFileStateStore）分层合理，owner-JVM 契约、取消传播、SKIPPED 溯源、乐观锁重试等关键语义都有注释和设计文档（doc/DESIGN.md）背书。近几轮"加固"提交修复了一批真实并发缺陷（终态落盘基线重放、Throwable 兜底、dispatch/worker 池分离防自死锁、sidecar FileLock、safeName 折名碰撞拒绝），测试覆盖了取消冲突、resume、断点续跑、流水线调度等主路径。

剩余风险~~集中在两类~~已全部收敛：~~**多入口对"同一实例被并发执行"没有防御**（与集群前提耦合）~~（H2 已修：owner 认领 + 终态落盘权），~~**少数"静默失效"路径**~~（H1 resume 语义、H3 超时强制执行、M2 持久化异常吞掉、M3 替代上游误判、M4 乐观锁静默退化均已修）；余下仅 L 级细节清理（L1-L6）。

## 二、发现清单

### 高

**H1. `resume()` 对 FAILED 节点实际不会续跑，与类文档相反 —— 已修复（2026-10-21）**
- 位置：`DagScheduler.java:37-38`（文档声明"resume 时跳过 SUCCESS 节点, 续跑 PENDING / FAILED 节点"）vs `DagScheduler.java:240`（`pushReady` 把 `FAILED` 与 SUCCESS/RUNNING/SKIPPED 一样直接 `continue`）。
- 影响：对 `overall=FAILED` 的实例调 `resume()`：FAILED 节点不会被调度，下游带 `__skipped_by_failure__` 标记的节点复位后等不到 SUCCESS 上游，循环空转退出，`allReachedTerminal=false` → 再次落盘 FAILED。调用方以为"重跑失败节点"，实际得到一个静默 no-op。只有 `retry(instanceId, nodeId)` 显式重置才能续跑，但错误路径没有任何日志提示。
- 建议：要么在 `pushReady`/`recoverInterrupted` 把 FAILED 视为可重跑（清除 error、置 PENDING），要么在 `resume()` 入口对存在 FAILED 节点的实例直接抛异常并提示改用 `retry()`。当前文档必须修正。补一条 `ResumeTest` 用例锁定所选语义。
- 修复记录（2026-10-21，方案经两轮决策收敛为**入口硬拒绝**）：`DefaultLongTaskEngine.resume` 走 `resumeInternal(instanceId, rejectFailed=true)`，在版本/YAML 校验与取消清理之后、任何 mutate/落盘之前，对残余 FAILED 节点抛 `IllegalStateException`（零副作用，消息列出节点并指向 `retry`）；`retry` 走 `rejectFailed=false` 内部路径，保住"闭包外 FAILED 保持终态"的定向重试语义。兄弟 SKIPPED 救援改由 `retry(兄弟节点 id)` 承担（`recoverInterrupted` 本就连带复位所有带标记节点），INTEGRATION §6.3/§6.5 与 DESIGN §7.2/日志表/测试表同步改写。`DagScheduler` 类头注释与 `LongTaskEngine.resume/retry` javadoc 已与代码一致。`ResumeTest.resume_refuses_failed_nodes_and_retry_finishes_the_graph` 钉住：拒绝抛错 + store 原样 + retry 后整图 SUCCESS。

**H2. `submit()`/`resume()` 对正在运行的实例无占用检查，并发双跑会覆盖在跑实例的状态 —— 已修复（2026-10-21）**
- 位置：`DefaultLongTaskEngine.submit:79` / `resume:124`（直接 `scheduler.run`）；`DagScheduler.persistFinal:351-372`（冲突时"以 store 最新快照重放版本基线"强制落盘）。
- 影响：owner-JVM 假设写在注释里（`DagScheduler:40-47`），但框架入口不提供任何机制保证。第二个调度器把第一个 JVM 正在执行的 RUNNING 节点当作"已在跑"跳过（`pushReady:240`），立刻得出"无可跑节点"→ 整图 FAILED，`persistFinal` 再**刻意覆盖**并发写方的版本推进，把 RUNNING 节点改写成 SKIPPED。业务侧重复提交 / 多实例部署漏配派发层时，正常跑的任务会被判死且状态被破坏，恢复后双写更会互相打回。
- 建议：入口做最小防御——`submit`/`resume` 时若 store 中 `overall=RUNNING` 且 `updatedAt` 在最近 N 秒内，拒绝并抛 `IllegalStateException`；或提供基于 `save(instance, expectedVersion)` 的"认领"写（原子把 PENDING/FIRST-RUN 置 RUNNING）。至少在 README/INTEGRATION 把"重复提交 = 数据破坏"写明。
- 修复记录（2026-10-21，采纳建议中的"认领写"方案并延伸到终态落盘权）：`DagScheduler.run` 生成 per-run 随机 `claimToken`，派发任何节点前 `claimOwner` 把 `ownerToken`+`overall=RUNNING` 做一笔带版本认领写 —— 版本已被他人推进即抛 `OptimisticLockException`（`graph.claimConflict` WARN），零节点派发、零状态覆写（比"RUNNING+时间窗拒绝"更准：时间窗是启发式，认领是原子 CAS）。`persistFinal` 撞锁时回查最新快照 holder：非本令牌（已被 takeover）→ WARN `graph.finalClaimLost`、**放弃终态写**并上抛，不再无条件重放基线覆盖接管者；holder 为自家令牌或缺令牌历史快照时维持既有"重放 + 取消并回"路径，软取消语义与 5 次预算不变。`TaskInstance` 新增 `ownerToken` 字段并随 `JsonFileStateStore`/`InMemoryStateStore` 快照往返；`StateStore` 新增 `supportsVersionedSave()`（默认 false → 一次性 `graph.versionlessStore` WARN，M4 的静默退化由此可见）。崩溃接管天然通过（无人推进版本），串行重入不自撞（加载后基线对齐）。DESIGN §4.2/§4.4/§7/日志表/异常表、INTEGRATION §8.1 契约与 JDBC 骨架/§9.5/§9.6/§10.1/§10.2/§11 已同步。`OwnerClaimTest` 4 例钉住：认领撞锁零派发、takeover 后终态写放弃且磁盘保留接管者状态、死 token 快照可被 resume 认领接管换新、串行重复 submit 幂等。

**H3. 节点 `timeout` 不强制执行：挂死的业务节点 = 整图永久挂死 —— 已修复（2026-10-21）**
- 位置：`RetryExecutor.java:74-79`（timeout 只进日志与 `NodeContext`）；`DagScheduler.awaitWorkerSignal:182-187`（60s poll 只 WARN 不超时退出）。
- 影响：DESIGN.md:173-174 已明确这是声明性元数据、"需要超时中断由业务节点自行实现"，所以不算隐藏 bug；但运维后果是真实的：一个不返回的节点永远占 inFlight 槽位，协调线程每 60s 打一条 `noSignal` WARN，整图无终态、无告警升级路径，cancel 也只能等该节点自己检查 `cancellationRequested()`。对以"长时间任务"为定位的框架，这是最可能踩中的生产事故形态。
- 建议：至少提供兜底开关——调度器级 `maxRunMillis` 超时后允许落 `FAILED(timeout exceeded)` 终态并放弃等待（worker 线程留 daemon）；或在 starter README 首屏提示"必须业务自带超时"。
- 修复记录（2026-10-21，采纳"落终态并放弃等待"并做到 **per-attempt 粒度**）：`runManaged` 的在途计数换成 `NodeHandle` 表（future/deadline/abandoned/finished），`awaitWorkerSignal` 等待窗口收缩到最近截止期，每轮返回前两步裁决——第一拍 `Future.cancel(true)`（`node.timeout.interrupt`，可中断节点走常规 FAILED）；2s 宽限后第二拍判弃（`node.timeout.abandoned`）：调度器替节点落 `FAILED("TimeoutException: ...abandoned...")`（文本入 `nodeErrors`，未扩 `__` 保留键面），整图立即收敛，不等僵尸。僵尸拒写靠 worker 检查点换成 `persistGuarded`（abandoned 即抛包内 `NodeAbandonedException`），收尾前 `reassertAbandoned` 兜内存态；worker 开头 `Thread.interrupted()` 清池线程残留中断标记。心跳按 attempt 刷新（每跃迁重置 deadline），重试总时长超单个 timeout 不误杀。开关 `longtask.scheduler.timeout-enforcement` 默认**开**（timeout 由声明性变强制性，属行为变更；关 = 逐字节旧行为）。超时终态即节点 FAILED，自动接 H1 的 resume 硬拒绝 / `retry(nodeId)` 恢复语义。已知残余风险（如实记录）：判弃只保证**磁盘终态**不被翻案，僵尸线程的外部副作用可能继续发生，节点必须幂等。DESIGN §4.2/§4.6/配置表/日志表、INTEGRATION §6.4/§6.6/§7/§11 已同步。`TimeoutEnforcementTest` 4 例钉住 interrupt 收敛、判弃+迟到回写被拒（store 版本纹丝不动）、per-attempt 心跳、开关关闭退回旧行为。

### 中

**M1. `mutateAndCheckpoint` 持实例监视器锁做磁盘 IO —— 已修复（2026-10-21）**
- 位置：`TaskInstance.java:116-119`；checkpoint 链路 → `JsonFileStateStore.save:114`（`synchronized` 类锁 + FileLock 最长 2s + 可选 fsync）。
- 影响：所有并发 worker 的状态变更被最慢一次落盘串行化；NFS/慢盘上吞吐显著退化。两层锁（实例 monitor → store monitor/文件锁）目前方向一致、无反向持锁路径，暂无死锁证据，但任何新代码在 store 回调实例同步方法（如 `Snapshot.of` 改为调用同步 getter）时会引入死锁面。
- 建议：缩小临界区——锁内只做 mutation 并拷贝出 Snapshot，落盘移到锁外；或改为"每实例单写者队列"。
- 修复记录（2026-10-21，采纳"锁内拷贝、锁外落盘"，以实例级公平 `ioMutex` 保持写串行，而非后台队列——M2 刚建立的同步失败语义与取消传播时序不动）：`mutateAndCheckpoint` 三段式——monitor 内 mutation + `copy()` 出不可变全量快照 → 释放 monitor → `ioMutex` 下落盘，锁序恒定 `monitor →（释放）→ ioMutex → store 锁`。签名换 `Consumer<TaskInstance>`（回调收快照副本，public API 破坏性变更，1.x 未发布不留兼容包袱）。两个关键守卫：**乱序守卫**——线程可能在"拷贝后、抢锁前"被调度推迟导致旧快照后到，`version ≤ 已落基线` 的过期快照直接跳过（全量嵌套超集保证跳过安全，杜绝版本倒退覆盖）；**基线推进用 `snapshot.version()`** 而非活实例版本（IO 期间仍有并发 touch，读活版本会推过头导致下次自撞乐观锁——三段式最容易埋的新 bug）。`claimOwner`/`persistFinal` 整体进 `ioMutex`，收尾写与在途检查点写盘严格互斥（顺带收掉 H3 记录的交错窗口）。SPI 口径：检查点路径 store 收到快照副本、不得持有/回写入参（INTEGRATION §8.1 第 8 条）。收益边界如实：store 内部本就串行，解除的是 monitor 被 IO 占住——慢盘下跃迁不再互卡、死锁面消除，fsync/FileLock 吞吐上限不变。DESIGN 新增 §4.8 + §4.2/§4.4/§5/§11 同步，INTEGRATION §8.1 同步。`M1IoDecouplingTest` 3 例钉住 IO 在途跃迁不阻塞（旧代码会卡）、过期快照跳过、抖动 store 下落盘版本严格递增。

**M2. checkpoint 失败路径吞掉持久化异常，失败落盘依赖最后一搏 —— 已修复（2026-10-21）**
- 位置：`RetryExecutor.markFailed:129-132`（persistError 仅 WARN，节点保留内存态）；成功路径 `RetryExecutor:81-87`（`stateUpdates` 已写入共享 State 后 checkpoint 才抛）。
- 影响：FAILED/error 只能靠 `persistFinal` 基线重放落盘；若该次也失败（store 持续写不进），节点在 store 侧停在 RUNNING、error 信息只剩日志——resume 时经 `recoverInterrupted` 复位重跑，业务侧若依赖 error 表做告警会漏。成功路径"状态已更新但节点终态未落"的中间态，resume 重跑后会把 putAll 再执行一遍，业务需幂等（文档未强调）。
- 建议：`markFailed` 对 persistError 至少升级为 ERROR 级并带节点上下文；DESIGN.md 补一节"checkpoint 失败后 State 与节点状态可能不一致，节点必须幂等"。
- 修复记录（2026-10-21，三个决策点均按推荐：判 FAILED / 不加重试落盘 / 协调线程容错）：① `markFailed` 的 persistError 由 WARN 升 **ERROR**（`node.failed.persist_error` 带 `instanceId/nodeId/attempt/cause`），注释修正为"mutation 先于 checkpoint 执行、内存已 FAILED"；② 成功路径检查点单独归因——写不进即 ERROR `node.success.persist_error` + 判 FAILED，error 文案 `CheckpointPersistException: node succeeded but checkpoint persist failed: <cause>`，与业务失败在数据上可区分（包内私有 `CheckpointPersistFailure` 包装保证不再进业务失败分支；取消照旧转 `TaskCancelledException`）；③ 补上 H3 引入的两处协调线程裸落盘——判弃终态与剪枝 SKIPPED 写不进只 ERROR `scheduler.persistDegraded` 降级继续，协调线程（全图唯一收敛路径）不再被单次落盘失败击穿；④ DESIGN 新增 §4.7「检查点失败语义」、INTEGRATION 新增 §6.7（**节点必须幂等**升格为硬要求，含 stateUpdates 重放依据），日志表两处同步。残留（如实记录，非缺陷）：`persistFinal` 也失败时磁盘滞留 RUNNING、异常上抛——窗口内进程崩溃按 RUNNING 复位重跑。`CheckpointFailureTest` 4 例用谓词化 FlakyStore 钉住四条路径。

**M3. `isAlternativeUpstream` 启发式可让整图永久 FAILED —— 已修复（2026-10-21）**
- 位置：`DagScheduler.java:253, 271-283`；配合 `allReachedTerminal:315-321`。
- 影响：当 U→N、O→N 两条活跃边且 O 可达 U 时，N 不等 U。若 U 自身因条件边永远不会被 `markInactiveBranches` 置终态（其上游迟迟不落定，或 U 的另一条入边条件不满足但 U 一直 PENDING），U 既不跑也不剪 → `allReachedTerminal=false` → 整图判 FAILED，且归因不直观。另外该判定对每个待调度节点的每条上游边各跑一次 DFS（`isReachable:98-112` 为 O(V·E) 每次），大图调度是 O(V²·E) 量级。
- 建议：把"替代上游"限定为 U 已在某条从 O 出发的活跃路径上（用活跃边做可达性，而非图结构可达）；`isReachable` 预计算传递闭包缓存。增加该场景的最小复现测试。
- 修复记录（2026-10-21，**未采纳字面建议**——实施前推演发现"活跃边可达"会把启发式当初要救的菱形汇聚改回死锁：PASS 分支下 O 到已剪上游 U 的路径本身不活跃，U 不再被豁免而 U→N 无条件边恒活跃 → N 永久 PENDING。改为整体删除启发式、按"死分支精确传播"重建语义）：① `pushReady` 判据换成事实而非猜测——活跃上游 `SUCCESS` 或"已被条件剪枝的 SKIPPED（无 `__skipped_by_failure__` 标记）"都不再阻塞，且要求至少一个活跃上游 `SUCCESS`（水流到达过，全死分支不空转点火）；② `markInactiveBranches` 增加**级联**：全上游落定、无活跃 SUCCESS、有活跃边来自已剪上游 → 同样置 SKIPPED（无标记），迭代到不动点覆盖多级链，WARN `graph.branchPruned` 带 `upstreamPruned=true`——这同时堵死了"永久 FAILED"的主通道（被剪上游的无条件下游永远 PENDING，旧启发式只救多上游汇聚、单链漏救）；③ `isAlternativeUpstream` 与 `StateGraph.isReachable`（唯一调用方）删除，结构 DFS 消失，误放行（伪替代路径让 N 抢在真依赖 U 前派发、违反拓扑序）随之根治；④ 性能改由 `StateGraph` 惰性**邻接索引**承接：`edge/upstreamOf/downstreamOf` 从 O(E) 全表扫降 O(度数)，调度轮无 DFS。行为收紧口径：菱形汇聚点火从"替代上游 PENDING 即放行"改为"剪枝落定后放行"，更保守。DESIGN §4.3（重写 + 历史注记）/§4.2 伪码/状态表/日志表/测试矩阵、INTEGRATION §3.5/§6.5 表/§11.1 日志表已同步。`AlternativeUpstreamTest` 4 例钉住：菱形汇聚照常 SUCCESS、伪替代路径不再抢跑（下游断言真依赖产物已在 State）、死分支单链级联剪枝收敛 SUCCESS（旧版判 FAILED）、级联结果 resume 保持。

**M4. `StateStore` 无版本 `save(instance)` 兼容路径静默失去乐观锁 —— 已修复（2026-10-21）**
- 位置：`StateStore.java:31, 44-46`（default 版本转发到无条件 save）。
- 影响：第三方 store 只实现旧签名时，取消/乐观锁整套机制静默退化为 last-writer-wins，编译期与运行期都没有提示。测试用 `InMemoryStateStore` 正是这种实现。
- 建议：把带版本 save 提为抽象方法（1.x 至少加默认实现抛 `UnsupportedOperationException` 的选项或 WARN 一次）。
- 修复记录（2026-10-21，采纳建议强版"提为抽象方法"；实施前实测：框架自身写路径 6 处调用点 100% 走带版本 save，仓内四个 store 实现均已覆盖——倒转契约编译零波及，破坏面只落在"未覆盖的第三方实现"，正是要拦的对象）：① `save(TaskInstance, long)` 改 **abstract**，默认转发删除——"只实现无条件写"的 store 从运行期静默退化提前到**编译期报错**（框架未发布不留兼容，与 M1 签名口径一致）；② 无条件 `save(TaskInstance)` 保留 abstract，语义改窄为 setup/迁移/工具的 upsert 原语，框架零依赖（JDBC 实现可与条件写共用同一路径）；③ `supportsVersionedSave()` 原样保留——它的敌人是"覆盖了带版本方法但忽略 expectedVersion"的谎报实现，签名强制消灭不了谎报；`graph.versionlessStore` WARN 文案随调为"未做真实版本校验"。DESIGN §5 表+契约段、INTEGRATION §8.1 接口骨架+契约第 1/7 条已同步。固化（`CustomStateStoreTest` +2 例，共 3 例）：框架全部写路径走带版本 save（无条件写计数恒 0）且乐观锁链严丝合缝（首笔 expected=0、其后每笔 expected==上一笔落盘版本、written 严格递增）；谎报型 false store 上单 JVM 调度照常收敛（退化可见、不破坏单机语义）。
- 进展（历史）：随 H2 曾新增 `supportsVersionedSave()`（默认 false）+一次性 `graph.versionlessStore` WARN 作过渡缓解。

### 低

- **L1. 重复边未校验**：`YamlGraphParser:101-131` 允许同一 `A→B` 出现两条边；`StateGraph.edge:79-84` 只返回第一条，第二条的条件被静默丢弃。建议解析期拒绝 (from,to) 重复。
- **L2. `entry` 字段只校验不使用**：调度由"入度为 0"驱动，与 entry 无关联；无上游的孤立节点会立即并行执行。建议要么让 pushReady 从 entry 可达集出发，要么在校验里禁止 entry 之外存在零入度节点（或至少 WARN）。
- **L3. starter 细节**：`SpringNodeRegistry` 用 **bean name 当节点 type**（约定未写在 INTEGRATION.md 显眼处），构造参数 `ObjectProvider<NodeExecutor[]>` 完全未使用；`longTaskExecutor` 用 fixed pool 却命名 maxPoolSize（无扩缩语义）；`DefaultLongTaskEngine.dispatchExecutor`（cached, daemon）无 shutdown 出口。
- **L4. `listByStatus` 排序 NPE**：`JsonFileStateStore:271` 按 `updatedAt` 排序，手工构造/历史缺字段的快照 `updatedAt=null` 会抛 NPE 逃逸出坏文件容错循环。
- **L5. `shortHash` 名不副实**：`RetryExecutor:138-141` 只哈希 class+message，不含栈帧，`stackHash` 字段易误导排障。
- **L6. `when:` 简写只在文档、不在解析器**（M3 排查时顺带发现）：`YamlGraphParser:117-129` 读取顶层 `when` 但从不消费顶层 `equals`，凡写 `{ when: key, equals: V }` 必抛 `edge.when requires equals`；DESIGN §4.3 与 INTEGRATION §3.5 已改为"仅 `condition:` 对象形式可用"并挂本待办。建议解析器补读 `equals`（或两处文档彻底删除简写口径）。

## 三、做得好的点（抽查确认）

- `persistFinal` 对乐观锁冲突的"重放基线 + 回带取消标记 + SUCCESS 优先于取消意图"设计有明确注释与测试（RuntimeHardeningTest 的 cancel-conflict 场景在日志里可见）。
- worker 捕获 `Throwable`、`RejectedExecutionException` 回滚在途计数、`awaitWorkerSignal` 有 noSignal 兜底唤醒——调度主循环没有已知的永久阻塞路径（~~除 H3 的节点挂死~~；H3 已由超时强制执行闭环，见 §H3 修复记录）。
- JsonFileStateStore：tmp+ATOMIC_MOVE、可选 fsync、咨询锁失效一次性降级 WARN、折名碰撞 `requireOwner` 拒绝、坏快照包 `CorruptedStateStoreException` 且 `listByStatus` 跳过不静默。
- SKIPPED 双轨语义（剪枝 vs 失败兜底标记）+ resume 只复位带标记节点，溯源清晰且有针对性测试。
- dispatch 池与 node 池分离并注释了自死锁成因。

## 四、测试覆盖评估

通过的核心场景：取消冲突、崩溃恢复、SKIPPED 溯源、流水线调度、YAML 校验、版本兼容、JSON store 单进程语义。缺口（对应上文）：
1. ~~resume-on-FAILED 语义固化（H1）~~ 已钉（`ResumeTest`）；
2. ~~同实例并发 submit/resume 的破坏性验证（H2）~~ 已钉（`OwnerClaimTest` 4 例）；
3. ~~节点挂死下的调度器行为（H3）~~ 已钉（`TimeoutEnforcementTest` 4 例）；
4. ~~替代上游 + 条件边组合导致整图 FAILED 的最小复现（M3）~~ 已钉（`AlternativeUpstreamTest` 4 例，含误放行复现与菱形汇聚回归保护）；
5. ~~`save(instance, expectedVersion)` 默认转发导致乐观锁退化（M4）~~ 已修并钉（契约倒转为抽象方法 + `CustomStateStoreTest` 链连续性/谎报对照两例）。

## 五、建议处理顺序

1. ~~H1~~（已修复）→ 2. ~~H2~~（已修复：owner 认领 + 终态落盘权）→ 3. ~~H3~~（已修复：per-attempt 超时强制，中断→判弃）→ 4. ~~M2~~（已修复：落盘失败可见 + 归因分离 + 协调线程容错）/ ~~M4~~（已修复：带版本 save 提为抽象方法，静默退化改编译期暴露）→ 5. ~~M1~~（已修复：三段式临界区 + ioMutex 写串行 + 乱序守卫）/ ~~M3~~（已修复：删启发式、死分支精确传播 + 级联剪枝 + 邻接索引）→ 6. L 级清理（含 M3 排查中新增的 L6，H/M 级全部闭环）。
