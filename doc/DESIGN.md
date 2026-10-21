# longTask — 设计方案与实现细节

> 一个用于长时任务的执行框架（Java，类 LangGraph）。DAG 流程由 YAML 声明；
> 引擎负责拓扑调度、并发执行、版本兼容、重试与持久化恢复。
> 提供 Spring Boot 自动装配与 JSON 文件型 `StateStore`，参考演示将 PPT 转为 HTML 并上传。

| 关键指标 | 值 |
| --- | --- |
| Java 运行时 | 21 |
| Spring Boot | 3.4.0 |
| Jackson (BOM) | 2.22.3 |
| SLF4J / Log4j2 | 2.0.20 / 2.26.1 |
| JUnit | 5.11.3 |
| Maven Modules | 5 |
| SPI 契约 | 3（`StateStore` / `NodeRegistry` / `VersionResolver`） |
| Demo 节点 / NodeExecutor | 10 个节点 / 9 个实现（`extractImageNode` 被两个节点复用） |
| 集成测试 | `longtask-test` 17 类 / 45 例 + `longtask-store-json` 9 例 = 54 例全绿 |
| 指数退避封顶 | 5 min（`MAX_BACKOFF_MS = 5L * 60L * 1000L`） |
| 当前版本 | `1.0.0` |
| 对齐提交 | `82b42b6` + 两轮加固（① `default-*` fallback 实装、死字段删除、`retry.backoff` 解析修复、dispatch 池拆分、条件边剪枝告警、去波次屏障；② `CancellationRegistry` 泄漏、节点 `Error` 不再被吞、类型化异常不再被裹成 `RuntimeException`） |

---

## 目录

1. [模块结构](#1-模块结构)
2. [Demo 流程 DAG（flow.yaml）](#2-demo-流程-dagflowyaml)
3. [节点状态与转移](#3-节点状态与转移)
4. [引擎执行循环](#4-引擎执行循环)（含条件路由、乐观锁、协作式取消、超时强制执行、检查点失败语义、临界区与写序）
5. [SPI 契约](#5-spi-契约)
6. [重试与退避](#6-重试与退避)
7. [持久化与恢复](#7-持久化与恢复)
8. [集成测试矩阵](#8-集成测试矩阵)
9. [配置（application.yml → LongTaskProperties）](#9-配置applicationyml--longtaskproperties)
10. [观测面](#10-观测面)
11. [集群与并发契约](#11-集群与并发契约)

---

## 1. 模块结构

五个 Maven 模块，自下而上：

- **`longtask-core`** — API/调度核心，无外部依赖（仅 Jackson YAML）。
- **`longtask-store-json`** — 默认持久化实现（依赖 `longtask-core` + Jackson JSR-310）。
- **`longtask-spring-boot-starter`** — Spring 自动装配。
- **`longtask-demo`** — PPT→HTML 的参考流程。
- **`longtask-test`** — 脱离 Spring 的集成测试。

```text
                          ┌───────────────────────┐
                          │     longtask-test     │
                          │  (BaseEngineTest 等)  │
                          └─────────┬─────────────┘
                                    │
                ┌───────────────────┼───────────────────┐
                │                   │                   │
                ▼                   ▼                   ▼
       ┌────────────────┐  ┌────────────────┐  ┌────────────────────┐
       │ longtask-demo  │  │longtask-spring │  │ longtask-store-    │
       │  (10 个节点)   │  │ -boot-starter  │  │       json         │
       └───────┬────────┘  └────────┬───────┘  └─────────┬──────────┘
               │                   │                    │
               └───────────────────┼────────────────────┘
                                   ▼
                       ┌───────────────────────┐
                       │     longtask-core     │
                       │   API + scheduler     │
                       └───────────────────────┘
```

### 1.1 `longtask-core`

- 包：`com.lswq.longtask.{api,scheduler,parser,engine,internal}`
- 依赖：无（仅 Jackson YAML）
- 产物：
  - `LongTaskEngine`（接口）/ `DefaultLongTaskEngine`（实现，含 `submit / submitAsync / resume / retry / status / cancel`）
  - `DagScheduler`（拓扑调度 + 条件路由 + 检查点落盘）、`RetryExecutor`（重试与状态写入）、`CancellationRegistry`（单 JVM 取消信号表）、`NodeContext`、`NodeExecutor`
  - `YamlGraphParser` + `YamlHash` + `DefaultVersionResolver`
  - SPI：`StateStore`、`NodeRegistry`、`VersionResolver`
  - 模型：`StateGraph`、`GraphNode`、`GraphEdge`（可带条件）、`NodeResult`、`RetryPolicy`、`Backoff`、`SemVer`、`State`、`TaskInstance`（带乐观锁版本号与 `ownerToken` 认领令牌）
  - 异常：`RetryableException`、`GraphValidationException`、`IncompatibleGraphVersionException`、`NodeNotFoundException`、`OptimisticLockException`、`TaskCancelledException`、`CorruptedStateStoreException`

### 1.2 `longtask-store-json`

- 包：`com.lswq.longtask.store.json`
- 依赖：`longtask-core` + Jackson JSR-310
- 产物：
  - `JsonFileStateStore`：一个 `.json` 文件对应一个 `TaskInstance`，另有 `{safeName(id)}.lock` sidecar
  - 通过 `createTempFile` + fsync + `Files.move(ATOMIC_MOVE)` 实现持久原子写入（不支持原子 rename 时一次性 WARN 后降级为 `REPLACE_EXISTING`）
  - 覆盖 `save(instance, expectedVersion)`：先用 sidecar `FileLock` 跨进程串行化"读-校验-写"（等锁上限 2s），再读已落盘文件的 `version` 做乐观锁校验，不一致抛 `OptimisticLockException`；文件系统不支持咨询锁时一次性 WARN 后退化为进程内串行
  - 读写都校验快照 `instanceId` 与请求一致，拒绝折名碰撞（`order/1` vs `order_1`）静默互相覆盖
  - `Snapshot` POJO ⇄ `TaskInstance` 双向映射（含 `version` 与 `ownerToken`）；未知字段容忍，取值无法解析判为快照损坏
  - `listByStatus` 扫描 rootDir（仅适合小规模运维），坏文件跳过并打 WARN
  - 自带 9 个单元测试 `JsonFileStateStoreTest`：原子写 + 带版本检查点可回读、拒绝 stale `expectedVersion`、损坏快照抛错、未知字段容忍/坏枚举抛错、碰撞拒绝、delete 清 sidecar、list 跳过坏文件、等锁有界、锁不支持时一次性降级

### 1.3 `longtask-spring-boot-starter`

- 包：`com.lswq.longtask.starter`
- 依赖：`longtask-core` + `longtask-store-json`
- 产物：
  - `LongTaskAutoConfiguration`（`@Configuration` + `@EnableConfigurationProperties`）
  - `LongTaskProperties`（`longtask.*`）
  - `SpringNodeRegistry`（构造时用 `ApplicationContext.getBeansOfType(NodeExecutor.class)` 建表，按 bean name = `type` 查表，缺失抛 `NodeNotFoundException`；`ObjectProvider<NodeExecutor[]>` 参数当前未使用）
  - `ThreadPoolExecutor` Bean：`Executors.newFixedThreadPool(max-pool-size)`，`destroyMethod = "shutdown"`
  - `YamlGraphParser` Bean：把 `default-timeout` / `default-retry.*` 组装成节点级 fallback
  - `LongTaskEngine` Bean：`parallelism` 取 `max-pool-size`，并注入上面的 `YamlGraphParser`（以上 Bean 均 `@ConditionalOnMissingBean`）

### 1.4 `longtask-demo`

- 包：`com.lswq.longtask.demo.{nodes, DemoRunner, DemoOperatorsRunner}`
- 依赖：`longtask-core` + `longtask-spring-boot-starter`
- 产物：
  - 9 个 `NodeExecutor` 实现（`PptLoadNode` … `HtmlGenerateNode`），支撑 `flow.yaml` 的 10 个节点（`extractImageNode` 同时挂到 `extract_image` 与 `extract_ppt_original`）
  - `flow.yaml`：PPT → extract → (并行) → insert → upload → HTML
  - `DemoRunner`（`CommandLineRunner`，跑一次完整流程，`longtask.demo.enabled` 控制）
  - `DemoOperatorsRunner`（逐个演示 `submitAsync / status / retry / cancel / resume`，各有 `longtask.demo.ops.*` 独立开关）
  - `BAD_CASE` Log4j2 Marker，用于关键错误路径

### 1.5 `longtask-test`

- 包：`com.lswq.longtask.test` + `.store`
- 依赖：`longtask-demo` + `longtask-store-json` + `spring-boot-starter-test` + log4j2（`log4j-core` / `log4j-slf4j2-impl`）
- 产物：
  - `BaseEngineTest`（in-memory engine 装配：`Executors.newFixedThreadPool(8)` + `InMemoryStateStore` + `SimpleNodeRegistry`，flow 取 `src/test/resources/flow.yaml`）
  - `InMemoryStateStore`（对齐生产语义的副本 store：存取独立副本 + 真实带版本校验 + `failNextSavesWithConflict(n)` 冲突注入旋钮）、`SimpleNodeRegistry`
  - 17 个测试类（详见 §8），其中 `JsonFileStoreEngineTest` 把引擎接到生产 `JsonFileStateStore` 上跑，覆盖带版本写这条集群路径

---

## 2. Demo 流程 DAG（flow.yaml）

10 节点 / 5 层 / 2 处并行（`image_info` ‖ `aspose_restore` → `insert_image`）。

```mermaid
flowchart LR
    ppt([ppt]) --> extract_image([extract_image])
    extract_image --> extract_ppt_original([extract_ppt_original])
    extract_image --> delete_image([delete_image])
    extract_ppt_original --> image_info([image_info])
    delete_image --> aspose_restore([aspose_restore])
    image_info --> insert_image([insert_image])
    aspose_restore --> insert_image
    insert_image --> extract_aspose_raster([extract_aspose_raster])
    extract_aspose_raster --> upload_image([upload_image])
    upload_image --> html([html])

    classDef retry fill:#fff7e6,stroke:#d4a017,color:#7a4f00;
    class extract_image,aspose_restore,upload_image retry
```

节点详细配置：

| 节点 ID | 类型 (Bean name) | 超时 | 重试 |
| --- | --- | --- | --- |
| `ppt` | `pptLoadNode` | 60 000 ms | — |
| `extract_image` | `extractImageNode` | 60 000 ms | 3 × 1 000 ms FIXED |
| `extract_ppt_original` | `extractImageNode` | 60 000 ms | — |
| `delete_image` | `deleteImageNode` | 默认 5 min | — |
| `image_info` | `imageInfoNode` | 默认 5 min | — |
| `aspose_restore` | `asposeRestoreNode` | 300 000 ms | 3 × 5 000 ms EXPONENTIAL |
| `insert_image` | `insertImageNode` | 默认 5 min | — |
| `extract_aspose_raster` | `extractFinalNode` | 120 000 ms | — |
| `upload_image` | `imageUploadNode` | 默认 5 min | 5 × 2 000 ms EXPONENTIAL |
| `html` | `htmlGenerateNode` | 默认 5 min | — |

入口：`entry: ppt`。
图 ID：`ppt-to-html`，版本 `1.0.0`。

> 全部边都是无条件边（`isActive` 恒为 true），因此 demo 走的是"上游全 SUCCESS 才就绪"的朴素拓扑路径；
> 条件路由（`condition: {stateKey, equals}`）与剪枝（含 M3 级联）在 demo 里未使用，仅由 `RuntimeHardeningTest`、`SkippedProvenanceTest` 与 `AlternativeUpstreamTest` 自建小图覆盖。
> `delete_image / image_info / insert_image / upload_image / html` 未写 `timeout`，取 `GraphNode` 的缺省 5 min（`LongTaskProperties.defaultTimeout` 当前不参与该缺省）。
> **`timeout` 自 H3 起强制执行**（见 §4.6）：它仍被解析、校验（正整数毫秒）、放进 `NodeContext`、打进 `node.start` 日志，
> 但协调线程现在按 attempt 截止期做"先中断、后判弃"两步裁决；`longtask.scheduler.timeout-enforcement=false` 可退回声明性行为。

---

## 3. 节点状态与转移

每个节点的 `NodeStatus` 由框架在调度前后写入并随 `TaskInstance` 持久化。
FAILED 会传染：置 `failed` 标志后，就绪队列里的节点与最终未触达的节点一律落为 SKIPPED，整图 FAILED。
此外 SKIPPED 还有两个来源：**条件边未激活**（§4.3）与**取消/重启后的状态归一**（§4.4、§7.2）。
两类 SKIPPED 用 `nodeErrors` 里的 `__skipped_by_failure__` 标记区分，`resume` 只复位带标记的那一类（§4.5）。

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> RUNNING: scheduler picks
    RUNNING --> SUCCESS: no exception
    RUNNING --> FAILED: retries exhausted / non-retryable
    RUNNING --> PENDING: resume() 归一上次进程遗留
    PENDING --> SKIPPED: failed 标志已置位（写 __skipped_by_failure__ 标记）
    PENDING --> SKIPPED: 所有上游终态且边均未激活（不写标记）
    SKIPPED --> PENDING: resume() 复位带标记的未执行节点
    FAILED --> PENDING: cancel 后 resume / retry
    SUCCESS --> [*]
    FAILED --> [*]
    SKIPPED --> [*]
```

| 状态 | 下一状态 | 含义 |
| --- | --- | --- |
| `PENDING` | `RUNNING` | 初始状态；`resume()`/`retry()` 后回到该状态。 |
| `RUNNING` | `SUCCESS` / `FAILED` | `NodeExecutor.execute()` 执行中；每次尝试**开始前**先持久化。 |
| `SUCCESS` | (终态) | 完成；下游节点因此变成就绪。 |
| `FAILED` | (终态) | 非 `RetryableException` 或重试耗尽；置 `failed` 标志停止整图，未跑节点置 SKIPPED。取消场景 `resume()` 可清掉。 |
| `SKIPPED` | `PENDING`（带标记时）/ (终态) | 三种来源：兄弟/上游 FAILED 传染、条件边在当前 `State` 快照下未激活或其活跃上游全是已剪枝的死分支（M3 级联）、终态收尾时未触达。前与后写 `__skipped_by_failure__` 标记（`resume` 会重跑），剪枝（含级联）不写（`resume` 保持）。 |

> `DagScheduler.allReachedTerminal` 把 `SUCCESS` 与 `SKIPPED` 都算终态 —— 条件路由裁剪掉的分支不会让整图变成 FAILED。

---

## 4. 引擎执行循环

`DagScheduler` 使用就绪队列 + `ExecutorService` 的**流水线调度**：按空闲槽位（`parallelism - liveWorkers(handles)`）持续派发，worker 一结束就唤醒协调线程补位，不等整批；任一节点失败立即短路。在途 worker 由 `handles` 表逐个跟踪（见 §4.2 / §4.6），超时判弃的僵尸 worker 不再计入 `liveWorkers`。

### 4.1 submit / run 调用链

```text
DefaultLongTaskEngine.submit(yamlPath, instanceId, initial):
  1. YamlHash.yamlText(yamlPath) → YamlGraphParser.parse() → StateGraph
  2. YamlHash.sha256(yaml) 计算内容哈希
  3. store.load(instanceId)
       ├─ 存在 → scheduler.checkDefinition(existing, graph, hash)   // 版本 + YAML 哈希双校验
       │          更新 yamlHash / yamlPath，initial 合并进 state
       └─ 不存在 → new TaskInstance(...) + 初始状态写入 + 所有节点置 PENDING
  4. scheduler.run(instance, graph)

DagScheduler.run(instance, graph):
  CancellationRegistry.register(instanceId, 探测 store 中 "__cancel__" 标记)
  try   → runManaged(instance, graph)
  finally → CancellationRegistry.clear(instanceId)

DefaultLongTaskEngine.submitAsync(yamlPath, instanceId, initial):
  dispatchExecutor.submit(() -> submit(...))
```

> `dispatchExecutor` 是引擎自有的 cached 线程池（核心线程数 0、守护线程、`longtask-dispatch-N`），**必须**与注入给 `DagScheduler` 的节点 worker 池分开：
> 外层包装任务会阻塞到整图结束，若与节点任务共用固定线程池，并发 `submitAsync` 达到池大小时全部包装线程都在等排在身后的节点任务，直接自死锁。
> 因此业务侧只需按节点吞吐规划 `longtask.executor.max-pool-size`，不必为异步提交预留槽位。`AsyncSubmitIsolationTest` 钉住这一点。

### 4.2 runManaged 主循环

```text
runManaged():
  1. claimOwner(): instance.ownerToken = per-run 随机 UUID, overall = RUNNING, 带版本落一笔
     "认领写"; 撞 OptimisticLockException → 先查 __cancel__ 标记(有则抛 TaskCancelledException),
     否则 WARN graph.claimConflict 后原样上抛 —— 零节点派发、零状态覆写 (见 §4.4)
  2. pushReady() 把所有"上游全 SUCCESS（或无上游/上游边均未激活）"的节点入队
     ready = ConcurrentLinkedQueue<GraphNode>，scheduled = 去重集合
     handles = ConcurrentHashMap<nodeId, NodeHandle(future/deadline/abandoned/finished)>（H3 起取代裸计数）
     workerDone = LinkedBlockingQueue<Object>（唤醒信号）
  3. LOOP:
       if failed → 等 liveWorkers(handles) 归零（每个 worker 的 finally 必投一个 DONE_SIGNAL；
                    被放弃的僵尸不算在途、不与其信号）后 break
       slots = parallelism - liveWorkers(handles)；从 ready 至多取 slots 个组成 batch
       batch 为空：
           liveWorkers == 0 → break
           否则 awaitWorkerSignal()   // 等待窗口 = min(60s, 最近节点超时截止期)；每轮返回前做超时裁决 (见 §4.6)
       逐个派发（一旦 failed 置位即停止派发，未派发的留在 ready 由收尾统一置 SKIPPED）：
           登记 NodeHandle → executor.submit(worker)（先 Thread.interrupted() 清残留中断标记）
             RejectedExecutionException（池已 shutdown）→ 撤句柄、failed=true、
                 ERROR graph.submitRejected、停止派发
           worker：retryExecutor.runNode(..., checkpoint = (snapshot) -> persistGuarded(handle, snapshot))
             （persistGuarded：已放弃 → 抛 NodeAbandonedException 拒写；否则刷新本 attempt
               截止期(心跳) 再 persistCheckpoint(instance, snapshot) —— 落盘写的是快照副本 (M1, §4.8)）
             成功 → markInactiveBranches()   // 条件边剪枝(含 M3 级联, 迭代到不动点)
                    pushReady()              // 下游入队（failed 或本句柄已放弃则跳过）
             任何 Throwable（含 Error）→ failed.set(true)；ERROR graph.nodeFailure
             finally → handle.finished=true ；workerDone.offer(DONE_SIGNAL)
  4. failed        → markUnreachedAsSkipped（给未到达节点写 __skipped_by_failure__ 标记后置 SKIPPED）
                     + overall = FAILED
     allReachedTerminal → overall = SUCCESS       // SUCCESS / SKIPPED 均视为终态
     否则             → overall = FAILED
     （收尾前 reassertAbandoned：僵尸可能已在内存把放弃节点翻回 SUCCESS，按放弃名单强制改回）
  5. persistFinal(instance, claimToken)；输出 graph.runComplete + graph.success / graph.failed
     // 撞锁时回查最新快照: holder 是他人 token → WARN graph.finalClaimLost, 放弃终态写上抛 (见 §4.4)
```

无丢唤醒的关键约定：worker 在 `finally` 里**先**置 `handle.finished` **再**投信号，而下游入队（`pushReady`）发生在置位之前 —— 因此协调线程观察到 `liveWorkers == 0` 时，所有已完成节点的下游必然已进 `ready`，可以直接收敛退出，不需要额外轮询。被超时放弃（`handle.abandoned`）的节点从 `liveWorkers` 中即时剔除：僵尸交不交信号都不再影响收敛。

worker 捕获的是 `Throwable` 而不是 `Exception`：节点抛 `Error`（`NoClassDefFoundError`、`StackOverflowError` 等）时，若只接 `Exception`，它会跑进 `executor.submit` 丢弃的 `Future` 里消失 —— 节点永远停在 RUNNING，`failed` 也不置位。现在 `RetryExecutor` 先把节点落成 `FAILED` 并写入 `nodeErrors`，再由 worker 置 `failed`，整图收敛为 `FAILED`。`RuntimeHardeningTest.node_throwing_error_is_recorded_and_stops_the_graph` 钉住这条。

> 旧实现是「drain 整批 → `latch.await()` 等整批」的波次屏障：一个慢节点会把同批快节点的下游整体推迟。`PipelineSchedulingTest` 用「慢根节点 ‖ 快根节点→快下游」的时间戳先后关系把这条行为钉住。

### 4.3 条件路由（`GraphEdge.isActive`）

`GraphEdge` 携带可选条件 `(whenStateKey, whenStateEquals)`。**解析器当前只支持 `condition: { stateKey, equals }` 对象形式**；`when: <key>` 简写虽在文档口径里，但解析器不读顶层 `equals`，写了必然抛 `edge.when requires equals`（登记为 L6 待办）。
`isActive(snapshot)` 在无条件时恒为 true，有条件时要求 `String.valueOf(state.get(key))` 等于 `whenStateEquals`。

调度器两处在用（M3 起为"死分支精确传播"，不再有"替代上游"结构可达启发式）：

- `pushReady`：只看**活跃**上游边。每条活跃边的上游必须"落定且不欠执行"——`SUCCESS`，或已被剪枝的 `SKIPPED`（无 `__skipped_by_failure__` 标记，语义是"该分支无人再走"）；带标记的 SKIPPED 与 PENDING/RUNNING/FAILED 一样阻塞。此外必须**至少一个活跃上游已 SUCCESS**（水流到达过）才点火：活跃边全是被剪上游的节点不空转，交给剪枝。有入边但无活跃边的节点不入队，等上游落定后由 `markInactiveBranches` 处理。
- `markInactiveBranches`：每个节点执行完调用，迭代到不动点。两类判据（均要求全部上游已落定且无活跃 SUCCESS 上游）：① **至少一条边未激活**（既有语义）——分支未被选中，WARN `graph.branchPruned` 逐条列出 `GraphEdge.unsatisfiedReason`；② **级联（M3）**——至少一条活跃边来自已剪枝上游：死分支的纯下游同样置 SKIPPED（无标记），WARN 带 `upstreamPruned=true`。缺了 ②，被剪上游的无条件下游会永远 PENDING，`allReachedTerminal=false` 让零节点 FAILED 的整图被判 FAILED。剪枝刻意保守（等全部上游落定），避免分流节点还没把决策键写进 State 时过早剪枝。

历史注记（M3）：旧版用 `isAlternativeUpstream`+`StateGraph.isReachable`（全图结构 DFS、无视条件边）猜测"替代路径"——把"存在另一活跃上游 V 且 V 结构可达 U"的 U 直接豁免。两个方向都出错：条件不成立的伪替代路径会**误放行**（N 抢在真依赖 U 之前派发，违反拓扑序）；判定不成立的死分支单链则**漏救**（永久 PENDING → 整图误判 FAILED）。菱形汇聚的正常形态改由"已剪枝上游不阻塞 + 级联剪枝"精确覆盖，时序从"替代上游还是 PENDING 即放行"收紧为"剪枝落定后放行"。两方法已删除；行为由 `AlternativeUpstreamTest` 四例钉住。

`GraphEdge.unsatisfiedReason(snapshot)` 是 `isActive` 的诊断版：条件已满足返回 null，否则返回人类可读原因，并区分两种情况 ——
`state[key]` **键从未被写入**（上游节点漏产出决策键，最容易整支分支静默全灭）与**值不匹配**（附上实际值）。`GraphEdgeConditionTest` 覆盖三分支。

### 4.4 检查点、乐观锁与取消

```text
claimOwner(instance, claimToken)   // runManaged 派发任何节点之前的"认领写" (H2)
  instance.setOwnerToken(claimToken); overall = RUNNING
  （ioMutex 下）store.save(instance, loadedVersion) 成功 → 推进基线
  OptimisticLockException →
      store 最新快照带 __cancel__ → throw TaskCancelledException（被取消的实例不该以 OLE 面目出现）
      否则 WARN graph.claimConflict + 原样上抛（后到的调度器一个节点都不派发）
  store.supportsVersionedSave() == false → 一次性 WARN graph.versionlessStore（认领防御整体失效）

persist(instance) → TaskInstance.mutateAndCheckpoint(noop, snapshot -> persistCheckpoint(instance, snapshot))
persistCheckpoint(instance, snapshot):                     // 在实例 ioMutex 下执行 (M1, §4.8)
  store.save(snapshot, instance.loadedVersion())           // 写快照副本; 期望版本 = 上次成功落盘的版本
  成功 → instance.setLoadedVersion(snapshot.version())     // 基线只推进到"真正落盘的内容"版本
  OptimisticLockException →
      isCancelMarker(instanceId)?  → throw TaskCancelledException
      否                            → 原样上抛（不吞掉并发冲突）

persistFinal(instance, claimToken)   // runManaged 的收尾检查点, 预算 5 次; 整体在 ioMutex 下
  store.save(instance, loadedVersion) 成功 → 推进基线并返回
  OptimisticLockException → 读 store 最新快照;
      holder (= latest.ownerToken()) 非空且 ≠ claimToken
          → WARN graph.finalClaimLost, 放弃终态写, 原样上抛   // 所有权已被 takeover, 不许覆盖接管者进度
      否则: 整图非 SUCCESS 且带 __cancel__ 时把标记并回本地,
            把 loadedVersion 重放到最新落盘版本后重试
  5 次用尽 → 上抛最后一次 OptimisticLockException（有界, 不会无限挂住调用线程）
```

- **owner 认领与落盘权 (H2)**："per-JVM 独占调度"此前只是文档假设，双调度器抢同一实例时靠检查点撞锁碰运气，且 `persistFinal` 无条件重放基线 —— 被 takeover 的旧 owner 收尾时会把接管者正在跑的进度覆盖成自己的过期终态。现在每次 `run` 派发前以 per-run 随机 `ownerToken` 做认领写（撞锁即拒绝派发任何节点），终态落盘撞锁时回查最新快照的 holder：是外人就放弃终态写并上抛（`graph.finalClaimLost`）。崩溃接管天然通过：无人推进版本，新 owner 认领成功并把死 token 换掉。取消重放路径不受影响：`cancel()` 是 load→mutate→save，快照里携带的仍是运行中 owner 的 token，holder==self，重放照旧。注意防御成立的前提是 store 做真实版本校验并**回传 ownerToken 字段**；`supportsVersionedSave()` 默认 `false` 的 store 只能享受单 JVM 保护，框架打一次性 `graph.versionlessStore` WARN。`OwnerClaimTest` 四条钉住认领拒绝、takeover 后放弃终态写、死 token 接管、串行重入。
- **收尾为什么单独走一条路径**：`runManaged` 最后一次落盘已经"没有后续动作需要被取消拦住"。此前它复用 `persistCheckpoint`，于是 `cancel()` 的版本写抢占终态检查点后，框架抛出 `TaskCancelledException`，终态一个字节都没落盘 —— 取消过的实例在 store 里永远停在 `a=RUNNING`，而 `submit` 以裸异常收尾（与 `TaskInstance submit(...)` 的契约和"软取消"文档都不符）。现在终态检查点冲突时重放基线并落盘，`submit`/`resume` 返回 `overall=FAILED` 的实例。
- `TaskInstance.mutateAndCheckpoint(Runnable mutation, Consumer<TaskInstance> checkpoint)` 是三段式的（M1，§4.8）：实例 monitor 内做 `mutation` 并拷贝出不可变快照 → **释放 monitor** → 在实例 `ioMutex` 内把快照交给 `checkpoint` 落盘。并行节点不会交错写脏快照的性质保留（快照本身就是不可变全量副本），但慢盘 IO 不再卡住其他节点的状态跃迁。
- 版本基线只跟随**落盘成功**：`mutation` 的 `touch()` 一定发生在快照拷贝之前，落盘成功后立刻 `setLoadedVersion(snapshot.version())` —— 基线推进用的是**快照自身的版本**而非活实例版本（IO 期间可能有并发 `touch()`，读活版本会把基线推过头，下一次带版本写自撞乐观锁）。一旦某次写盘之后版本又自增却不重放基线，下次写必自撞（`persistFinal` 每次重试前把基线重放到 store 最新落盘版本，就是为了守住这条）。纯内存的批量改写（如 `markUnreachedAsSkipped` 循环）不在循环内落盘，统一由收尾 `persistFinal()` 写一次。
- `RetryExecutor` 的每次状态跃迁（RUNNING / SUCCESS / FAILED）都通过它并携带 `snapshot -> persistGuarded(handle, snapshot)` 回调，因此检查点总是紧跟状态变更。
- 取消是**协作式**的：`cancel()` 往共享 store 写 `overall=FAILED` + `errorOf("__cancel__")="cancelled by user"`，运行中的 JVM 在三个点感知 —— `RetryExecutor.runNode` 每次尝试开始前查 `CancellationRegistry.isCancelled`，`persistCheckpoint` 冲突时回查 store，`NodeContext.cancellationRequested()` 暴露给业务节点自查。重试次数、跨 JVM 生效方式与 owner-only 约束见 §11。
- `CancellationRegistry` 是单 JVM 的 `instanceId → BooleanSupplier` 表，**只由 `DagScheduler.run` 在入口注册探测、`finally` 清理**；`cancel()` 不再往表里注册。静态表按 instanceId 累积且没有 TTL，取消一个本 JVM 并未在跑的实例若也注册探测，条目就永远无人清理（表随取消次数无界增长），而这份探测与调度器入口的完全等价，删掉不改变任何行为。`RuntimeHardeningTest.cancel_on_idle_instance_leaves_no_cancellation_registry_entry` 钉住取消后 `isCancelled` 仍为 `false`。

关键不变量：

- 每个节点的 `statusOf` 变化都伴随一次检查点落盘（mutation 与快照拷贝在 monitor 内原子完成，落盘在实例 `ioMutex` 内串行，§4.8），崩溃后可从任意中间状态恢复；整图终态由 `persistFinal()` 落盘。
- 节点从 RUNNING → SUCCESS 后才把下游推入 ready；RUNNING → FAILED 后只置 `failed` 标志，由主循环把后续节点标 SKIPPED。
- `pushReady()` 跳过已是 `SUCCESS / RUNNING / SKIPPED / FAILED` 的节点，且用 `scheduled` 集合去重，因此 `resume()` 只会跑 `PENDING` 节点，同一节点不会被重复入队。
- 终态判定只看 `allReachedTerminal`（SUCCESS/SKIPPED），因此条件路由裁剪掉的分支不影响整图成功。
- `OptimisticLockException` 在调度器内**不吞掉**：节点边界只有确认到 `__cancel__` 标记才转成 `TaskCancelledException`，其余并发冲突一律上抛由调用方决策；终态检查点把它当作"重放基线再试"的信号，预算用尽后仍原样上抛。

### 4.5 SKIPPED 的两种来源

同为 `SKIPPED`，语义完全不同，框架用 `nodeErrors` 保留键区分（常量见 `ReservedKeys`）：

| 来源 | 产生点 | `nodeErrors[nodeId]` | `resume` 行为 |
| --- | --- | --- | --- |
| 条件边剪枝（分支不该跑） | `markInactiveBranches` | `null` | **保持 SKIPPED**，不重跑 |
| 上游失败/整图中止（压根没轮到） | `markUnreachedAsSkipped` | `__skipped_by_failure__:<触发失败的节点 id>` | 复位为 `PENDING`、清 error、`attempts=0`，重跑 |

没有标记时二者不可区分，于是"重试失败节点 A"永远救不回与 A 无上下游关系的兄弟分支：`resetForRetry` 只复位 A 及其传递下游，未落在该闭包里的 SKIPPED 会永久卡住实例（整图再也回不到 SUCCESS）。标记随快照落盘，换 JVM 接管同样可辨。`SkippedProvenanceTest` 四例分别钉住：兄弟分支被救回、剪枝保持、取消后 resume 重跑未执行节点、只重试下游时不留下过期声明。

### 4.6 超时强制执行（H3）

节点的 `timeout`（每 attempt、毫秒；未声明取 `longtask.default-timeout`）由协调线程强制执行，
`awaitWorkerSignal` 的等待窗口收缩到最近截止期，每轮做两步裁决：

```text
enforceTimeouts():                                // 每轮 awaitWorkerSignal 顶部
  对每个未落定句柄 h（finished=false 且未 abandoned）:
    due = h.interruptedAt<0 ? h.deadline : h.interruptedAt + 2000ms(宽限期)
    now >= due → fireNodeTimeout():
      第一拍: WARN node.timeout.interrupt; future.cancel(true)  // 给可中断节点体面失败的机会
      第二拍(宽限期内仍未交信号):
        h.abandoned=true; failed=true
        WARN node.timeout.abandoned
        调度器替节点落终态: nodeErrors[nodeId]="TimeoutException: node exceeded Nms; interrupted
            and abandoned (side effects may still be running)"; status=FAILED（带版本 persistCheckpoint）
    否则 waitMs = min(waitMs, due-now)             // 判弃后无人在途时窗口归零, 立刻收敛
```

三条配套机制：

- **心跳按 attempt 刷新**：worker 的检查点回调换成 `persistGuarded(handle)` —— 每次通过检查的跃迁（每 attempt 的 RUNNING / SUCCESS / FAILED）都把 `deadline` 重置为 `now + timeout`。三次 400ms 的重试在 `timeout: 700` 下不会因"总时长超一个 timeout"被误杀（`TimeoutEnforcementTest.per_attempt_heartbeat_...` 钉住）。
- **僵尸拒写**：放弃后 `persistGuarded` 对该节点的一切后续落盘抛包内的 `NodeAbandonedException`（worker 的 `catch(Throwable)` 与 `markFailed` 的 persistError 兜底就是终点），"超时后才跑完"的 SUCCESS 回写永远进不了 store；收尾前 `reassertAbandoned` 再把内存里可能被僵尸翻掉的终态强制改回，守住 `submit` 返回对象与 `persistFinal`。残余风险只剩微秒级窗口与**节点副作用**——被放弃的线程可能还在写业务外部状态，这是"判弃"哲学下唯一诚实的口径（见 INTEGRATION 节点契约）。
- **池线程中断残留清理**：worker lambda 开头 `Thread.interrupted()`——上一个被 `cancel(true)` 的僵尸吞掉中断后，标记可能留在池线程上，不能砍到复用同线程的下一次任务。

与既有语义的接缝：超时终态是节点 FAILED（走 H1 的路——`resume` 硬拒绝、`retry(nodeId)` 复位重跑）；判弃写与运行中检查点一样可被跨进程取消转成 `TaskCancelledException`；`timeoutEnforcement=false`（`longtask.scheduler.timeout-enforcement`）整体退回声明性行为，包括 60s 满窗等待。

### 4.7 检查点失败语义（M2）

`TaskInstance.mutateAndCheckpoint` 是"**先改内存、后落盘**"：checkpoint 一抛，内存已是新终态、盘上还停在旧态。框架对此的统一口径——**落盘失败绝不静默、绝不伪装成业务失败，终态收敛依赖 `persistFinal` 兜底**：

```text
worker 侧 (RetryExecutor):
  markFailed 的 FAILED 检查点写不进 → ERROR node.failed.persist_error(带全上下文)
      内存 FAILED 保留 → persistFinal 收尾统一落盘
  节点成功但 SUCCESS 检查点写不进   → ERROR node.success.persist_error
      fail-fast 判 FAILED, error 文案 = "CheckpointPersistException: node succeeded but
      checkpoint persist failed: <cause>" —— persist 失败与业务失败在数据上可区分
协调线程侧 (DagScheduler):
  判弃终态写 / 剪枝 SKIPPED 写不进  → ERROR scheduler.persistDegraded 后继续调度
      协调线程是全图唯一收敛路径, 单次落盘失败只能降级、不能把它炸掉
兜底也失败时 (persistFinal 抛):
  submit/resume 原样上抛异常, 磁盘滞留 RUNNING（节点可能已带 FAILED+error, overall 停在 RUNNING）
  → resume 时 recoverInterrupted 复位重跑
```

**节点必须幂等——这是硬要求，不是建议**。两个已被测试钉住的形态（`CheckpointFailureTest`）：

- 业务 FAILED 检查点写不进：返回对象与磁盘终态仍齐全（persistFinal 兜底），但中间存在"内存 FAILED / 磁盘 RUNNING"的分歧窗口，进程若在窗口内崩溃即按 RUNNING 复位重跑；
- 成功路径检查点写不进：`stateUpdates` 的 `putAll` 在落盘前**已经进了共享 State**（mutation 先于 checkpoint 执行），判 FAILED 后 resume 重跑该节点会把 `putAll` 再执行一遍——外部副作用与状态键都可能被写两次。

取消语义不受影响：检查点检出取消标记照旧转 `TaskCancelledException`，不做 persist 归因。
`CheckpointPersistFailure` 是 `RetryExecutor` 的包内私有包装，只用于把成功路径从外层"业务失败"归因链里摘出来，不对业务代码暴露。

### 4.8 临界区与写序（M1）

旧实现把"改状态 + 落盘"整段锁在实例 monitor 里（`mutateAndCheckpoint` 是 `synchronized`）：`JsonFileStateStore.save` 内部还有 store 类锁 + sidecar FileLock（最长等 2s）+ 可选 fsync，慢盘时**所有并发 worker 的每一次状态跃迁**（哪怕只是自己节点的 `setAttempts`）都被最慢一次落盘卡住；且"实例 monitor → store 锁"的嵌套意味着任何新代码让 store 回调实例同步方法（如 `Snapshot.of` 改调同步 getter）就会引入死锁面。

现在临界区分三段，锁序恒定 `monitor →（释放）→ ioMutex → store 内部锁`，任何路径不得反向：

```text
mutateAndCheckpoint(mutation, checkpoint):
  synchronized (monitor):            // 短临界区
    mutation.run()                   //   跃迁（touch 自增）
    snapshot = copyLocked()          //   全量深拷贝（含 State/ownerToken/版本），不可变
  ioMutex.lock():                    // 公平 ReentrantLock，实例级 IO 串行
    if snapshot.version() <= loadedVersion(): return   // 乱序守卫（下述）
    checkpoint.accept(snapshot)      //   落盘在 monitor 外：store 只见副本，死锁面消除
  finally ioMutex.unlock()
```

三个设计要点：

- **为什么必须串行而不是并发写**：快照在 monitor 内拷贝，落盘排队时线程可能在"拷贝后、抢锁前"被调度推迟，导致**旧快照后到**。所有 mutation 经 monitor 串行、快照为全量嵌套超集（后拷贝必含前拷贝的全部跃迁），所以"版本 ≤ 已落基线"的旧快照内容必已被盘上新版本包含——直接跳过即可；跳过同时杜绝最危险形态：旧版本写回造成**版本倒退覆盖**。`M1IoDecouplingTest.stale_snapshot_is_skipped_without_writing` 钉住。
- **基线推进用 `snapshot.version()`，不得读活实例**：monitor 释放后 IO 期间其他节点还在 `touch()`，`setLoadedVersion(instance.version())` 会把基线推过头（超过盘上实际内容），下一次带版本写必自撞乐观锁。这是三段式改造中最容易埋下的新 bug。
- **收尾写同锁互斥**：`claimOwner` 与 `persistFinal` 整体经 `runExclusiveIo` 在同一 `ioMutex` 下执行——认领写、终态写与任何检查点落盘严格串行，顺带收掉了 H3 记录过的"persistFinal 与在途检查点写盘交错"的窗口（僵尸 mutation 翻内存态的窗口仍如 §4.6 所述，由 `reassertAbandoned` 守）。

收益边界（如实）：store 内部本就串行，本次只解除实例 monitor 被 IO 占住——慢盘/FileLock 争用下节点跃迁与业务执行不再互卡，死锁面消除；`fsync` 与文件锁的**吞吐上限不变**。行为差异证据：`M1IoDecouplingTest.mutations_proceed_while_checkpoint_io_blocks`（检查点卡在 IO 时另一跃迁毫秒级返回；旧实现会卡到 IO 结束）。SPI 口径变化：检查点路径 store 收到的是**快照副本**而非活实例，自定义 `StateStore` 不得对入参做持有/回写（见 §5 与 INTEGRATION §8.1）。

---

## 5. SPI 契约

三处可替换点，全部通过 `@ConditionalOnMissingBean` 默认装配；测试模块提供不依赖 Spring 的纯内存实现。

| SPI | 方法 | 默认实现 | 替换为 |
| --- | --- | --- | --- |
| `StateStore` | `save(instance, expectedVersion)`（**抽象方法**，框架唯一写路径，M4 起无默认转发）/ `save(instance)`（无条件 upsert 原语，框架不调用）/ `load` / `delete` / `listByStatus` | `JsonFileStateStore`（每实例一文件，条件写 + 真实版本校验） | 任意 KV / DB 后端（Redis、JDBC…） |
| `NodeRegistry` | `get(type) / contains(type)` | `SpringNodeRegistry`（`getBeansOfType` 建表，bean name 即 `type`，缺失抛 `NodeNotFoundException`） | 测试用纯手工 Map 注册表 |
| `VersionResolver` | `decide(stored, current) → ACCEPT \| WARN \| REJECT` | `DefaultVersionResolver`（跨 MAJOR 拒绝） | 项目特定的兼容规则 |

集群契约（`StateStore` 的 javadoc 已固化）：一个 `TaskInstance` 在任一时刻由单个 JVM 全权执行，跨 JVM 只通过共享 store 协调。
`save(instance, expectedVersion)` 是**抽象方法**（M4）：认领、每个检查点、终态收尾全部经它落盘，实现必须使用 `UPDATE ... WHERE instance_id = ? AND version = ?` 形式的条件更新，
影响行数为 0 时抛 `OptimisticLockException` —— 旧契约里"带版本方法默认转发到无条件写"的静默退化选项已删除，只实现无条件写的 store 在编译期即被拦下（框架未发布，不留兼容）。
无条件 `save(instance)` 保留为 setup/迁移/工具的 upsert 原语，框架自身零依赖；"覆盖了带版本方法但忽略 `expectedVersion`"的谎报实现必须如实 `supportsVersionedSave()=false`，框架据此打一次性 `graph.versionlessStore` WARN（认领防御在该 store 上不成立）。
M1 起检查点路径传入的是**不可变快照副本**（`TaskInstance.copy()` 产物，落盘在实例 monitor 外进行，§4.8）：实现不得持有入参引用、不得回调活实例或向入参写回数据；`claimOwner`/`persistFinal` 仍传运行中的实例对象，两种形态的字段内容规则一致。

---

## 6. 重试与退避

仅 `RetryableException`（或其子类）触发按 `RetryPolicy` 退避重试；其它异常与 `Error` 直接 FAILED，不重试（`runNode` 的终态分支接的是 `Throwable`）。指数退避封顶 `MAX_BACKOFF_MS = 5min`，避免无限翻倍。

节点未声明 `retry:` 时，取 `YamlGraphParser` 构造期注入的 `defaultRetry`（Spring 下由 `longtask.default-retry.*` 装配，裸 `new YamlGraphParser()` 时为 `RetryPolicy.NONE`）；
`timeout:` 同理取 `defaultTimeout`（Spring 下为 `longtask.default-timeout`，缺省 `5min`）。
`retry.backoff` 必须是 `FIXED` / `EXPONENTIAL`（大小写不敏感），否则解析期抛 `GraphValidationException`。

### 6.1 策略表

| RetryPolicy | 类型 | 退避序列（attempt 间间隔） |
| --- | --- | --- |
| `maxAttempts=1` | 无重试 | — |
| `maxAttempts=3, intervalMs=1000, FIXED` | 固定 | 1000, 1000 |
| `maxAttempts=3, intervalMs=1000, EXPONENTIAL` | 指数 | 1000, 2000 |
| `maxAttempts=5, intervalMs=2000, EXPONENTIAL` | 激进指数 | 2000, 4000, 8000, 16000 |

指数退避公式：`backoff = min(intervalMs × 2^(attempt-1), MAX_BACKOFF_MS)`，单次封顶 `Long.MAX_VALUE / 2` 防 `long` 溢出。

> demo 的 `upload_image` 为 `maxAttempts=5, intervalMs=2000, EXPONENTIAL`，失败耗尽实际要睡 `2+4+8+16 = 30s`。
> 早先解析器把 `retry.backoff` 读丢了（`textOrNull(r.path("backoff"), null)` 永远返回 null），所有节点都退化成 `FIXED`，同样场景只睡 8s；该 bug 修复后 `RetryTest` / `BadCaseLogTest` / `LoggingTest` 的耗时相应增加。
> 该字段的正反两侧由 `GraphDefaultsTest`（`EXPONENTIAL` 正确解析）与 `YamlValidationTest#illegal_retry_backoff`（非法值抛 `GraphValidationException`）守住。


### 6.2 定义一致性校验（`checkDefinition`）

`submit`（已存在实例）/`resume`/`retry` 入口都会走 `DagScheduler.checkDefinition(instance, graph, hash)`，它做两层检查：

| 检查 | 失败异常 | 语义 |
| --- | --- | --- |
| `VersionResolver.decide(storedVersion, currentVersion)` | `IncompatibleGraphVersionException` | MAJOR 不同 → REJECT；下表 |
| `stored.yamlHash() != currentYamlHash` | `IllegalStateException` | 版本没变但 YAML 内容变了 → 拒绝续跑，防止"同版本号不同拓扑" |

`DefaultVersionResolver` 的取值：

| stored vs current | 决策 | 行为 |
| --- | --- | --- |
| 同 MAJOR + 同 MINOR + 同 PATCH | `ACCEPT` | 直接执行 |
| 同 MAJOR + MINOR/PATCH 不同 | `WARN` | 允许执行，日志 `graph.version_drift` |
| MAJOR 不同 | `REJECT` | 抛 `IncompatibleGraphVersionException` |

---

## 7. 持久化与恢复

`JsonFileStateStore` 每个 `TaskInstance` 一个 `{safeName(instanceId)}.json`，`save`/`delete` 为 `synchronized`；
写盘走临时文件 + 原子 rename + rename 前 fsync，避免半写状态。`load` 遇到损坏 JSON 抛 `CorruptedStateStoreException`。
带版本写额外用 sidecar `{safeName(instanceId)}.lock` 上的 `FileLock` 把"读-校验-写"临界区跨进程串行化。

版本号语义：`TaskInstance.version` 由每个 setter 触发的 `touch()` 自增（同时刷新 `updatedAt`）；
`loadedVersion` 记录"最近一次成功落盘的版本"，作为下次 `save(instance, expectedVersion)` 的期望值，落盘成功后由框架写回 `version()`。
`ownerToken` 是 per-run 认领令牌（H2，§4.4）：由 `claimOwner` 写入并随快照往返，回查落盘权时以它区分"谁还拥有这个实例"。
反序列化时两者对齐到文件里的 `version`；旧文件缺 `version` 字段按 `0L` 处理，与新建实例一致；旧文件缺 `ownerToken` 为 `null`，收尾检查按"无法判定"降级为既有重放路径。

### 7.1 Snapshot JSON 形状（与代码 verbatim 对齐）

```json
{
  "instanceId": "demo-1730872800000",
  "graphId": "ppt-to-html",
  "graphVersion": "1.0.0",
  "yamlHash": "a1b2c3…",
  "yamlPath": "/abs/path/flow.yaml",
  "nodeStatusMap": { "ppt": "SUCCESS", "html": "PENDING" },
  "state": { "inputPath": "…", "uploadedUrls": ["…"] },
  "nodeAttempts": { "upload_image": 3 },
  "nodeErrors":  { "upload_image": "RetryableException: …" },
  "overall": "RUNNING",
  "createdAt": "2026-10-06T01:23:45Z",
  "updatedAt": "2026-10-06T01:24:01Z",
  "version": 37,
  "ownerToken": "9f3c1a7e-…（per-run 认领令牌, H2；旧文件缺此字段=null）"
}
```

`nodeErrors` 里以 `__` 开头的键是框架保留键（常量在 `ReservedKeys`，业务侧不得写入），取值语义见 §4.5：

| 键 | 作用域 | 值 |
| --- | --- | --- |
| `__cancel__` | 图级 | `cancelled by user` |
| 被跳过的节点 id（值带 `__skipped_by_failure__` 前缀） | 节点级 | `__skipped_by_failure__:<触发失败的节点 id，逗号分隔>` |

- 文件名清洗：`safeName(id)`，把非 `[a-zA-Z0-9._-]` 字符替换为 `_`，空/空白 ID 视为 `_blank_`。
  折名会碰撞（`order/1` 与 `order_1` 落到同一个文件），因此读写都会校验快照里的 `instanceId` 与请求一致，
  不一致抛 `IllegalArgumentException("Instance id collision …")` 而不是静默互相覆盖。
- 写入流程：`Files.createTempFile(rootDir, "{name}.", ".json.tmp")` → `mapper.writeValueAsBytes` →
  `FileOutputStream.write` + `getFD().sync()`（只 fsync 文件，不 fsync 目录；`new JsonFileStateStore(dir, false)` 可关）→
  `Files.move(tmp, target, ATOMIC_MOVE, REPLACE_EXISTING)`；不支持原子 rename 时**一次性** `store.atomicMoveUnsupported` WARN
  后降级为 `REPLACE_EXISTING`；`finally` 清理残留 tmp。
- 带版本写入：先取 sidecar 咨询锁（`tryLock` 轮询，上限 2000ms）→ 目标文件存在则读其 `version` 与 `expectedVersion` 比对，
  不符抛 `OptimisticLockException(id, expected, current)`；目标文件不存在 → 仅 `expectedVersion == 0`（新建实例）合法，
  否则视为冲突（current 记为 `-1`）→ 落盘。等锁超时抛 `IllegalStateException("Timed out …")`；
  文件系统不支持咨询锁（`FileChannel.open`/`tryLock` 抛 `IOException`/`UnsupportedOperationException`）时一次性
  `store.fileLockUnsupported` WARN，之后退化为仅进程内 `synchronized`。同 JVM 别处持锁（`OverlappingFileLockException`）
  按争抢等待，**不**退化成无锁写。本实现做真实版本校验，故 `supportsVersionedSave()` 覆盖为 `true`（框架的 owner 认领
  与终态落盘权防御依赖它，见 §4.4）。
- 加载：JSON → `Snapshot.toInstance()` → `TaskInstance`（同时回填 `version` 与 `loadedVersion`）。
  `ownerToken` 一并回传（认领令牌必须跨落盘往返）；`toInstance()` 里 `setOwnerToken` 会 `touch()` 自增版本，
  因此必须排在 `setVersion/setLoadedVersion` 之前 —— 与其余 setter 同一条顺序规则。
  未知字段被忽略（`@JsonIgnoreProperties` + `FAIL_ON_UNKNOWN_PROPERTIES` 关闭，便于读写方版本错位），
  但状态枚举名 / `graphVersion` 字符串无法解析属于快照损坏，包成 `CorruptedStateStoreException("Invalid checkpoint snapshot …")`。
- `delete`：`Files.deleteIfExists` 依次删快照与 sidecar 锁文件，失败仅 WARN（锁文件删不掉不影响正确性，下次写会重建）。
- `listByStatus`：扫描 rootDir 下所有 `.json`，坏文件跳过但打 `store.unreadableSnapshot` WARN（扫不到等于丢任务，不能静默），按 `updatedAt` 排序。

### 7.2 恢复路径

`resume(id)`：

```text
store.load(id)
   └─ if absent → IllegalArgumentException
yamlPath = instance.yamlPath()
   └─ if null   → IllegalStateException("yamlPath not recorded")
graph = parser.parse(YamlHash.yamlText(yamlPath))
scheduler.checkDefinition(instance, graph, sha256(yaml))   // 版本 + YAML 哈希
if instance.errorOf("__cancel__") != null:                 // 被取消过的实例要先解取消
    清 __cancel__ 标记；overall = PENDING
    所有 RUNNING / FAILED 节点 → PENDING 且清空 error
    store.save(instance, loadedVersion) → setLoadedVersion(version)
if 存在残余 FAILED 节点:                                    // H1: 入口硬拒绝, 零副作用
    throw IllegalStateException("has FAILED terminal nodes [...] use retry(...)")
    // pushReady 跳过 FAILED, 放行的"续跑"= 空转一圈原样落回 FAILED 的假续跑, 与静默失败
    // 不可区分。检查放在取消清理之后: cancel→resume 的 RUNNING/FAILED 已被复位, 不算残余;
    // retry 走 rejectFailed=false 的内部路径, 闭包外 FAILED 保持终态 (定向重试语义)。
    // 救兄弟 SKIPPED: 对兄弟节点 id 调 retry, recoverInterrupted 会连带复位所有带标记节点。
scheduler.recoverInterrupted(instance)   // 遗留 RUNNING → PENDING；带 __skipped_by_failure__ 标记的 SKIPPED → PENDING
scheduler.run(instance, graph)           // 先 claimOwner 换新 token (H2, 见 §4.4)，
                                         // pushReady 跳过 SUCCESS/RUNNING/SKIPPED/FAILED
```

`retry(id, nodeIdOrType)`：

```text
store.load(id) → loadGraph(instance)（parse + checkDefinition）
resetForRetry: graph.resolveNode(idOrType)      // 先按 id 找，再按 type 找
               BFS 目标节点及其**传递下游**，逐个：
                   status = PENDING, error = null, attempts = 0
overall = PENDING
store.save(instance, loadedVersion) → setLoadedVersion(version)
resumeInternal(id, rejectFailed=false)   // 复用恢复 + 调度循环，绕过"残余 FAILED 硬拒绝"检查；
                                         // 闭包外的 FAILED 节点保持终态（定向重试不被"全局重跑"污染）
```

`cancel(id)`：最多 5 次尝试
`load → 校验非终态（SUCCESS/SKIPPED 直接 IllegalStateException）→ overall=FAILED + error("__cancel__","cancelled by user") → save(expectedVersion)`；
遇 `OptimisticLockException` 时按 `50ms × attempt` 退避后重载最新快照再写。运行中的 worker 在下一个安全检查点感知并抛 `TaskCancelledException`；整图收尾不抛 —— `persistFinal` 重放基线后把终态落盘，`submit`/`resume` 返回 `overall=FAILED` 且带 `__cancel__` 的实例（§4.4）。收尾重放的前提是 holder 校验通过（§4.4 H2）：`cancel()` 走 load→mutate→save，`ownerToken` 原样携带，快照 holder 仍是运行中的 owner，因此软取消路径不受认领防御影响。本 JVM 没在跑的实例，`cancel` 只留下 store 里的标记（不触碰 `CancellationRegistry`，见 §4.4）。

---

## 8. 集成测试矩阵

`BaseEngineTest` 装配一个 `Executors.newFixedThreadPool(8)` + `InMemoryStateStore` + `SimpleNodeRegistry` 的轻量引擎，覆盖全流程、重试、并行、恢复、版本与 SPI 替换。

`InMemoryStateStore` **刻意对齐生产实现**：存/取都走独立副本（等价序列化往返），`save(instance, expectedVersion)` 做真实版本校验，无快照时仅 `expectedVersion=0` 合法。早先的实现直接把调用方对象塞进 map 且不覆盖带版本重载，于是"副本 + 乐观锁"这条只有跨线程/跨 JVM 才存在的路径在集成测试里被免费得到 —— 冲突分支、冲突后的取消回查、以及 `engine.cancel` 与运行中 worker 的版本争抢从未被执行（取消相关的两条缺陷正是这样被掩盖了整轮，见 §4.4）。另备 `failNextSavesWithConflict(n)` 旋钮用于注入抢占。副本 `copy()` 携带 `ownerToken` 且 `setOwnerToken` 排在版本对齐之前（同 setter 触版本规则）；`supportsVersionedSave()` 覆盖为 `true`，认领防御在集成测试里真实生效（`OwnerClaimTest`）。

| 测试类 | 断言 |
| --- | --- |
| `FlowSuccessTest` | 所有节点 → `SUCCESS`；下游 `state` 被填充。 |
| `RetrySuccessTest` | 失败 2 次 → 第 3 次成功；整体 `SUCCESS`，`attempts=3`。 |
| `RetryTest` | 所有重试耗尽 → `FAILED`；下游 `SKIPPED`，`attempts=5`。 |
| `DagParallelTest` | `image_info` ‖ `aspose_restore` 均 `SUCCESS`（同批入队并行执行）。 |
| `ResumeTest` | 篡改 `PENDING` → `resume()` 复用上游 `SUCCESS` 节点，续跑到 `SUCCESS`；含残余 FAILED 节点的实例 `resume()` 抛 `IllegalStateException` 且零副作用（store 原样、error/标记不被抹掉），随后 `retry(失败节点)` 收敛到 `SUCCESS`。 |
| `VersionCompatTest` | 同版本 resume 可跑；跨 MAJOR resume 抛 `IncompatibleGraphVersionException`；`SemVer` 解析与比较。 |
| `YamlValidationTest` | 7 例：缺 `version`、`id` 重复、边指向未知节点、有环、`entry` 缺失、`name` 超长、`retry.backoff` 非法。 |
| `GraphDefaultsTest` | 3 例：注入的 `defaultTimeout`/`defaultRetry` 生效且被节点级声明覆盖；裸 `new YamlGraphParser()` 保持旧的 `5min`/`NONE` 缺省；引擎把注入的 `YamlGraphParser` 一路传到 `NodeContext.timeout()`。 |
| `GraphEdgeConditionTest` | 3 例：`GraphEdge.unsatisfiedReason` 在已激活/无条件时返回 null；键从未写入时报"从未被写入"；值不匹配时带上实际值。 |
| `PipelineSchedulingTest` | 慢根节点与「快根节点→快下游」并发时，下游必须在慢节点结束**之前**跑完（钉住流水线，防退回波次屏障）。 |
| `AsyncSubmitIsolationTest` | 池大小 = 并发 `submitAsync` 数时仍能全部在 15s 内完成（钉住 dispatch 池与节点 worker 池分离，防自死锁）。 |
| `CustomStateStoreTest` | 3 例：注入的 `InMemoryStateStore` 被引擎使用（`store.size()==1`）；M4 契约 —— 框架全部写路径走带版本 `save`（无条件写计数恒 0）且乐观锁链严丝合缝（首笔 expected=0，其后每笔 expected 恰等上一笔落盘版本、written 严格递增）；谎报型 `supportsVersionedSave()=false` store 上单 JVM 调度照常收敛（退化可见但不破坏单机语义）。 |
| `LoggingTest` / `BadCaseLogTest` | `node.start / node.success / graph.start / graph.success` 事件；失败路径 `node.failed` + `BAD_CASE` Marker；重试耗尽的 error 文本可见。 |
| `RuntimeHardeningTest` | 12 例：`retry` 重置目标及传递下游；条件边只激活匹配分支（`pass=SUCCESS`/`fail=SKIPPED`）；并行检查点落盘仍有效且 attempts 可见；同版本但 YAML 变更后 `resume` 被拒；遗留 `RUNNING` 被 `resume` 归一为 PENDING 后续跑（篡改快照后必须 `store.save` 才生效）；取消在节点安全检查点生效（`overall=FAILED`、下游 `SKIPPED`、`__cancel__` 标记）；取消空闲实例后 `CancellationRegistry.isCancelled` 仍为 `false`（静态表不泄漏）；节点抛 `Error` 后该节点 `FAILED` + `nodeErrors` 有文本、下游 `SKIPPED`、整图 `FAILED`；`submit`/`resume` 原样抛 `IncompatibleGraphVersionException`、`IllegalStateException`（不再裹 `RuntimeException`）；无取消标记的乐观锁冲突原样上抛 `OptimisticLockException`；终态检查点重放有 5 次预算（用尽后上抛，不会无限重试）；取消与冲突争抢下终态仍落盘（store 里不留 `RUNNING`、`__cancel__` 可见）。 |
| `OwnerClaimTest` | 4 例（H2 owner 认领）：认领写撞锁时零节点派发、零快照落盘；运行中被 takeover（外部改写 `ownerToken` 并推进版本）后终态写被放弃（`graph.finalClaimLost`）且 `submit` 上抛 `OptimisticLockException`、磁盘保留接管者状态；遗留死 `ownerToken` 的崩溃快照可被 `resume` 认领接管并换新 token 跑完；串行重复 `submit` 认领不自撞、幂等返回 SUCCESS（每次换新 token、不重跑节点）。 |
| `CheckpointFailureTest` | 4 例（M2 检查点落盘失败）：用谓词化 FlakyStore（命中快照形态时模拟 IO 抛错）钉住——业务 FAILED 检查点写不进时 persistFinal 兜底落全终态与 error；成功路径检查点写不进时判 FAILED 且文案带 `CheckpointPersistException` 归因、`stateUpdates` 已随终态落盘（幂等硬依据）；协调线程判弃落盘失败只降级不卡死、整图照常收敛；persistFinal 也失败时磁盘滞留 RUNNING 且异常原样上抛。 |
| `M1IoDecouplingTest` | 3 例（M1 临界区与写序）：检查点卡在 IO 期间另一线程的状态跃迁毫秒级返回（monitor 已释放的直接证据）且回调收到隔离的快照副本；版本 ≤ 已落基线的过期快照被跳过、不落盘但 mutation 照常生效；双根并发图在随机抖动 store 下，落盘版本序列严格递增、终态正确。 |
| `AlternativeUpstreamTest` | 4 例（M3 死分支精确传播）：菱形汇聚（条件 PASS 边 + 无条件兜底边）在兄弟分支被剪后照常点火、整图 SUCCESS；结构可达但条件不成立的伪替代路径不再误放行——下游严格等真依赖（节点内断言依赖产物已写入 State）；死分支单链级联剪枝（旧版零节点 FAILED 却整图判 FAILED），多级链一次收敛且不留失败标记；级联剪枝的 SKIPPED 无标记，`resume` 保持原样不复活。 |
| `TimeoutEnforcementTest` | 4 例（H3 超时强制）：可中断节点在 `timeout+grace` 内经 interrupt 走常规 FAILED（error 为 `InterruptedException` 文本）；吞中断僵尸节点在 `500ms+2s` 窗口内判弃、`submit` 收敛 FAILED（磁盘 error 含 `TimeoutException/abandoned`），僵尸放行后迟到 SUCCESS 被拒——store 版本与终态纹丝不动；心跳按 attempt 刷新使 3×400ms 重试在 `timeout: 700` 下正常跑满 3 次并 SUCCESS；`timeout-enforcement=false` 时 1.3s 慢节点（声明 500ms）不受任何裁决照常 SUCCESS。 |
| `SkippedProvenanceTest` | 4 例：兄弟分支因上游失败被标 `__skipped_by_failure__` 后，`retry(失败节点)` 能把它救回并跑到 SUCCESS（标记随快照落盘，换 JVM 同样可辨）；条件边剪枝产生的 SKIPPED **不**被 `resume` 复活；取消后 `resume` 重跑从未执行的节点；只重试下游且上游仍 FAILED 时实例停在 PENDING、不留过期的跳过声明。 |
| `JsonFileStoreEngineTest` | 2 例：把引擎接到生产 `JsonFileStateStore` 上跑（此前引擎级零覆盖）—— 软取消返回 `FAILED` 实例且磁盘上不留 `RUNNING`；崩溃态（节点停在 `RUNNING`）从文件快照 `resume` 后跑完且不留 `RUNNING`。 |
| `JsonFileStateStoreTest` | （在 `longtask-store-json` 模块内）9 例：原子写后能按版本回读检查点（目录只留 `.json` + `.lock`，无 `.tmp` 残留）；stale `expectedVersion` 被拒并抛 `OptimisticLockException`；损坏 JSON 抛 `CorruptedStateStoreException` 而非当作实例不存在；未知字段被忽略但未知状态枚举名判为快照损坏；`order/1` 与 `order_1` 折名碰撞时拒绝覆盖；`delete` 连带清掉 sidecar 锁；`listByStatus` 跳过坏文件但仍返回好文件；sidecar 被外部持锁时等待有界（约 2s 后 `IllegalStateException`）且不留半写快照；文件系统不支持咨询锁时一次性降级为进程内串行、写入照常成功。 |

---

## 9. 配置（application.yml → LongTaskProperties）

| 属性 | 类型 | 默认值 | 是否生效 | 说明 |
| --- | --- | --- | --- | --- |
| `longtask.store.type` | string | `json` | 是 | 目前仅支持 `json`；其它值启动即 `IllegalStateException` |
| `longtask.store.json.path` | string | `./data/longtask` | 是 | `*.json` 实例根目录（`Map<String,String>` 形式读取） |
| `longtask.executor.max-pool-size` | int | `16` | 是 | **同时**决定 `Executors.newFixedThreadPool` 线程数与 `DagScheduler.parallelism`；只服务节点 worker，`submitAsync` 另用引擎自有的 dispatch 池 |
| `longtask.default-timeout` | Duration | `5min` | 是 | 注入 `YamlGraphParser`，作为**未声明 `timeout:` 的节点**的缺省超时 |
| `longtask.scheduler.timeout-enforcement` | bool | `true` | 是 | H3：协调线程是否强制执行节点超时（先中断、2s 宽限后判弃，§4.6）。`false` 退回纯声明性元数据 |
| `longtask.default-retry.{max-attempts,interval-ms,backoff}` | int/long/string | `1 / 1000 / FIXED` | 是 | 同上，作为**未声明 `retry:` 的节点**的缺省重试策略 |
| `longtask.demo.enabled` | bool | `true` | 是（demo） | `DemoRunner` + `DemoOperatorsRunner` 总开关，`@Value` 读取 |
| `longtask.demo.ops.enabled` | bool | `true` | 是（demo） | `DemoOperatorsRunner` 开关 |
| `longtask.demo.ops.{submit-async,status,retry,cancel,resume}` | bool | `true` | 是（demo） | 各算子演示的独立开关 |

> `longtask.*` 通过 `@EnableConfigurationProperties(LongTaskProperties.class)` 注入；
> 所有 Bean 均 `@ConditionalOnMissingBean`，便于业务侧覆盖。`longtask.demo.*` 不在 `LongTaskProperties` 中，由 demo 模块用 `@Value` 直接读取。
> `default-timeout` / `default-retry` 经由 `longTaskYamlGraphParser` Bean 注入 `YamlGraphParser`，再传给 `DefaultLongTaskEngine`；
> 覆盖自己的 `YamlGraphParser` Bean 即可换掉这套缺省值（`longtask-test` 里直接 `new YamlGraphParser(Duration, RetryPolicy)` 也是同一入口）。
> `timeout` 自 H3 起**强制执行**（§4.6）：随 `NodeContext` 传给节点的同时，协调线程按它做"中断→判弃"裁决；`longtask.scheduler.timeout-enforcement=false` 时退回声明性元数据。

---

## 10. 观测面

框架内所有节点生命周期事件都通过 SLF4J 输出，`RetryExecutor` 在 try/finally 中维护 SLF4J MDC：

```text
instanceId, graphId, graphVersion, nodeId, attempt
```

Demo 节点用 Log4j2 `BAD_CASE` Marker 标记关键错误路径，可由 `LoggingTest` / `BadCaseLogTest` 通过自定义 `AbstractAppender` 捕获并断言。

### 10.1 SLF4J 日志面

| 事件 | 触发时机 | 关键字段 |
| --- | --- | --- |
| `graph.start` | `DagScheduler.runManaged` 入口 | `instanceId, graphId, graphVersion, nodes, parallelism` |
| `graph.nodeFailure` | worker 内 `runNode` 抛任何 `Throwable`（业务异常、取消、`Error`）| `nodeId, cause`（`Throwable#toString()`，含异常类名） |
| `graph.branchPruned` | 条件边剪枝把 PENDING 节点置 SKIPPED；M3 级联：死分支的纯下游同样被剪 | `instanceId, nodeId, unsatisfiedEdges`（逐条含期望值/实际值，键缺失会显式标注）或 `upstreamPruned=true`（级联剪枝，活跃上游全为已剪枝死分支） |
| `graph.finalCheckpointConflict` | 终态检查点被并发写抢占，重放基线后再试 | `instanceId, attempt, expectedVersion, actualVersion`（5 次用尽则整图以 `OptimisticLockException` 收尾；holder 是他人 token 时不走这条，见 `graph.finalClaimLost`） |
| `graph.claimConflict` | owner 认领写撞锁（另一调度器持有该实例），拒绝派发任何节点 | `instanceId, expectedVersion, actualVersion`（随后原样上抛 `OptimisticLockException`；最新快照带 `__cancel__` 时不经过这条，直接转 `TaskCancelledException`） |
| `graph.finalClaimLost` | 终态落盘撞锁且最新快照 holder 是他人 token（已被 takeover），放弃终态写 | `instanceId, expectedVersion, actualVersion`（上抛 `OptimisticLockException`，不覆盖接管者进度） |
| `graph.versionlessStore` | `StateStore.supportsVersionedSave()` 为 false —— owner 认领/取消传播的乐观锁防御全部失效 | 无参数，进程内一次性 WARN（`AtomicBoolean` 去重） |
| `graph.submitRejected` | 节点 worker 池已 `shutdown`，无法派发 | `instanceId, nodeId, cause`（整图随即判 FAILED） |
| `scheduler.noSignal` | 协调线程按满 60s 常规窗口等待仍无 worker 结束信号且仍有在途节点（存在近截止期时的短轮询不触发本条） | `instanceId, inFlight`（理论不应发生，出现即说明信号丢失） |
| `node.timeout.interrupt` | 本 attempt 超出声明 `timeout`，第一拍：`future.cancel(true)` 中断节点线程（H3，§4.6） | `instanceId, nodeId, timeoutMs, cause`（此后 2s 宽限期） |
| `node.timeout.abandoned` | 第二拍：宽限期已过仍未交信号，判弃 —— 调度器替节点落 FAILED(timeout)，僵尸后续落盘被拒 | `instanceId, nodeId, timeoutMs, cause`（worker 线程可能仍在跑，副作用不保证停止） |
| `graph.runComplete` | 主循环退出 | `instanceId, statuses(全节点状态摘要)` |
| `graph.success` / `graph.failed` | 整体终态 | `instanceId, graphId` |
| `graph.version_drift` | 同 MAJOR 但 MINOR/PATCH 不同 | `instanceId, stored, current` |
| `node.start` | `RetryExecutor.runNode` 每次尝试前 | `nodeId, attempt, timeoutMs, maxAttempts` |
| `node.success` | 节点 SUCCESS | `nodeId, attempt, durationMs` |
| `node.retry` | `RetryableException` 且还有重试次数 | `nodeId, attempt, nextAttempt, backoffMs, cause` |
| `node.failed` | 非重试异常、重试耗尽、或节点抛 `Error` | `nodeId, attempts, durationMs, stackHash, cause` + stack |
| `node.failed.persist_error` | 失败落盘时 checkpoint 抛非取消异常（ERROR，M2） | `instanceId, nodeId, attempt, cause`（内存 FAILED 保留，由 persistFinal 兜底落盘；旧版此处是 WARN，已升级） |
| `node.success.persist_error` | 节点体成功但 SUCCESS 检查点落盘失败（ERROR，M2） | `instanceId, nodeId, attempt, cause`（节点判 FAILED，error 文案带 `CheckpointPersistException` 归因，§4.7） |
| `scheduler.persistDegraded` | 协调线程自有落盘（超时判弃终态 / 剪枝 SKIPPED）失败（ERROR，M2） | `instanceId, nodeId, op(timeoutAbandon \| branchPruned), cause`（裁决照常推进，终态由 persistFinal 收口） |
| `engine.submit.graphValidation` / `engine.submit.error` | `submit` 抛错 | `msg`（+ stack） |
| `engine.resume.error` | `resume` 抛错 | `msg`（+ stack） |
| `store.fileLockUnsupported` | sidecar 咨询锁打不开（NFS / 受限挂载），一次性降级 | `dir, cause` |
| `store.atomicMoveUnsupported` | 文件系统不支持原子 rename，一次性降级为普通 move | `dir, cause`（此后读者可能看到半写快照） |
| `store.unreadableSnapshot` | `listByStatus` 扫描时单个快照解析失败被跳过 | `file, cause` |
| `store.lockFileDeleteFailed` | `delete` 删不掉 sidecar 锁文件（Windows 上被别的 JVM 持有） | `instanceId, msg` |

### 10.2 节点上下文（`NodeContext`）

`NodeExecutor.execute(State, NodeContext)` 中可获取：

```java
record NodeContext(
    String instanceId,
    String graphId,
    SemVer graphVersion,
    String nodeId,
    int attempt,
    Duration timeout,
    Logger logger,             // SLF4J, logger 名 longtask.node.<nodeId>
    Map<String, Object> attrs, // 预留扩展，不可变
    CancellationProbe cancellationProbe
) {
    boolean cancellationRequested();   // 业务节点可在长循环里主动让出
}
```

`LoggerFactory.getLogger("longtask.node." + nodeId)` 默认生成节点级 logger 名，便于按节点聚合日志。

---

## 11. 集群与并发契约

框架定位为长任务执行 JAR，**不内置服务化组件**（无 leader / 无心跳 / 无派发）。
下表契约来自 `LongTaskEngine` / `StateStore` / `DagScheduler` 的 javadoc，是集群部署的硬约束。

| 关注点 | 框架承担 | 业务侧承担 |
| --- | --- | --- |
| 定位 | 纯执行 JAR | 自带派发器（MQ / DB poll / RPC），决定哪个 JVM 持有哪个 instance |
| 实例所有权 | 假定单个 `TaskInstance` 从开始到结束由**同一 JVM** 负责（`DagScheduler`/`RetryExecutor` 均为 per-JVM），跨 JVM 不协调 | 保证同一时刻只有一个 JVM 调用引擎接口 |
| 写冲突 | `claimOwner`（派发前认领写）与 `persistCheckpoint` 用 `save(instance, loadedVersion)`，冲突抛 `OptimisticLockException` 且**不吞**；整图收尾的 `persistFinal` 例外：holder 是他人 token 直接放弃落盘上抛（`graph.finalClaimLost`），否则重放基线后最多再试 5 次（§4.4） | 自建 store 必须实现带 `expectedVersion` 的条件更新（`UPDATE ... WHERE version = ?`，影响 0 行即抛），否则等于放弃保护；还须把 `ownerToken` 字段随快照往返存回，并把 `supportsVersionedSave()` 覆盖为 `true` |
| 冲突处置 | 运行中检查点**不自动重试**；`cancel()`（5 次，退避 `50ms × attempt`）与终态检查点（5 次重放）是仅有的两处 | 其余冲突自行决策：重新派发 / 业务侧重试 `submit` / 放弃并记录 stale |
| 快照一致性 | `TaskInstance.mutateAndCheckpoint` 在 monitor 内"改状态 + 拷贝快照"、在实例 ioMutex 内落盘（M1，§4.8）：store 收到不可变副本，写序由 ioMutex + 乱序守卫保证 | 不要绕过框架直接 mutate `TaskInstance`；自定义 store 不得持有或回写传入的副本 |
| 并发容量 | 节点 worker 池由注入方持有（`longTaskExecutor`，`destroyMethod = "shutdown"`），`parallelism` 决定同时在跑的节点数，调度按空闲槽位补位；`submitAsync` 走引擎自有的守护 dispatch 池，不占 worker 池 | 池大小按节点吞吐规划；若提前 `shutdown` worker 池，未派发的节点不会被启动、整图判 FAILED 并输出 `graph.submitRejected` |
| 崩溃接管 | `submit` 幂等可重入：同 instance 再次提交 = 校验版本后从最新持久化状态续跑 | 检测到卡死后**直接改 StateStore** 把 RUNNING 节点重置为 PENDING，再派发到另一 JVM |
| `resume`/`retry`/`cancel` | 内部先 mutate 再写共享 store，随后立即进入本地调度 | **owner-only**：只对当前持有该实例的 JVM 调用；跨 JVM 改状态请直接操作 `StateStore`，不要走本接口 |
| 取消 | `cancel()` 只写 store 的 `__cancel__` 标记（不再往 `CancellationRegistry` 静态表注册探测，见 §4.4），乐观锁冲突时**自动重试最多 5 次**（退避 `50ms × attempt`）；worker 在尝试开始前 / 落盘冲突时 / `ctx.cancellationRequested()` 三处感知。收尾节点边界抛 `TaskCancelledException`，但**整图收尾不抛** —— `submit`/`resume` 返回 `overall=FAILED` 且 `errorOf("__cancel__")="cancelled by user"` 的实例 | 长耗时节点应主动轮询 `ctx.cancellationRequested()` —— `cancel` **不会中断正在执行的节点**，只在节点边界生效；调用方按返回实例的终态分支，而不是 catch 取消异常 |
| 单机文件 store | `JsonFileStateStore` 的带版本写用 sidecar `FileLock` 跨进程串行（等锁上限 2s，超时 `IllegalStateException`）、rename 前 fsync 文件 | `FileLock` 是**咨询锁**，其跨进程语义由挂载点保证（NFS/容器卷按挂载选项而定）；不受支持时框架一次性 WARN 并退化为进程内串行，此时**必须**由业务侧保证单 JVM 拥有 |
| 节点抛 `Error` | `RetryExecutor` 与 worker 都按 `Throwable` 兜住：节点落 `FAILED` + `nodeErrors`，整图判 `FAILED`，`Error` 不进重试 | 不要把 `Error` 当业务失败信号用；`NoClassDefFoundError` 之类多为依赖/打包问题，需在业务侧修根因 |
| MDC | `RetryExecutor` 在每次尝试前后 `putMDC/clearMDC` | MDC 是 thread-local，**不跨线程传播**；节点内自行派生线程需手动透传上下文 |

---

## 附录 A：核心 API 速览

### A.1 `LongTaskEngine`

```java
public interface LongTaskEngine {
    TaskInstance submit(String yamlPath, String instanceId, State initial);
    Future<TaskInstance> submitAsync(String yamlPath, String instanceId, State initial);
    TaskInstance resume(String instanceId);
    TaskInstance retry(String instanceId, String nodeIdOrType);   // 先按 id 找，再按 type 找
    TaskInstance status(String instanceId);                        // 只读 store，不触发执行
    TaskInstance cancel(String instanceId);
}
```

抛错语义：`submit`/`resume` 对 `RuntimeException` 与 `Error` **原样上抛**（下表类型可直接 `catch` 分支），只有受检异常才包一层 `RuntimeException`；`Future` 场景下异常挂在 `Future#get()` 的 `ExecutionException` cause 上，语义不变。

| 异常 | 抛出点 | 触发条件 |
| --- | --- | --- |
| `GraphValidationException` | `YamlGraphParser` | 缺 `version/id/entry`、节点 `id` 重复、边端点未知、有环、`name` 超长或含控制字符、`timeout` 非正整数毫秒、`backoff` 非 `FIXED/EXPONENTIAL` |
| `IncompatibleGraphVersionException` | `DagScheduler.checkVersion` | 续跑时 MAJOR 变化 |
| `IllegalStateException` | `DagScheduler.checkDefinition` | 同版本但 YAML 内容哈希变化 |
| `IllegalStateException` | `DefaultLongTaskEngine.resume` 入口（`requireNoFailedNodes`） | 实例残余 FAILED 终态节点：resume 不重排 FAILED，放行只会空转原样落回 FAILED（假续跑），故硬拒绝且零副作用；改用 `retry`（见 §7.2 / INTEGRATION §6.5） |
| `OptimisticLockException` | `StateStore.save(instance, expectedVersion)`、`DagScheduler.claimOwner`（派发前认领）、`persistCheckpoint`、`persistFinal`（holder 是他人 token 立即上抛；否则 5 次重放用尽后上抛） | 落盘版本与期望不符（并发写 / 跨 JVM 抢占 / 已被 takeover） |
| `TaskCancelledException` | `RetryExecutor.runNode`、`DagScheduler.persistCheckpoint` | 尝试开始前检测到取消，或**运行中**写盘冲突后回查到 `__cancel__`；整图收尾不再抛（返回 FAILED 实例，§4.4） |
| `CorruptedStateStoreException` | `JsonFileStateStore.load`、`listByStatus`（内部消化为 WARN） | 快照 JSON 解析失败，或状态枚举名/版本号取值无法解析 |
| `IllegalArgumentException` | `DefaultLongTaskEngine` 各入口、`JsonFileStateStore` | `instanceId` 不存在、`nodeId` 图中无匹配、两个 instanceId 折叠成同一快照文件（`Instance id collision`） |
| `IllegalStateException` | `JsonFileStateStore.save(instance, expectedVersion)` | sidecar 咨询锁等待超过 2s（另一进程持锁） |
| `NodeNotFoundException` | `SpringNodeRegistry.get` / `SimpleNodeRegistry.get` | `type` 无对应 executor（由 `NodeRegistry` 实现抛出，非框架默认实现） |

### A.2 `NodeExecutor`

```java
@FunctionalInterface
public interface NodeExecutor {
    NodeResult execute(State state, NodeContext ctx) throws Exception;
}
```

`NodeResult`：

```java
record NodeResult(Map<String, Object> stateUpdates) {
    static NodeResult empty();    // 无更新，下游正常推进
    static NodeResult of(Map<String, Object> updates);   // updates 做 Map.copyOf
    static NodeResult success();  // == empty()
}
```

> `stateUpdates` 会在节点成功后 `putAll` 进共享 `State`；构造器再把 map 包成不可变的 `LinkedHashMap` 副本，节点后续改动不会影响引擎。
> 剪枝只由 `GraphEdge.isActive` + `markInactiveBranches` 决定，业务节点无法通过返回值跳过下游（原先的 `skipDownstream` 字段因无消费方已删除）。

### A.3 `ReservedKeys`

```java
public final class ReservedKeys {
    public static final String CANCEL = "__cancel__";                 // 图级取消标记键
    public static final String CANCELLED_BY_USER = "cancelled by user"; // 其取值
    public static final String SKIPPED_BY_FAILURE = "__skipped_by_failure__"; // 节点级跳过溯源前缀
    public static String skippedByFailure(String triggerNodeIds);     // 构造标记值
    public static boolean isSkippedByFailure(String error);           // 判断某条 nodeErrors 取值
}
```

`nodeErrors` 同时是"节点错误文本"和"框架状态标记"两张表合一的载体，因此以 `__` 前缀划出保留命名空间（语义见 §4.5、§7.1）。业务侧不要写 `__` 开头的键，也不要依赖 `errorOf(nodeId)` 非空就等于失败 —— 带 `__skipped_by_failure__` 前缀的取值表示该节点从未执行。

### A.4 `State`

```java
public final class State {
    public <T> T get(String key);
    public State put(String key, Object value);
    public State putAll(Map<String, Object> values);
    public boolean contains(String key);
    public Set<String> keys();
    public Map<String, Object> snapshot();
}
```

底层 `ConcurrentHashMap`，支持多 worker 并发写。`snapshot()` 返回不可变快照用于持久化。

---

## 附录 B：示例 — 编写自定义节点

```java
@Component("myNode")
public class MyNode implements NodeExecutor {

    private static final Logger log = LogManager.getLogger(MyNode.class);

    @Override
    public NodeResult execute(State state, NodeContext ctx) {
        ThreadContext.put("instanceId", ctx.instanceId());
        ThreadContext.put("nodeId", ctx.nodeId());
        try {
            String input = state.get("inputKey");
            if (input == null) {
                throw new RetryableException("input not ready");
            }
            state.put("outputKey", input.toUpperCase());
            return NodeResult.empty();
        } finally {
            ThreadContext.clearAll();
        }
    }
}
```

在 `flow.yaml` 中声明：

```yaml
nodes:
  - id: my_node
    type: myNode
    timeout: 30000
    retry:
      maxAttempts: 3
      intervalMs: 1000
      backoff: EXPONENTIAL
```

---

> 文档版本：与 `pom.xml` 的 `1.0.0` 对齐；代码基线为提交 `85a7e53` 之后的第二轮加固（调用链由 `.codegraph/codegraph.db` 校验）。