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
| 集成测试 | `longtask-test` 15 类 / 33 例 + `longtask-store-json` 3 例 = 36 例全绿 |
| 指数退避封顶 | 5 min（`MAX_BACKOFF_MS = 5L * 60L * 1000L`） |
| 当前版本 | `1.0.0` |
| 对齐提交 | `82b42b6` + 工作区清理（`default-*` fallback 实装、死字段删除、`retry.backoff` 解析修复） |

---

## 目录

1. [模块结构](#1-模块结构)
2. [Demo 流程 DAG（flow.yaml）](#2-demo-流程-dagflowyaml)
3. [节点状态与转移](#3-节点状态与转移)
4. [引擎执行循环](#4-引擎执行循环)（含条件路由、乐观锁、协作式取消）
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
  - 模型：`StateGraph`、`GraphNode`、`GraphEdge`（可带条件）、`NodeResult`、`RetryPolicy`、`Backoff`、`SemVer`、`State`、`TaskInstance`（带乐观锁版本号）
  - 异常：`RetryableException`、`GraphValidationException`、`IncompatibleGraphVersionException`、`NodeNotFoundException`、`OptimisticLockException`、`TaskCancelledException`、`CorruptedStateStoreException`

### 1.2 `longtask-store-json`

- 包：`com.lswq.longtask.store.json`
- 依赖：`longtask-core` + Jackson JSR-310
- 产物：
  - `JsonFileStateStore`：一个 `.json` 文件对应一个 `TaskInstance`
  - 通过 `createTempFile` + `Files.move(ATOMIC_MOVE)` 实现原子写入（文件系统不支持原子 rename 时降级为 `REPLACE_EXISTING`）
  - 覆盖 `save(instance, expectedVersion)`：读已落盘文件的 `version` 字段做乐观锁校验，不一致抛 `OptimisticLockException`
  - `Snapshot` POJO ⇄ `TaskInstance` 双向映射（含 `version`）
  - `listByStatus` 扫描 rootDir（仅适合小规模运维）
  - 自带 3 个单元测试 `JsonFileStateStoreTest`：原子写 + 带版本检查点可回读、拒绝 stale `expectedVersion`（乐观锁）、损坏快照不当作"不存在"而是抛错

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
  - `InMemoryStateStore`、`SimpleNodeRegistry`
  - 15 个测试类（详见 §8）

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
> 条件路由（`condition: {stateKey, equals}`）与替代上游剪枝在 demo 里未使用，仅由 `RuntimeHardeningTest` 自建小图覆盖。
> `delete_image / image_info / insert_image / upload_image / html` 未写 `timeout`，取 `GraphNode` 的缺省 5 min（`LongTaskProperties.defaultTimeout` 当前不参与该缺省）。
> **`timeout` 目前只是声明性元数据** —— 它被解析、校验（正整数毫秒）、放进 `NodeContext`、打进 `node.start` 日志，
> 但框架不做任何强制执行（没有 `Future.get(timeout)`、没有中断）。需要超时中断请由业务节点自行实现。

---

## 3. 节点状态与转移

每个节点的 `NodeStatus` 由框架在调度前后写入并随 `TaskInstance` 持久化。
FAILED 会传染：置 `failed` 标志后，就绪队列里的节点与最终未触达的节点一律落为 SKIPPED，整图 FAILED。
此外 SKIPPED 还有两个来源：**条件边未激活**（§4.3）与**取消/重启后的状态归一**（§4.4、§7.2）。

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> RUNNING: scheduler picks
    RUNNING --> SUCCESS: no exception
    RUNNING --> FAILED: retries exhausted / non-retryable
    RUNNING --> PENDING: resume() 归一上次进程遗留
    PENDING --> SKIPPED: failed 标志已置位
    PENDING --> SKIPPED: 所有上游终态且边均未激活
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
| `SKIPPED` | (终态) | 三种来源：兄弟/上游 FAILED 传染、条件边在当前 `State` 快照下未激活、终态收尾时未触达。 |

> `DagScheduler.allReachedTerminal` 把 `SUCCESS` 与 `SKIPPED` 都算终态 —— 条件路由裁剪掉的分支不会让整图变成 FAILED。

---

## 4. 引擎执行循环

`DagScheduler` 使用就绪队列 + `ExecutorService` 的**流水线调度**：按空闲槽位（`parallelism - inFlight`）持续派发，worker 一结束就唤醒协调线程补位，不等整批；任一节点失败立即短路。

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
  1. instance.overall = RUNNING；persist()
  2. pushReady() 把所有"上游全 SUCCESS（或无上游/上游边均未激活）"的节点入队
     ready = ConcurrentLinkedQueue<GraphNode>，scheduled = 去重集合
     inFlight = AtomicInteger，workerDone = LinkedBlockingQueue<Object>（唤醒信号）
  3. LOOP:
       if failed → 等 inFlight 归零（每个 worker 的 finally 必投一个 DONE_SIGNAL）后 break
       slots = parallelism - inFlight；从 ready 至多取 slots 个组成 batch
       batch 为空：
           inFlight == 0 → break
           否则 awaitWorkerSignal()   // poll(60s)；超时且仍在途则 WARN scheduler.noSignal 后重查
       逐个派发（一旦 failed 置位即停止派发，未派发的留在 ready 由收尾统一置 SKIPPED）：
           inFlight++ → executor.submit(worker)
             RejectedExecutionException（池已 shutdown）→ inFlight--、failed=true、
                 ERROR graph.submitRejected、停止派发
           worker：retryExecutor.runNode(...)
             成功 → markInactiveBranches()   // 条件边剪枝
                    pushReady()              // 下游入队
             异常 → failed.set(true)；ERROR graph.nodeFailure
             finally → inFlight-- ；workerDone.offer(DONE_SIGNAL)
  4. failed        → markUnreachedAsSkipped + overall = FAILED
     allReachedTerminal → overall = SUCCESS       // SUCCESS / SKIPPED 均视为终态
     否则             → overall = FAILED
  5. persist()；输出 graph.runComplete + graph.success / graph.failed
```

无丢唤醒的关键约定：worker 在 `finally` 里**先** `inFlight.decrementAndGet()` **再**投信号，而下游入队（`pushReady`）发生在递减之前 —— 因此协调线程观察到 `inFlight == 0` 时，所有已完成节点的下游必然已进 `ready`，可以直接收敛退出，不需要额外轮询。

> 旧实现是「drain 整批 → `latch.await()` 等整批」的波次屏障：一个慢节点会把同批快节点的下游整体推迟。`PipelineSchedulingTest` 用「慢根节点 ‖ 快根节点→快下游」的时间戳先后关系把这条行为钉住。

### 4.3 条件路由（`GraphEdge.isActive`）

`GraphEdge` 携带可选条件 `(whenStateKey, whenStateEquals)`，YAML 里两种写法等价：
`{ from, to, when: key, ... }` 的 `when` + 顶层字段，或 `condition: { stateKey, equals }`。
`isActive(snapshot)` 在无条件时恒为 true，有条件时要求 `String.valueOf(state.get(key))` 等于 `whenStateEquals`。

调度器两处在用：

- `pushReady`：只统计**活跃**上游边；无活跃上游且该节点确有入边时不会入队（等上游落定后由 `markInactiveBranches` 处理）。
- `markInactiveBranches`：每个节点执行完调用。仅当某 PENDING 节点的**所有上游均已终态**且**至少一条边未激活**时，才置 SKIPPED + persist —— 刻意保守，避免在分流节点的业务状态键还没写入时过早剪枝。剪枝时输出 `graph.branchPruned` WARN，逐条列出未激活边的 `GraphEdge.unsatisfiedReason`。

`GraphEdge.unsatisfiedReason(snapshot)` 是 `isActive` 的诊断版：条件已满足返回 null，否则返回人类可读原因，并区分两种情况 ——
`state[key]` **键从未被写入**（上游节点漏产出决策键，最容易整支分支静默全灭）与**值不匹配**（附上实际值）。`GraphEdgeConditionTest` 覆盖三分支。

`isAlternativeUpstream`（配合 `StateGraph.isReachable`）处理汇聚点场景：若节点 N 同时被 `U -> N`（条件边）与 `V -> N`（无条件边）指向，且图中 `V` 可达 `U`，则 `U` 不阻塞 N —— 否则 `V -> U -> N` 与 `V -> N` 并存时 N 会永远等待那条未激活的分支。

### 4.4 检查点、乐观锁与取消

```text
persist(instance) → TaskInstance.mutateAndCheckpoint(noop, persistCheckpoint)
persistCheckpoint():
  store.save(instance, instance.loadedVersion())     // 期望版本 = 上次成功落盘的版本
  成功 → instance.setLoadedVersion(instance.version())
  OptimisticLockException →
      isCancelMarker(instanceId)?  → throw TaskCancelledException
      否                            → 原样上抛（不吞掉并发冲突）
```

- `TaskInstance.mutateAndCheckpoint(Runnable mutation, Runnable checkpoint)` 是 `synchronized` 的：把"改状态"和"落盘"锁在同一把实例锁内，保证并行节点不会交错写出脏快照。
- `RetryExecutor` 的每次状态跃迁（RUNNING / SUCCESS / FAILED）都通过它并携带 `() -> persist(instance)` 回调，因此检查点总是紧跟状态变更。
- 取消是**协作式**的：`cancel()` 往共享 store 写 `overall=FAILED` + `errorOf("__cancel__")="cancelled by user"`，运行中的 JVM 在三个点感知 —— `RetryExecutor.runNode` 每次尝试开始前查 `CancellationRegistry.isCancelled`，`persistCheckpoint` 冲突时回查 store，`NodeContext.cancellationRequested()` 暴露给业务节点自查。重试次数、跨 JVM 生效方式与 owner-only 约束见 §11。
- `CancellationRegistry` 是单 JVM 的 `instanceId → BooleanSupplier` 表，由 `DagScheduler.run` 在入口注册探测、`finally` 清理。

关键不变量：

- 每个节点的 `statusOf` 变化都伴随一次 `persist()`（且二者在 `mutateAndCheckpoint` 的实例锁内原子完成），崩溃后可从任意中间状态恢复。
- 节点从 RUNNING → SUCCESS 后才把下游推入 ready；RUNNING → FAILED 后只置 `failed` 标志，由主循环把后续节点标 SKIPPED。
- `pushReady()` 跳过已是 `SUCCESS / RUNNING / SKIPPED / FAILED` 的节点，且用 `scheduled` 集合去重，因此 `resume()` 只会跑 `PENDING` 节点，同一节点不会被重复入队。
- 终态判定只看 `allReachedTerminal`（SUCCESS/SKIPPED），因此条件路由裁剪掉的分支不影响整图成功。
- `OptimisticLockException` 在调度器内**不吞掉**：只有确认到 `__cancel__` 标记才转成 `TaskCancelledException`，其余并发冲突一律上抛由调用方决策。

---

## 5. SPI 契约

三处可替换点，全部通过 `@ConditionalOnMissingBean` 默认装配；测试模块提供不依赖 Spring 的纯内存实现。

| SPI | 方法 | 默认实现 | 替换为 |
| --- | --- | --- | --- |
| `StateStore` | `save(instance)` / `save(instance, expectedVersion)`（default 转发到前者）/ `load` / `delete` / `listByStatus` | `JsonFileStateStore`（每实例一文件，已覆盖带版本 save） | 任意 KV / DB 后端（Redis、JDBC…） |
| `NodeRegistry` | `get(type) / contains(type)` | `SpringNodeRegistry`（`getBeansOfType` 建表，bean name 即 `type`，缺失抛 `NodeNotFoundException`） | 测试用纯手工 Map 注册表 |
| `VersionResolver` | `decide(stored, current) → ACCEPT \| WARN \| REJECT` | `DefaultVersionResolver`（跨 MAJOR 拒绝） | 项目特定的兼容规则 |

集群契约（`StateStore` 的 javadoc 已固化）：一个 `TaskInstance` 在任一时刻由单个 JVM 全权执行，跨 JVM 只通过共享 store 协调。
要参与集群，实现方必须覆盖 `save(instance, expectedVersion)` 并使用 `UPDATE ... WHERE instance_id = ? AND version = ?` 形式的条件更新，
影响行数为 0 时抛 `OptimisticLockException`；只实现无版本 `save` 的 store 等同于放弃乐观锁保护，仅适用于单进程。

---

## 6. 重试与退避

仅 `RetryableException`（或其子类）触发按 `RetryPolicy` 退避重试；其它异常直接 FAILED，不重试。指数退避封顶 `MAX_BACKOFF_MS = 5min`，避免无限翻倍。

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
写盘走临时文件 + 原子 rename，避免半写状态。`load` 遇到损坏 JSON 抛 `CorruptedStateStoreException`。

版本号语义：`TaskInstance.version` 由每个 setter 触发的 `touch()` 自增（同时刷新 `updatedAt`）；
`loadedVersion` 记录"最近一次成功落盘的版本"，作为下次 `save(instance, expectedVersion)` 的期望值，落盘成功后由框架写回 `version()`。
反序列化时两者对齐到文件里的 `version`；旧文件缺 `version` 字段按 `0L` 处理，与新建实例一致。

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
  "version": 37
}
```

- 文件名清洗：`safeName(id)`，把非 `[a-zA-Z0-9._-]` 字符替换为 `_`，空/空白 ID 视为 `_blank_`。
- 写入流程：`Files.createTempFile(rootDir, "{name}.", ".json.tmp")` → `mapper.writeValue(tmp)` →
  `Files.move(tmp, target, ATOMIC_MOVE, REPLACE_EXISTING)`；文件系统不支持原子 rename 时降级为 `REPLACE_EXISTING`；`finally` 清理残留 tmp。
- 带版本写入：目标文件存在 → 读其 `version` 与 `expectedVersion` 比对，不符抛 `OptimisticLockException(id, expected, current)`；
  目标文件不存在 → 仅 `expectedVersion == 0`（新建实例）合法，否则视为冲突（current 记为 `-1`）。
- 加载：JSON → `Snapshot.toInstance()` → `TaskInstance`（同时回填 `version` 与 `loadedVersion`）。
- `delete`：`Files.deleteIfExists`，失败仅 WARN。
- `listByStatus`：扫描 rootDir 下所有 `.json`，解析失败的跳过，按 `updatedAt` 排序。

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
scheduler.recoverInterrupted(instance)   // 上次进程遗留的 RUNNING → PENDING（有变更则落盘）
scheduler.run(instance, graph)           // pushReady 跳过 SUCCESS/RUNNING/SKIPPED/FAILED
```

`retry(id, nodeIdOrType)`：

```text
store.load(id) → loadGraph(instance)（parse + checkDefinition）
resetForRetry: graph.resolveNode(idOrType)      // 先按 id 找，再按 type 找
               BFS 目标节点及其**传递下游**，逐个：
                   status = PENDING, error = null, attempts = 0
overall = PENDING
store.save(instance, loadedVersion) → setLoadedVersion(version)
resume(id)   // 复用上面的恢复 + 调度循环
```

`cancel(id)`：先向 `CancellationRegistry` 注册探测，再最多 5 次尝试
`load → 校验非终态（SUCCESS/SKIPPED 直接 IllegalStateException）→ overall=FAILED + error("__cancel__","cancelled by user") → save(expectedVersion)`；
遇 `OptimisticLockException` 时按 `50ms × attempt` 退避后重载最新快照再写。运行中的 worker 在下一个安全检查点感知并抛 `TaskCancelledException`。

---

## 8. 集成测试矩阵

`BaseEngineTest` 装配一个 `Executors.newFixedThreadPool(8)` + `InMemoryStateStore` + `SimpleNodeRegistry` 的轻量引擎，覆盖全流程、重试、并行、恢复、版本与 SPI 替换。

| 测试类 | 断言 |
| --- | --- |
| `FlowSuccessTest` | 所有节点 → `SUCCESS`；下游 `state` 被填充。 |
| `RetrySuccessTest` | 失败 2 次 → 第 3 次成功；整体 `SUCCESS`，`attempts=3`。 |
| `RetryTest` | 所有重试耗尽 → `FAILED`；下游 `SKIPPED`，`attempts=5`。 |
| `DagParallelTest` | `image_info` ‖ `aspose_restore` 均 `SUCCESS`（同批入队并行执行）。 |
| `ResumeTest` | 篡改 `PENDING` → `resume()` 复用上游 `SUCCESS` 节点，续跑到 `SUCCESS`。 |
| `VersionCompatTest` | 同版本 resume 可跑；跨 MAJOR resume 抛 `IncompatibleGraphVersionException`；`SemVer` 解析与比较。 |
| `YamlValidationTest` | 7 例：缺 `version`、`id` 重复、边指向未知节点、有环、`entry` 缺失、`name` 超长、`retry.backoff` 非法。 |
| `GraphDefaultsTest` | 3 例：注入的 `defaultTimeout`/`defaultRetry` 生效且被节点级声明覆盖；裸 `new YamlGraphParser()` 保持旧的 `5min`/`NONE` 缺省；引擎把注入的 `YamlGraphParser` 一路传到 `NodeContext.timeout()`。 |
| `GraphEdgeConditionTest` | 3 例：`GraphEdge.unsatisfiedReason` 在已激活/无条件时返回 null；键从未写入时报"从未被写入"；值不匹配时带上实际值。 |
| `PipelineSchedulingTest` | 慢根节点与「快根节点→快下游」并发时，下游必须在慢节点结束**之前**跑完（钉住流水线，防退回波次屏障）。 |
| `AsyncSubmitIsolationTest` | 池大小 = 并发 `submitAsync` 数时仍能全部在 15s 内完成（钉住 dispatch 池与节点 worker 池分离，防自死锁）。 |
| `CustomStateStoreTest` | 注入的 `InMemoryStateStore` 被引擎使用（`store.size()==1`）。 |
| `LoggingTest` / `BadCaseLogTest` | `node.start / node.success / graph.start / graph.success` 事件；失败路径 `node.failed` + `BAD_CASE` Marker；重试耗尽的 error 文本可见。 |
| `RuntimeHardeningTest` | 6 例：`retry` 重置目标及传递下游；条件边只激活匹配分支（`pass=SUCCESS`/`fail=SKIPPED`）；并行检查点落盘仍有效且 attempts 可见；同版本但 YAML 变更后 `resume` 被拒；遗留 `RUNNING` 被 `resume` 归一为 PENDING 后续跑；取消在节点安全检查点生效（`overall=FAILED`、下游 `SKIPPED`、`__cancel__` 标记）。 |
| `JsonFileStateStoreTest` | （在 `longtask-store-json` 模块内）3 例：原子写后能按版本回读检查点；stale `expectedVersion` 被拒并抛 `OptimisticLockException`；损坏 JSON 抛 `CorruptedStateStoreException` 而非当作实例不存在。 |

---

## 9. 配置（application.yml → LongTaskProperties）

| 属性 | 类型 | 默认值 | 是否生效 | 说明 |
| --- | --- | --- | --- | --- |
| `longtask.store.type` | string | `json` | 是 | 目前仅支持 `json`；其它值启动即 `IllegalStateException` |
| `longtask.store.json.path` | string | `./data/longtask` | 是 | `*.json` 实例根目录（`Map<String,String>` 形式读取） |
| `longtask.executor.max-pool-size` | int | `16` | 是 | **同时**决定 `Executors.newFixedThreadPool` 线程数与 `DagScheduler.parallelism`；只服务节点 worker，`submitAsync` 另用引擎自有的 dispatch 池 |
| `longtask.default-timeout` | Duration | `5min` | 是 | 注入 `YamlGraphParser`，作为**未声明 `timeout:` 的节点**的缺省超时 |
| `longtask.default-retry.{max-attempts,interval-ms,backoff}` | int/long/string | `1 / 1000 / FIXED` | 是 | 同上，作为**未声明 `retry:` 的节点**的缺省重试策略 |
| `longtask.demo.enabled` | bool | `true` | 是（demo） | `DemoRunner` + `DemoOperatorsRunner` 总开关，`@Value` 读取 |
| `longtask.demo.ops.enabled` | bool | `true` | 是（demo） | `DemoOperatorsRunner` 开关 |
| `longtask.demo.ops.{submit-async,status,retry,cancel,resume}` | bool | `true` | 是（demo） | 各算子演示的独立开关 |

> `longtask.*` 通过 `@EnableConfigurationProperties(LongTaskProperties.class)` 注入；
> 所有 Bean 均 `@ConditionalOnMissingBean`，便于业务侧覆盖。`longtask.demo.*` 不在 `LongTaskProperties` 中，由 demo 模块用 `@Value` 直接读取。
> `default-timeout` / `default-retry` 经由 `longTaskYamlGraphParser` Bean 注入 `YamlGraphParser`，再传给 `DefaultLongTaskEngine`；
> 覆盖自己的 `YamlGraphParser` Bean 即可换掉这套缺省值（`longtask-test` 里直接 `new YamlGraphParser(Duration, RetryPolicy)` 也是同一入口）。
> 注意 `timeout` 仍是**声明性元数据**：随 `NodeContext` 传给节点，框架本身不做超时中断。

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
| `graph.nodeFailure` | worker 内 `runNode` 抛异常（含取消） | `nodeId, cause` |
| `graph.branchPruned` | 条件边剪枝把 PENDING 节点置 SKIPPED | `instanceId, nodeId, unsatisfiedEdges`（逐条含期望值/实际值，键缺失会显式标注） |
| `graph.submitRejected` | 节点 worker 池已 `shutdown`，无法派发 | `instanceId, nodeId, cause`（整图随即判 FAILED） |
| `scheduler.noSignal` | 协调线程 60s 没收到 worker 结束信号但仍有在途节点 | `instanceId, inFlight`（理论不应发生，出现即说明信号丢失） |
| `graph.runComplete` | 主循环退出 | `instanceId, statuses(全节点状态摘要)` |
| `graph.success` / `graph.failed` | 整体终态 | `instanceId, graphId` |
| `graph.version_drift` | 同 MAJOR 但 MINOR/PATCH 不同 | `instanceId, stored, current` |
| `node.start` | `RetryExecutor.runNode` 每次尝试前 | `nodeId, attempt, timeoutMs, maxAttempts` |
| `node.success` | 节点 SUCCESS | `nodeId, attempt, durationMs` |
| `node.retry` | `RetryableException` 且还有重试次数 | `nodeId, attempt, nextAttempt, backoffMs, cause` |
| `node.failed` | 非重试异常 或 重试耗尽 | `nodeId, attempts, durationMs, stackHash, cause` + stack |
| `node.failed.persist_error` | 失败落盘时 checkpoint 抛非取消异常 | `nodeId, cause`（状态保持原样，交由调度器决策） |
| `engine.submit.graphValidation` / `engine.submit.error` | `submit` 抛错 | `msg`（+ stack） |
| `engine.resume.error` | `resume` 抛错 | `msg`（+ stack） |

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
| 写冲突 | `persistCheckpoint` 用 `save(instance, loadedVersion)`，冲突抛 `OptimisticLockException` 且**不吞** | 自建 store 必须实现带 `expectedVersion` 的条件更新（`UPDATE ... WHERE version = ?`，影响 0 行即抛），否则等于放弃保护 |
| 冲突处置 | 框架**不内置自动重试**（`cancel()` 是唯一例外，见下） | 捕获后自行决策：重新派发 / 业务侧重试 `submit` / 放弃并记录 stale |
| 快照一致性 | `TaskInstance.mutateAndCheckpoint` 在实例锁内"改状态 + 落盘"，并行节点不会交错写 | 不要绕过框架直接 mutate `TaskInstance` |
| 并发容量 | 节点 worker 池由注入方持有（`longTaskExecutor`，`destroyMethod = "shutdown"`），`parallelism` 决定同时在跑的节点数，调度按空闲槽位补位；`submitAsync` 走引擎自有的守护 dispatch 池，不占 worker 池 | 池大小按节点吞吐规划；若提前 `shutdown` worker 池，未派发的节点不会被启动、整图判 FAILED 并输出 `graph.submitRejected` |
| 崩溃接管 | `submit` 幂等可重入：同 instance 再次提交 = 校验版本后从最新持久化状态续跑 | 检测到卡死后**直接改 StateStore** 把 RUNNING 节点重置为 PENDING，再派发到另一 JVM |
| `resume`/`retry`/`cancel` | 内部先 mutate 再写共享 store，随后立即进入本地调度 | **owner-only**：只对当前持有该实例的 JVM 调用；跨 JVM 改状态请直接操作 `StateStore`，不要走本接口 |
| 取消 | `cancel()` 写 `__cancel__` 标记，乐观锁冲突时**自动重试最多 5 次**（退避 `50ms × attempt`）；worker 在尝试开始前 / 落盘冲突时 / `ctx.cancellationRequested()` 三处感知 | 长耗时节点应主动轮询 `ctx.cancellationRequested()` —— `cancel` **不会中断正在执行的节点**，只在节点边界生效 |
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

抛错语义（`submit`/`resume` 会把未识别的异常包成 `RuntimeException`，demo 侧只需catch 边界异常）：

| 异常 | 抛出点 | 触发条件 |
| --- | --- | --- |
| `GraphValidationException` | `YamlGraphParser` | 缺 `version/id/entry`、节点 `id` 重复、边端点未知、有环、`name` 超长或含控制字符、`timeout` 非正整数毫秒、`backoff` 非 `FIXED/EXPONENTIAL` |
| `IncompatibleGraphVersionException` | `DagScheduler.checkVersion` | 续跑时 MAJOR 变化 |
| `IllegalStateException` | `DagScheduler.checkDefinition` | 同版本但 YAML 内容哈希变化 |
| `OptimisticLockException` | `StateStore.save(instance, expectedVersion)` | 落盘版本与期望不符（并发写 / 跨 JVM 抢占） |
| `TaskCancelledException` | `RetryExecutor.runNode`、`DagScheduler.persistCheckpoint` | 尝试开始前检测到取消，或写盘冲突后回查到 `__cancel__` |
| `CorruptedStateStoreException` | `JsonFileStateStore.load` | 快照 JSON 解析失败 |
| `IllegalArgumentException` | `DefaultLongTaskEngine` 各入口 | `instanceId` 不存在、`nodeId` 图中无匹配 |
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

### A.3 `State`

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

> 文档版本：与 `pom.xml` 的 `1.0.0` 对齐；代码基线为提交 `82b42b6` 之后的工作区清理（调用链由 `.codegraph/codegraph.db` 校验）。