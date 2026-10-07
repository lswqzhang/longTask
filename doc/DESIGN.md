# longTask — 设计方案与实现细节

> 一个用于长时任务的执行框架（Java，类 LangGraph）。DAG 流程由 YAML 声明；
> 引擎负责拓扑调度、并发执行、版本兼容、重试与持久化恢复。
> 提供 Spring Boot 自动装配与 JSON 文件型 `StateStore`，参考演示将 PPT 转为 HTML 并上传。

| 关键指标 | 值 |
| --- | --- |
| Java 运行时 | 21 |
| Spring Boot | 3.4 |
| Jackson YAML | 2.18.1 |
| Log4j2 | 2.24.1 |
| JUnit | 5.11.3 |
| Maven Modules | 5 |
| SPI 契约 | 3（`StateStore` / `NodeRegistry` / `VersionResolver`） |
| Demo 节点 | 10 |
| 集成测试 | 9 |
| 指数退避封顶 | 5 min（`MAX_BACKOFF_MS = 5L * 60L * 1000L`） |
| 当前版本 | `1.0-SNAPSHOT` |

---

## 目录

1. [模块结构](#1-模块结构)
2. [Demo 流程 DAG（flow.yaml）](#2-demo-流程-dagflowyaml)
3. [节点状态与转移](#3-节点状态与转移)
4. [引擎执行循环](#4-引擎执行循环)
5. [SPI 契约](#5-spi-契约)
6. [重试与退避](#6-重试与退避)
7. [持久化与恢复](#7-持久化与恢复)
8. [集成测试矩阵](#8-集成测试矩阵)
9. [配置（application.yml → LongTaskProperties）](#9-配置applicationyml--longtaskproperties)
10. [观测面](#10-观测面)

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
       │   (9 个节点)   │  │ -boot-starter  │  │       json         │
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
  - `LongTaskEngine`（接口）
  - `DefaultLongTaskEngine`（实现）
  - `DagScheduler` + `RetryExecutor`
  - `YamlGraphParser` + `YamlHash`
  - SPI：`StateStore`、`NodeRegistry`、`VersionResolver`
  - 模型：`StateGraph`、`GraphNode`、`GraphEdge`、`NodeResult`、`RetryPolicy`、`SemVer`、`State`、`TaskInstance`
  - 异常：`RetryableException`、`GraphValidationException`、`IncompatibleGraphVersionException`、`NodeNotFoundException`

### 1.2 `longtask-store-json`

- 包：`com.lswq.longtask.store.json`
- 依赖：`longtask-core` + Jackson JSR-310
- 产物：
  - `JsonFileStateStore`：一个 `.json` 文件对应一个 `TaskInstance`
  - 通过 `.tmp` + `Files.move(ATOMIC_MOVE)` 实现原子写入
  - `Snapshot` POJO ⇄ `TaskInstance` 双向映射
  - `listByStatus` 扫描 rootDir（仅适合小规模运维）

### 1.3 `longtask-spring-boot-starter`

- 包：`com.lswq.longtask.starter`
- 依赖：`longtask-core` + `longtask-store-json`
- 产物：
  - `LongTaskAutoConfiguration`（`@Configuration` + `@EnableConfigurationProperties`）
  - `LongTaskProperties`（`longtask.*`）
  - `SpringNodeRegistry`（type → `NodeExecutor` bean）
  - `ThreadPoolExecutor` Bean + `LongTaskEngine` Bean（均 `@ConditionalOnMissingBean`）

### 1.4 `longtask-demo`

- 包：`com.lswq.longtask.demo.{nodes, DemoRunner}`
- 依赖：`longtask-core` + `longtask-spring-boot-starter`
- 产物：
  - 9 个 demo `NodeExecutor`（PPT → HTML）
  - `flow.yaml`：PPT → extract → (并行) → insert → upload → HTML
  - `DemoRunner`（`CommandLineRunner`，由 `longtask.demo.enabled` 控制）
  - `BAD_CASE` Log4j2 Marker，用于关键错误路径

### 1.5 `longtask-test`

- 包：`com.lswq.longtask.test` + `.store`
- 依赖：`longtask-core` + `longtask-demo` + `spring-boot-starter-test`
- 产物：
  - `BaseEngineTest`（in-memory engine 装配）
  - `InMemoryStateStore`、`SimpleNodeRegistry`
  - 9 个测试类（详见 §8）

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

---

## 3. 节点状态与转移

每个节点的 `NodeStatus` 由框架在调度前后写入并随 `TaskInstance` 持久化。
FAILED 会传染：将后续未跑节点置 SKIPPED，整图 FAILED。

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> RUNNING: scheduler picks
    RUNNING --> SUCCESS: no exception
    RUNNING --> FAILED: retries exhausted / non-retryable
    RUNNING --> PENDING: retry attempt
    PENDING --> SKIPPED: sibling FAILED
    FAILED --> SKIPPED: downstream fan-out
    SUCCESS --> [*]
    FAILED --> [*]
    SKIPPED --> [*]
```

| 状态 | 下一状态 | 含义 |
| --- | --- | --- |
| `PENDING` | `RUNNING` | 初始状态；或被 `retry()` 重置。 |
| `RUNNING` | `SUCCESS` / `FAILED` | `NodeExecutor.execute()` 执行中；调用前持久化。 |
| `SUCCESS` | (终态) | 完成；下游节点因此变成就绪。 |
| `FAILED` | (终态) | 非 `RetryableException` 或重试耗尽；整图停止，下游置 SKIPPED。 |
| `SKIPPED` | (终态) | 因兄弟节点 FAILED 未被触发；或下游被父级 failed 跳过。 |

---

## 4. 引擎执行循环

`DagScheduler` 使用就绪队列 + `ExecutorService`：每次出队一批互不依赖的节点并行执行；任一节点失败立即短路。

```text
DefaultLongTaskEngine.submit():
  1. 读 YAML → YamlGraphParser.parse() → StateGraph
  2. YamlHash.sha256(yaml) 计算内容哈希
  3. store.load(instanceId)
       ├─ 存在 → checkVersion(stored, current)；更新 yamlHash/yamlPath/initial state
       └─ 不存在 → 新建 TaskInstance 并初始化所有节点为 PENDING
  4. scheduler.run(instance, graph)

DagScheduler.run():
  1. instance.overall = RUNNING；persist()
  2. pushReady() 把所有"上游全 SUCCESS"的节点入队
  3. LOOP:
       取出当前 ready 队列中的所有节点（一个 batch）
       batch 中每个节点：
         - if failed flag 已置位 → 置 SKIPPED + persist + countDown
         - else executor.submit(runNode(...))：
              - 成功 → pushReady() 把下游子节点推入 ready 队列
              - 异常 → failed.set(true)；log.error
         - 任何路径下 finally latch.countDown
       latch.await()，等待本批全部结束
       若 batch 为空 → 跳出
  4. failed ? markUnreachedAsSkipped + FAILED : allTerminal ? SUCCESS : FAILED
  5. instance.overall = ...；persist()
```

关键不变量：

- 每个节点的 `<Code>statusOf</Code>` 变化都立即 `persist()`，崩溃后可从任意中间状态恢复。
- 节点从 RUNNING → SUCCESS 后才把下游推入 ready；RUNNING → FAILED 后只置 `failed` 标志，由主循环把后续节点标 SKIPPED。
- `pushReady()` 跳过已是 `SUCCESS / RUNNING / SKIPPED / FAILED` 的节点，因此 `resume()` 只会跑 `PENDING` 节点。

---

## 5. SPI 契约

三处可替换点，全部通过 `@ConditionalOnMissingBean` 默认装配；测试模块提供不依赖 Spring 的纯内存实现。

| SPI | 方法 | 默认实现 | 替换为 |
| --- | --- | --- | --- |
| `StateStore` | `save / load / delete / listByStatus` | `JsonFileStateStore`（每实例一文件） | 任意 KV / DB 后端（Redis、JDBC…） |
| `NodeRegistry` | `get(type) / contains(type)` | `SpringNodeRegistry`（`ApplicationContext.getBeansOfType`） | 测试用纯手工 Map 注册表 |
| `VersionResolver` | `decide(stored, current) → ACCEPT \| WARN \| REJECT` | `DefaultVersionResolver`（跨 MAJOR 拒绝） | 项目特定的兼容规则 |

---

## 6. 重试与退避

仅 `RetryableException`（或其子类）触发按 `RetryPolicy` 退避重试；其它异常直接 FAILED，不重试。指数退避封顶 `MAX_BACKOFF_MS = 5min`，避免无限翻倍。

### 6.1 策略表

| RetryPolicy | 类型 | 退避序列（attempt 间间隔） |
| --- | --- | --- |
| `maxAttempts=1` | 无重试 | — |
| `maxAttempts=3, intervalMs=1000, FIXED` | 固定 | 1000, 1000 |
| `maxAttempts=3, intervalMs=1000, EXPONENTIAL` | 指数 | 1000, 2000 |
| `maxAttempts=5, intervalMs=2000, EXPONENTIAL` | 激进指数 | 2000, 4000, 8000, 16000 |

指数退避公式：`backoff = min(intervalMs × 2^(attempt-1), MAX_BACKOFF_MS)`，单次封顶 `Long.MAX_VALUE / 2` 防 `long` 溢出。

### 6.2 版本策略（`DefaultVersionResolver`）

| stored vs current | 决策 | 行为 |
| --- | --- | --- |
| 同 MAJOR + 同 MINOR + 同 PATCH | `ACCEPT` | 直接执行 |
| 同 MAJOR + MINOR/PATCH 不同 | `WARN` | 允许执行，日志 WARN |
| MAJOR 不同 | `REJECT` | 抛 `IncompatibleGraphVersionException` |

---

## 7. 持久化与恢复

`JsonFileStateStore` 每个 `TaskInstance` 一个 `{instanceId}.json`，通过 `.tmp` + 原子 rename 写入；提供 `listByStatus` 按整体状态枚举（适合小规模运维）。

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
  "updatedAt": "2026-10-06T01:24:01Z"
}
```

- 文件名清洗：`safeName(id)`，把 `[^\w.-]` 替换为 `_`，空 ID 视为 `_blank_`。
- 写入流程：`mapper.writeValue(tmp)` → `Files.move(tmp, target, ATOMIC_MOVE)`，失败回退到 `REPLACE_EXISTING`。
- 加载：JSON → `Snapshot.toInstance()` → `TaskInstance`。
- `delete`：`Files.deleteIfExists`，失败仅 WARN。
- `listByStatus`：扫描 rootDir 下所有 `.json`，按 `updatedAt` 排序。

### 7.2 恢复路径

`resume(id)`：

```text
store.load(id)
   └─ if absent → IllegalArgumentException
yamlPath = instance.yamlPath()
yaml = YamlHash.yamlText(yamlPath)
graph = parser.parse(yaml)
checkVersion(instance, graph)   // REJECT → IncompatibleGraphVersionException
scheduler.run(instance, graph)  // 跳过已是 SUCCESS/RUNNING/SKIPPED/FAILED 的节点
```

`retry(id, nodeId)`：

```text
store.load(id)
targetNode.status = PENDING
targetNode.error   = null
targetNode.attempts = 0
所有 RUNNING → PENDING(回退一致性)
store.save()
resume(id)   // 复用调度循环
```

---

## 8. 集成测试矩阵

`BaseEngineTest` 装配一个 `Executors.newFixedThreadPool(8)` + `InMemoryStateStore` + `SimpleNodeRegistry` 的轻量引擎，覆盖全流程、重试、并行、恢复、版本与 SPI 替换。

| 测试类 | 断言 |
| --- | --- |
| `FlowSuccessTest` | 所有节点 → `SUCCESS`；下游 `state` 被填充。 |
| `RetrySuccessTest` | 失败 2 次 → 第 3 次成功；整体 `SUCCESS`，`attempts=3`。 |
| `RetryTest` | 所有重试耗尽 → `FAILED`；下游 `SKIPPED`，`attempts=5`。 |
| `DagParallelTest` | `image_info` ‖ `aspose_restore` 时间重叠；`elapsed < 900ms`。 |
| `ResumeTest` | 篡改 `PENDING` → `resume()` 复用上游 `SUCCESS` 节点。 |
| `VersionCompatTest` | 同 MAJOR 允许；跨 MAJOR 抛 `IncompatibleGraphVersionException`。 |
| `YamlValidationTest` | 缺 `version`、有环、`id` 重复、非法 SemVer。 |
| `CustomStateStoreTest` | 注入的 `InMemoryStateStore` 被引擎使用。 |
| `LoggingTest` / `BadCaseLogTest` | `node.start / success / failed` SLF4J 事件；`BAD_CASE` Log4j2 Marker。 |

---

## 9. 配置（application.yml → LongTaskProperties）

| 属性 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `longtask.store.type` | string | `json` | JSON 文件 store（默认） |
| `longtask.store.json.path` | string | `./data/longtask` | `*.json` 实例的根目录 |
| `longtask.executor.core-pool-size` | int | `8` | worker 线程数 |
| `longtask.executor.max-pool-size` | int | `16` | worker 线程数 |
| `longtask.executor.queue-capacity` | int | `64` | 有界队列容量 |
| `longtask.default-timeout-ms` | duration | `60000` | 节点级 fallback 超时 |
| `longtask.default-retry.max-attempts` | int | `1` | 节点级 fallback 重试策略 |
| `longtask.demo.enabled` | bool | `true` | `DemoRunner` 开关 |

> `longtask.*` 通过 `@EnableConfigurationProperties(LongTaskProperties.class)` 注入；
> 所有 Bean 均 `@ConditionalOnMissingBean`，便于业务侧覆盖。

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
| `graph.start` | `DagScheduler.run` 入口 | `instanceId, graphId, graphVersion, nodes, parallelism` |
| `graph.success` | 整体 SUCCESS | `instanceId, graphId` |
| `graph.failed` | 整体 FAILED | `instanceId, graphId` |
| `graph.version_drift` | 同 MAJOR 但 MINOR/PATCH 不同 | `instanceId, stored, current` |
| `node.start` | `RetryExecutor.runNode` 每次尝试前 | `nodeId, attempt, timeoutMs, maxAttempts` |
| `node.success` | 节点 SUCCESS | `nodeId, attempt, durationMs` |
| `node.retry` | `RetryableException` 且还有重试次数 | `nodeId, attempt, nextAttempt, backoffMs, cause` |
| `node.failed` | 非重试异常 或 重试耗尽 | `nodeId, attempts, durationMs, stackHash, cause` |
| `engine.submit.graphValidation` | YAML 校验失败 | `msg` |
| `engine.submit.error` | 引擎 submit 异常 | `msg` + stack |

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
    Logger logger,             // SLF4J, 已绑定 MDC
    Map<String, Object> attrs  // 预留扩展
)
```

`LoggerFactory.getLogger("longtask.node." + nodeId)` 默认生成节点级 logger 名，便于按节点聚合日志。

---

## 附录 A：核心 API 速览

### A.1 `LongTaskEngine`

```java
public interface LongTaskEngine {
    TaskInstance submit(String yamlPath, String instanceId, State initial);
    Future<TaskInstance> submitAsync(String yamlPath, String instanceId, State initial);
    TaskInstance resume(String instanceId);
    TaskInstance retry(String instanceId, String nodeId);
    TaskInstance status(String instanceId);
    TaskInstance cancel(String instanceId);
}
```

### A.2 `NodeExecutor`

```java
@FunctionalInterface
public interface NodeExecutor {
    NodeResult execute(State state, NodeContext ctx) throws Exception;
}
```

`NodeResult`：

```java
record NodeResult(Map<String, Object> stateUpdates, boolean skipDownstream) {
    static NodeResult empty();    // 无更新，下游正常推进
    static NodeResult of(Map<String, Object> updates);
    static NodeResult success();
}
```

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

> 文档版本：与 `pom.xml` 当前快照对齐（`1.0-SNAPSHOT`）。
> 配套交互式文档见 `canvases/longtask-design.canvas.tsx`。