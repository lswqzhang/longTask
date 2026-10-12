# longTask 接入指南

> 面向**外部业务方**的接入文档：把 longTask 框架接入到自己的 Spring Boot 工程、
> 写自定义节点、定义流程 YAML、调用引擎 API、实现自定义 SPI、部署到集群。
> 框架内部设计与算法请见 [DESIGN.md](./DESIGN.md)。

| 当前版本 | `1.0.0` | Java | 21 | Spring Boot | 3.4 |
| --- | --- | --- | --- | --- | --- |

---

## 目录

1. [5 分钟接入](#1-5-分钟接入)
2. [核心概念](#2-核心概念)
3. [定义流程（flow.yaml）](#3-定义流程flowyaml)
4. [编写自定义节点](#4-编写自定义节点)
5. [State：跨节点共享状态](#5-state跨节点共享状态)
6. [调用引擎 API](#6-调用引擎-api)
7. [配置参考](#7-配置参考)
8. [自定义 SPI](#8-自定义-spi)
9. [集群部署契约](#9-集群部署契约)
10. [错误与异常处理](#10-错误与异常处理)
11. [观测面（Logging / MDC）](#11-观测面logging--mdc)
12. [附录](#12-附录)

---

## 1. 5 分钟接入

### 1.1 添加依赖

`longTask` 由 5 个 Maven 模块组成；外部业务方通常只需要引入 starter 即可：

```xml
<dependency>
    <groupId>com.lswq.longtask</groupId>
    <artifactId>longtask-spring-boot-starter</artifactId>
    <version>1.0.0</version>
</dependency>
```

starter 会自动引入：

| 传递依赖 | 作用 |
| --- | --- |
| `longtask-core` | 调度器、API、模型、YAML 解析 |
| `longtask-store-json` | 默认 `JsonFileStateStore`（每实例一个 `.json`） |

如果需要换掉默认的 JSON 存储（例如接到 Redis / JDBC），不要引入 `longtask-store-json`，只引 `longtask-core`，然后实现自己的 `StateStore`（见 §8.1）。

### 1.2 最少配置

```yaml
# application.yml
longtask:
  store:
    type: json
    json:
      path: /var/lib/myapp/longtask
  executor:
    core-pool-size: 8
    max-pool-size: 16
    queue-capacity: 64
  default-timeout-ms: 60000
  default-retry:
    max-attempts: 1
    interval-ms: 1000
    backoff: FIXED
```

启动后，框架会自动装配：`StateStore` / `NodeRegistry` / `LongTaskEngine` / `ThreadPoolExecutor` 四个 Bean。

### 1.3 第一个节点

```java
@Component("helloNode")              // bean 名 = flow.yaml 中 type 字段
public class HelloNode implements NodeExecutor {

    @Override
    public NodeResult execute(State state, NodeContext ctx) {
        String name = state.get("name");               // 读初始 / 上游写入的 state
        state.put("greeting", "Hello, " + name + "!"); // 写共享 state
        return NodeResult.empty();                     // 下游正常推进
    }
}
```

### 1.4 第一个流程

```yaml
# resources/flow.yaml
version: "1.0.0"
id: hello-flow
name: Hello
entry: hello
nodes:
  - id: hello
    type: helloNode                   # 对应 @Component("helloNode")
    timeout: 30000
edges: []                              # 单节点, 无下游
```

### 1.5 第一次调用

```java
@RestController
public class HelloController {

    private final LongTaskEngine engine;

    public HelloController(LongTaskEngine engine) {
        this.engine = engine;
    }

    @PostMapping("/hello")
    public String run(@RequestParam String instanceId, @RequestParam String name) {
        State init = new State().put("name", name);
        TaskInstance ti = engine.submit("classpath:flow.yaml", instanceId, init);
        return ti.overall().name();    // SUCCESS / FAILED
    }
}
```

到这里，你已经能跑通一个最小闭环：HTTP 入口 → 框架调度节点 → 节点读 / 写 state → 返回整体状态。

---

## 2. 核心概念

| 概念 | 说明 |
| --- | --- |
| **Flow / Graph** | 一个 YAML 描述的有向无环图（DAG），定义节点和边。 |
| **Node** | 一个工作单元，对应一个 `NodeExecutor` Spring bean。 |
| **TaskInstance** | 一次流程执行实例：持久化的"运行态"。 |
| **State** | 跨节点共享的 `Map<String,Object>` 状态；节点通过 `state.put/get` 读写。 |
| **NodeStatus** | `PENDING / RUNNING / SUCCESS / FAILED / SKIPPED`，每个节点一个。 |
| **RetryPolicy** | 节点级重试策略；只有 `RetryableException` 才会触发重试。 |
| **StateStore** | 持久化 SPI；默认 JSON 文件实现，可替换为 Redis / JDBC / Etcd 等。 |
| **LongTaskEngine** | 框架入口；提供 submit / resume / retry / status / cancel 五种操作。 |

### 2.1 节点生命周期

```
PENDING ──▶ RUNNING ──▶ SUCCESS    (无异常, 或被重试到成功)
                  │
                  ├──▶ FAILED       (非 RetryableException, 或重试耗尽)
                  │
                  └──▶ PENDING      (重试一次, attempt+1)

PENDING ──▶ SKIPPED   (兄弟节点 FAILED, 整图短路)
```

整体任务状态：

```
[NEW] ──▶ RUNNING ──▶ SUCCESS | FAILED
                 │
                 └──▶ FAILED     (任何节点 FAILED, 整图 FAILED)
```

### 2.2 单 JVM 拥有原则

`LongTaskEngine` 的所有方法都假定**调用方 JVM 是该 instance 的当前拥有者**。
集群下，业务侧必须保证同一时间只有一个 JVM 调用本接口（详见 §9）。

---

## 3. 定义流程（flow.yaml）

### 3.1 完整 schema

```yaml
version: "1.0.0"           # 必填, SemVer
id: my-flow                # 必填, 全局唯一
name: 我的流程              # 选填, 可读名
entry: start               # 必填, 入口节点 id

nodes:                      # 必填, 至少 1 个
  - id: start               # 必填, 节点 id, 在图内唯一
    name: 开始              # 选填
    type: myStartNode       # 必填, 对应 Spring bean 名(@Component("myStartNode"))
    timeout: 30000          # 选填, 默认 longtask.default-timeout-ms
    retry:                  # 选填, 默认 { maxAttempts: 1 }
      maxAttempts: 3
      intervalMs: 1000
      backoff: EXPONENTIAL  # FIXED | EXPONENTIAL

edges:                      # 必填, 可为空
  - { from: start, to: next }
  - { from: next,  to: end  }
```

### 3.2 并行 / Fan-out

DAG 中一个节点可有多个出边 —— 它们会**并发执行**：

```yaml
edges:
  - { from: split, to: branch_a }
  - { from: split, to: branch_b }   # 与 branch_a 并行
  - { from: branch_a, to: join }
  - { from: branch_b, to: join }    # join 等待两个分支都 SUCCESS
```

合并点（join）的节点只有在所有上游 SUCCESS 后才 RUNNING。

### 3.3 重试策略

| 字段 | 取值 | 说明 |
| --- | --- | --- |
| `maxAttempts` | `int >= 1` | 总尝试次数（首次 + 重试）。`1` = 不重试。 |
| `intervalMs` | `long >= 0` | 退避基准毫秒。 |
| `backoff` | `FIXED` / `EXPONENTIAL` | 指数退避封顶 5 分钟（`MAX_BACKOFF_MS = 300000`）。 |

**只有 `RetryableException` 才会按此策略重试；其它异常直接 `FAILED`，不重试。**

```java
throw new RetryableException("下游服务暂不可用, 稍后重试");
```

### 3.4 校验

`flow.yaml` 解析时会校验：

- 无环（DAG）
- `id` 唯一
- `entry` 必须存在
- 所有 `from` / `to` 引用的节点必须存在
- `version` 必须符合 `SemVer`（`MAJOR.MINOR.PATCH`）

任一不满足抛 `GraphValidationException`，不会创建 instance。

---

## 4. 编写自定义节点

### 4.1 接口

```java
@FunctionalInterface
public interface NodeExecutor {
    NodeResult execute(State state, NodeContext ctx) throws Exception;
}
```

### 4.2 节点上下文 `NodeContext`

```java
record NodeContext(
    String instanceId,      // 流程实例 id
    String graphId,         // 流程定义 id (flow.yaml 中的 id)
    SemVer graphVersion,    // 流程定义版本
    String nodeId,          // 当前节点 id
    int attempt,            // 当前是第几次尝试 (1-based)
    Duration timeout,       // 节点级超时
    Logger logger,          // SLF4J, 已绑定 MDC (instanceId / graphId / nodeId / attempt)
    Map<String, Object> attrs // 预留扩展
) { ... }
```

### 4.3 返回值 `NodeResult`

```java
record NodeResult(Map<String, Object> stateUpdates, boolean skipDownstream) {
    static NodeResult empty();           // 无 state 写入, 下游正常推进
    static NodeResult of(Map updates);   // 写入 state, 下游正常推进
    static NodeResult success();         // 同 empty()
}
```

当 `skipDownstream = true` 时，下游所有节点会被标 `SKIPPED`，整图仍 `SUCCESS`。可用于条件分支路由。

### 4.4 抛异常

| 异常 | 行为 |
| --- | --- |
| 不抛 | 节点 `SUCCESS` |
| `RetryableException` | 按 `RetryPolicy` 退避重试；耗尽后 `FAILED` |
| 其它 `RuntimeException` | 立即 `FAILED`，不重试 |
| `Error` | 同上，立即 `FAILED` |

推荐：所有"瞬时错误"（网络抖动、对端繁忙、限流）抛 `RetryableException`；所有"业务错误"（参数非法、上游缺失）抛普通 `RuntimeException`，让 FAILED 信号快速传递。

### 4.5 完整示例

```java
@Component("uploadFileNode")
public class UploadFileNode implements NodeExecutor {

    @Override
    public NodeResult execute(State state, NodeContext ctx) throws Exception {
        // 1. 读上游写入的 state
        String filePath = state.get("filePath");
        if (filePath == null) {
            throw new IllegalStateException("filePath missing");  // 业务错误, 不重试
        }

        // 2. 读取重试信息
        if (ctx.attempt() == 1) {
            throw new RetryableException("simulated transient failure");
        }

        // 3. 干活 + 写回 state
        String url = doUpload(filePath);
        state.put("uploadedUrl", url);

        // 4. 返回结果
        return NodeResult.empty();
    }

    private String doUpload(String path) { /* ... */ return "https://cdn/..."; }
}
```

---

## 5. State：跨节点共享状态

### 5.1 数据结构

`State` 是一个**线程安全**的 `Map<String, Object>`：

```java
public final class State {
    public <T> T get(String key);          // 取值, 缺省 null
    public State put(String key, Object value);
    public State putAll(Map<String, Object> values);
    public boolean contains(String key);
    public Set<String> keys();
    public Map<String, Object> snapshot(); // 不可变快照, 用于持久化
}
```

### 5.2 生命周期

| 时刻 | State 来源 |
| --- | --- |
| `submit(id, initial)` | `initial.snapshot()` 写入新建 TaskInstance |
| `resume(id)` | 从 `StateStore.load(id).state()` 反序列化得到 |
| 节点写入 | `state.put("k", v)` |
| 每次节点 RUNNING 前 | `state` 被快照并 persist 到 `StateStore` |
| 节点 SUCCESS 后 | 新写入的 state 字段被合并进 TaskInstance.state |

### 5.3 大小与序列化

`State` 通过 Jackson 序列化为 `TaskInstance.Snapshot.state`，**因此 value 必须是 Jackson 可序列化的**：

- ✅ String / Number / Boolean / List / Map / POJO（带 getter/setter 或 record）
- ❌ Lambda / `ThreadLocal` / 不可序列化对象（如 `java.nio.channels.SocketChannel`）

如果 value 是大对象（例如一个完整 PPT 二进制），建议只存 `byte[]` 或外部存储路径（`s3://...`），不要直接塞 `State`。

---

## 6. 调用引擎 API

`LongTaskEngine` 是唯一对外入口，所有 Bean 通过 Spring 注入：

```java
public interface LongTaskEngine {

    /** 阻塞至完成, 返回最终 TaskInstance. */
    TaskInstance submit(String yamlPath, String instanceId, State initial);

    /** 异步提交. */
    Future<TaskInstance> submitAsync(String yamlPath, String instanceId, State initial);

    /** 从持久化恢复并续跑 (从 PENDING 节点继续). */
    TaskInstance resume(String instanceId);

    /** 单节点重跑并续下游 (该节点 + 下游会被重置为 PENDING). */
    TaskInstance retry(String instanceId, String nodeId);

    /** 查询当前状态 (不触发执行). */
    TaskInstance status(String instanceId);

    /** 取消 (整体置 FAILED, 写入 __cancel__ 标记, 不中断正在跑的节点). */
    TaskInstance cancel(String instanceId);
}
```

### 6.1 提交（submit / submitAsync）

```java
// 阻塞
TaskInstance ti = engine.submit("classpath:flow.yaml", "order-2025-001",
        new State().put("inputPath", "/data/in.pptx"));
assert ti.overall() == NodeStatus.SUCCESS;

// 异步
Future<TaskInstance> f = engine.submitAsync("classpath:flow.yaml", "order-2025-002", init);
TaskInstance ti = f.get(5, TimeUnit.MINUTES);
```

**幂等性**：`submit` 是幂等可重入的 —— 同一 `instanceId` 多次提交效果是"读最新持久化状态 + 从 PENDING 节点续跑"。配合集群派发器可安全做 redelivery。

### 6.2 查询（status）

```java
TaskInstance ti = engine.status("order-2025-001");
// ti.overall(), ti.statusOf("nodeId"), ti.attemptsOf("nodeId"), ti.errorOf("nodeId")
// 不触发任何执行, 纯读取.
```

### 6.3 重跑指定节点（retry）

```java
// 把 nodeId 及其下游所有节点重置为 PENDING, 然后 resume.
TaskInstance ti = engine.retry("order-2025-001", "upload_image");
```

适用场景：上游业务侧发现某节点产物有问题，重新触发该节点 + 下游；上游已 SUCCESS 的节点保留状态不被重算。

### 6.4 取消（cancel）

```java
engine.cancel("order-2025-001");
// 整图置 FAILED, 写入 instance.errorOf("__cancel__") = "cancelled by user"
// 不强制中断正在跑的节点 —— 节点仍会跑完, 但其结果不再推进下游.
```

**注意**：`cancel` 是"软取消"。如果需要硬中断，配合节点的 `timeout`（超时即 FAILED）或在节点内自行检查 `Thread.interrupted()`。

### 6.5 续跑（resume）

```java
TaskInstance ti = engine.resume("order-2025-001");
// 从 StateStore 加载 instance, 重新解析 yamlPath 指向的 YAML,
// 校验 graph 版本兼容 (VersionResolver), 然后从所有 PENDING 节点续跑.
// 已 SUCCESS / RUNNING / FAILED / SKIPPED 的节点不会被重算.
```

适用场景：

- JVM 在节点中途崩溃，重启后从持久化恢复。
- 集群下把 instance 派发到另一 JVM 续跑（owner 转移）。

---

## 7. 配置参考

完整配置（`application.yml` → `LongTaskProperties`）：

| 属性 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `longtask.store.type` | string | `json` | `json`（默认，使用 `JsonFileStateStore`），或 `custom`（业务方提供 `StateStore` Bean）。 |
| `longtask.store.json.path` | string | `./data/longtask` | `JsonFileStateStore` 根目录；不存在会自动创建。 |
| `longtask.executor.core-pool-size` | int | `8` | worker 线程数（unused，保留兼容）。 |
| `longtask.executor.max-pool-size` | int | `16` | worker 线程池大小。 |
| `longtask.executor.queue-capacity` | int | `64` | 任务队列容量（unused，保留兼容）。 |
| `longtask.default-timeout-ms` | duration | `5min` | 节点级 fallback 超时。 |
| `longtask.default-retry.max-attempts` | int | `1` | 节点级 fallback 重试次数。 |
| `longtask.default-retry.interval-ms` | long | `1000` | 退避基准毫秒。 |
| `longtask.default-retry.backoff` | string | `FIXED` | `FIXED` / `EXPONENTIAL`。 |

YAML 内**节点级**配置会覆盖这些默认值：

```yaml
nodes:
  - id: foo
    type: myNode
    timeout: 30000          # 覆盖 default-timeout-ms
    retry:                  # 覆盖 default-retry
      maxAttempts: 3
      intervalMs: 1000
      backoff: EXPONENTIAL
```

---

## 8. 自定义 SPI

三个 SPI 都是 `public interface`，业务方可以替换：

| SPI | 何时需要替换 |
| --- | --- |
| `StateStore` | 集群部署 / 接到 Redis / JDBC / Etcd 等共享存储 |
| `NodeRegistry` | 非 Spring 场景 / 跨应用复用节点 / 灰度发布 |
| `VersionResolver` | 自定义版本兼容策略（默认 strict：跨 MAJOR 拒绝） |

所有 Bean 都有 `@ConditionalOnMissingBean`，**只要业务方提供了同名 Bean，自动装配就跳过默认实现**。

### 8.1 自定义 `StateStore`（集群关键）

默认 `JsonFileStateStore` **仅适合单 JVM / 单机开发**。生产集群必须实现乐观锁版的 `StateStore`。

```java
public interface StateStore {

    /** 无条件持久化（保留兼容, 不强制乐观锁） */
    void save(TaskInstance instance);

    /** 带版本校验的持久化 —— 集群实现必须覆盖本方法. */
    default void save(TaskInstance instance, long expectedVersion) {
        save(instance);
    }

    Optional<TaskInstance> load(String instanceId);
    void delete(String instanceId);
    List<TaskInstance> listByStatus(NodeStatus status);
}
```

**集群实现的契约**：

1. 必须覆盖 `save(TaskInstance, long expectedVersion)`，使用 `UPDATE ... WHERE instance_id=? AND version=?` 形式的条件更新；
2. 当 `WHERE version=?` 影响行数为 0 时，**抛 `OptimisticLockException`**（不要抛 `RuntimeException`）；
3. 加载时把数据库的 `version` 列回写到 `TaskInstance.version` 和 `loadedVersion` 两个字段；
4. 写入成功后，把新版本号回写到 `TaskInstance.version`。

**JDBC 参考实现骨架**：

```java
@Component
public class JdbcStateStore implements StateStore {

    private final JdbcTemplate jdbc;

    @Override
    public void save(TaskInstance instance, long expectedVersion) {
        int rows = jdbc.update(
            "UPDATE longtask_instance SET version=?, status=?, state=?, node_status=?, " +
            "node_attempts=?, node_errors=?, updated_at=? " +
            "WHERE instance_id=? AND version=?",
            instance.version() + 1,                          // 框架已 touch()
            instance.overall().name(),
            toJson(instance.state().snapshot()),
            toJson(instance.nodeStatusMap()),
            toJson(instance.nodeAttempts()),
            toJson(instance.nodeErrors()),
            Timestamp.from(instance.updatedAt()),
            instance.instanceId(),
            expectedVersion);
        if (rows == 0) {
            throw new OptimisticLockException(instance.instanceId(),
                    expectedVersion, currentVersion(instance.instanceId()));
        }
    }

    @Override
    public Optional<TaskInstance> load(String instanceId) {
        // SELECT * WHERE instance_id=? → 反序列化为 TaskInstance
        // 记得 ti.setVersion(version); ti.setLoadedVersion(version);
    }
    // ... delete / listByStatus 略
}
```

### 8.2 自定义 `NodeRegistry`

```java
public interface NodeRegistry {
    NodeExecutor get(String type);
    boolean contains(String type);
}
```

默认 `SpringNodeRegistry` 通过 `ApplicationContext.getBeansOfType(NodeExecutor.class)` 收所有节点 Bean。
需要自定义时（比如跨 JAR 复用节点、灰度路由），实现并注册为 Spring Bean 即可。

### 8.3 自定义 `VersionResolver`

```java
public interface VersionResolver {
    VersionDecision decide(SemVer stored, SemVer current);
}
```

返回 `ACCEPT` / `WARN` / `REJECT`：
- `ACCEPT`：直接执行，不打日志。
- `WARN`：执行，但打 WARN 日志（用于 MINOR / PATCH 兼容）。
- `REJECT`：抛 `IncompatibleGraphVersionException`。

默认实现严格策略：跨 MAJOR → REJECT；同 MAJOR → WARN/ACCEPT。

---

## 9. 集群部署契约

longTask 定位为**长任务执行 JAR**，**不内置服务化组件**（无 leader / 无心跳 / 无派发）。集群部署需要业务侧提供：

### 9.1 必备基础设施

| 组件 | 作用 | 谁提供 |
| --- | --- | --- |
| 共享 `StateStore` | 跨 JVM 持久化 + 乐观锁 | 业务侧实现（参考 §8.1） |
| 派发器 | 决定哪个 JVM 持有哪个 instance | 业务侧（消息队列 / DB poll / RPC） |
| 失败检测 | 检测到 instance 卡死时重派发 | 业务侧 |

### 9.2 单 JVM 拥有原则

> 一个 `TaskInstance` 从开始到结束由**同一 JVM**负责；不同 JVM 之间不会协调同一个实例。
> 业务侧必须保证同一时间只有一个 JVM 调用 `LongTaskEngine` 的任何方法。

### 9.3 典型架构

```
                ┌──────────┐
                │ Producer │
                └────┬─────┘
                     │ 写入 instanceId
                     ▼
            ┌─────────────────┐
            │  Message Queue  │
            └────┬────────┬───┘
                 │        │
       (派发到)   ▼        ▼  (派发到)
       ┌────────────┐  ┌────────────┐
       │  JVM-A     │  │  JVM-B     │
       │  Engine    │  │  Engine    │
       └─────┬──────┘  └──────┬─────┘
             │                │
             ▼                ▼
       ┌─────────────────────────┐
       │   Shared StateStore     │  ← JDBC / Redis / Etcd
       │   (带乐观锁)             │
       └─────────────────────────┘
```

### 9.4 派发协议（推荐）

1. **Producer** 把 `(yamlPath, instanceId, initialState)` 投递到 MQ；
2. **Consumer** 拉取消息后调用 `engine.submit(...)`：
   - 如果 instance 已被另一 JVM 持有（RUNNING 状态超时），先在 `StateStore` 上把 `RUNNING → PENDING`，再调 `submit` 续跑；
   - 如果 `submit` 抛 `OptimisticLockException`，重新拉取最新 instance 后再尝试；
3. **失败检测器**（独立线程）扫描 `StateStore`：发现 `updatedAt` 距今 > N 分钟的 RUNNING instance → 视为卡死，重置为 PENDING 并重新派发。

### 9.5 submit 的幂等可重入性

```text
JVM-A 收到 instance-X, 加载 (version=N), 开始执行, 中途崩溃.
    ↓
业务侧检测到卡死, 在 StateStore 上将 RUNNING 节点重置为 PENDING.
    ↓
业务侧把 instance-X 派发到 JVM-B.
    ↓
JVM-B 调 engine.submit(...) → 加载 (version=M > N) → 续跑.
```

`submit` 是幂等的：同一 instance 多次提交，效果是"读最新持久化状态 → 从 PENDING 节点续跑"。

### 9.6 retry / resume / cancel 是 owner-only

这三个方法**假定调用 JVM 是当前 owner**。跨 JVM 调用应直接通过 `StateStore` 修改 `overall` 或节点状态，**不通过本接口**。

---

## 10. 错误与异常处理

### 10.1 异常清单

| 异常 | 触发时机 | 处理建议 |
| --- | --- | --- |
| `RetryableException` | 节点主动抛出 | 框架按 `RetryPolicy` 重试；不必捕获。 |
| `GraphValidationException` | flow.yaml 校验失败 | 业务侧修复 YAML；提交前可在 CI 阶段校验。 |
| `IncompatibleGraphVersionException` | resume 时 stored / current 跨 MAJOR | 业务侧发新版 instance 处理；旧 instance 标记废弃。 |
| `NodeNotFoundException` | flow.yaml 的 `type` 找不到对应 bean | 检查 `@Component("xxx")` 名与 YAML 一致。 |
| `OptimisticLockException` | `StateStore.save(instance, v)` 版本冲突 | 重新 `load` 后再 `submit`；或派发到另一 JVM。 |
| `TaskCancelledException` | 节点检测到 instance 已被 cancel | 节点可提前退出，避免浪费资源。 |
| `IllegalArgumentException` | `submit` 找不到 instance, `resume` 缺 yamlPath | 检查调用参数。 |

### 10.2 框架不自动重试 `OptimisticLockException`

这是**业务侧的职责**，因为重试策略与消息层的语义相关：

```java
try {
    engine.submit(yamlPath, instanceId, init);
} catch (OptimisticLockException e) {
    // 策略 1: 同 JVM 内重试 (max 3 次, 指数退避)
    // 策略 2: 重新拉取最新 instance, 重新派发到另一 JVM
    // 策略 3: 标记 stale, 走告警 / 死信
}
```

---

## 11. 观测面（Logging / MDC）

框架节点级日志通过 SLF4J 输出，关键 MDC 字段：

| MDC key | 含义 |
| --- | --- |
| `instanceId` | TaskInstance id |
| `graphId` | flow.yaml 的 id |
| `graphVersion` | flow.yaml 的 version |
| `nodeId` | 当前节点 id |
| `attempt` | 当前 attempt（1-based） |

logback / log4j2 配 `%X{instanceId}` / `%X{nodeId}` 即可在日志中自动带出。

### 11.1 关键日志事件

| 事件 | 触发时机 | 字段 |
| --- | --- | --- |
| `graph.start` | `DagScheduler.run` 入口 | instanceId, graphId, graphVersion |
| `graph.success` | 整体 SUCCESS | instanceId, graphId |
| `graph.failed` | 整体 FAILED | instanceId, graphId |
| `graph.version_drift` | 同 MAJOR 但 MINOR/PATCH 不同 | instanceId, stored, current |
| `node.start` | RetryExecutor 每次尝试前 | nodeId, attempt, timeoutMs, maxAttempts |
| `node.success` | 节点 SUCCESS | nodeId, attempt, durationMs |
| `node.retry` | RetryableException 且还有重试次数 | nodeId, attempt, nextAttempt, backoffMs, cause |
| `node.failed` | 重试耗尽 / 非重试异常 | nodeId, attempts, durationMs, stackHash, cause |

### 11.2 自定义 logger 名

`NodeContext.logger` 字段默认通过 `LoggerFactory.getLogger("longtask.node." + nodeId)` 生成，
便于在 logback 中按节点聚合日志：

```xml
<!-- logback-spring.xml -->
<logger name="longtask.node.upload_image" level="INFO"/>
```

---

## 12. 附录

### 12.1 完整节点示例（含线程上下文清理）

```java
import com.lswq.longtask.api.exception.RetryableException;
import com.lswq.longtask.api.model.NodeResult;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.scheduler.NodeContext;
import com.lswq.longtask.scheduler.NodeExecutor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;
import org.springframework.stereotype.Component;

@Component("convertPptNode")
public class ConvertPptNode implements NodeExecutor {

    private static final Logger log = LogManager.getLogger(ConvertPptNode.class);

    @Override
    public NodeResult execute(State state, NodeContext ctx) throws Exception {
        ThreadContext.put("instanceId", ctx.instanceId());
        ThreadContext.put("nodeId", ctx.nodeId());
        try {
            String in = state.get("inputPath");
            if (in == null) {
                throw new IllegalStateException("inputPath missing in state");
            }
            log.info("convert.start input={}", in);

            String out = doConvert(in);            // 业务调用
            if (out == null) {
                throw new RetryableException("convert returned null, retry");
            }

            state.put("htmlPath", out);
            log.info("convert.success out={}", out);
            return NodeResult.empty();
        } finally {
            ThreadContext.clearAll();              // 线程上下文清理, 避免污染线程池
        }
    }

    private String doConvert(String input) {
        // 实际业务
        return "/tmp/" + System.currentTimeMillis() + ".html";
    }
}
```

### 12.2 完整 flow.yaml 示例（带并行 / 重试）

```yaml
version: "1.0.0"
id: order-fulfillment
name: 订单履约
entry: validate

nodes:
  - id: validate
    name: 校验订单
    type: validateOrderNode
    timeout: 10000

  - id: charge
    name: 收款
    type: chargeCardNode
    timeout: 30000
    retry:
      maxAttempts: 3
      intervalMs: 2000
      backoff: EXPONENTIAL

  - id: reserve_stock
    name: 锁库存
    type: reserveStockNode
    timeout: 15000
    retry:
      maxAttempts: 5
      intervalMs: 1000
      backoff: FIXED

  - id: ship
    name: 发货
    type: shipGoodsNode
    timeout: 60000

  - id: notify
    name: 通知用户
    type: notifyUserNode

edges:
  - { from: validate,      to: charge         }
  - { from: validate,      to: reserve_stock  }   # 收款与锁库存并行
  - { from: charge,        to: ship           }
  - { from: reserve_stock, to: ship           }   # ship 等待两者都 SUCCESS
  - { from: ship,          to: notify         }
```

### 12.3 故障注入调试小技巧

写一个状态字段作为"开关"：

```java
@Component("myNode")
public class MyNode implements NodeExecutor {
    @Override
    public NodeResult execute(State state, NodeContext ctx) {
        if (Boolean.TRUE.equals(state.get("forceFail"))) {
            throw new RetryableException("forced failure for testing");
        }
        // ...
    }
}
```

调用时：

```java
State init = new State().put("forceFail", true);
engine.submit(yamlPath, "test-001", init);   // 会自动重试, 便于验证 retry 路径
```

### 12.4 与已有框架的边界

| 你可能想用的 | longTask 提供 | 业务侧提供 |
| --- | --- | --- |
| DAG 调度 / 并行 | ✅ | — |
| 节点级重试 / 退避 | ✅ | — |
| 持久化恢复 | ✅（JSON 文件 / 自定义 SPI） | 集群存储（Redis / JDBC） |
| 服务化 / 派发 / 心跳 | ❌ | ✅ 必提供 |
| 工作流可视化后台 | ❌ | ✅ 基于 `StateStore.listByStatus` 自己实现 |
| 定时触发 / Cron | ❌ | ✅ 用 Quartz / Spring Scheduling 触发 `engine.submit` |

---

> 文档版本：`1.0.0`，与 `pom.xml` 当前快照对齐。
> 配套：内部设计见 [DESIGN.md](./DESIGN.md)，可运行示例见 `longtask-demo/`。
