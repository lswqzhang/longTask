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
    max-pool-size: 16        # 唯一生效的线程池参数（节点 worker 线程数 = 调度 parallelism）
  default-timeout: 60000     # 未声明 timeout 的节点的缺省超时（毫秒；也可写 60s / 5m）
  default-retry:             # 未声明 retry 的节点的缺省重试策略
    max-attempts: 1
    interval-ms: 1000
    backoff: FIXED
```

启动后，框架会自动装配六个 Bean：`StateStore` / `VersionResolver` / `NodeRegistry` / `YamlGraphParser` / `ThreadPoolExecutor` / `LongTaskEngine`（均 `@ConditionalOnMissingBean`，可逐个覆盖）。
其中 `YamlGraphParser` 承载上面两项缺省值 —— 覆盖它即可换掉全局 `default-timeout` / `default-retry`。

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
        TaskInstance ti = engine.submit(flowPath, instanceId, init);
        return ti.overall().name();    // SUCCESS / FAILED
    }

    /** 引擎按**文件系统绝对路径**读取 YAML，不解析 Spring 的 `classpath:` 前缀。 */
    private String flowPath() throws IOException {
        return new ClassPathResource("flow.yaml").getFile().toPath().toString();
    }
}
```

> `LongTaskEngine` 的 `yamlPath` 参数会被 `YamlHash.yamlText` 交给 `Files.readString(Path.of(...))`，
> 因此**必须是一个真实存在的路径**；`classpath:flow.yaml` 这类 Spring 资源名会直接抛 `RuntimeException`。
> 上面用 `ClassPathResource(...).getFile()` 转换（demo 就是这么做的），
> 但注意它在 `flow.yaml` 被打进 jar 内、未解压时会失败 —— 生产建议把流程 YAML 落在容器文件系统上并传绝对路径。
> 另外 `resume()` 依赖持久化的 `yamlPath` 字段重新加载同一份文件，该路径必须在重启后仍然有效。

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
| **LongTaskEngine** | 框架入口；提供 submit / submitAsync / resume / retry / status / cancel 六种操作。 |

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
    timeout: 30000          # 选填, 缺省取 longtask.default-timeout（默认 5min；按每次尝试强制执行，见 §6.6）
    retry:                  # 选填, 缺省取 longtask.default-retry.*（默认 maxAttempts=1, 不重试）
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

合并点（join）的节点只有在所有**激活的**上游 SUCCESS 后才 RUNNING（无条件边恒为激活）。
若某上游因条件不满足被 `SKIPPED`，它不会永久卡住 join —— 规则见 §3.5。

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

- 无环（DAG，Kahn 算法，报出成环节点）
- `id` 唯一、`version` / `id` / `entry` 必填
- `entry` 及所有 `from` / `to` 引用的节点必须存在
- `version` 必须符合 `SemVer`（`MAJOR.MINOR.PATCH`）
- 节点 `type` 必填；`name` 长度 ≤ 64 且不含 `\r\n\t` 控制字符
- `timeout` 必须是**正整数毫秒**（不接受 `30s` 这类字符串）
- `retry.backoff` 只能是 `FIXED` / `EXPONENTIAL`

任一不满足抛 `GraphValidationException`，不会创建 instance。

条件边还会校验 `whenStateKey` 与 `whenStateEquals` 必须成对出现（缺一即 `IllegalArgumentException`）。

### 3.5 条件路由（可选边）

边可以带条件，只有条件成立时该边才"激活"，未激活分支上的节点会被置 `SKIPPED`，且**不影响整图 SUCCESS**：

```yaml
nodes:
  - { id: check,    type: qualityCheckNode }     # 负责把 publicationDecision 写进 State
  - { id: publish,  type: publishNode }
  - { id: fallback, type: fallbackNode }

edges:
  - from: check
    to: publish
    condition: { stateKey: publicationDecision, equals: PASS }
  - from: check
    to: fallback
    condition: { stateKey: publicationDecision, equals: FAIL }
```

- 判定规则：`String.valueOf(state.get(stateKey)).equals(equals)` —— 注意是**字符串比较**，`true` / `TRUE` / 数字都按 `String.valueOf` 后的文本比对。
- 也支持简写 `when: <stateKey>` 配合同边的 `equals`；`condition:` 对象形式要求 `stateKey` 与 `equals` 都给出。**当前解析器只实装了 `condition:` 对象形式**：顶层 `when` 会被读取但顶层 `equals` 无人消费，简写写法必然抛 `edge.when requires equals`（已登记待办 L6，在那之前请勿依赖简写）。
- 上游节点必须**先把决策键写进 State**（用 `NodeResult.of(Map)` 或直接 `state.put`），否则边判定时该键为 `null`，所有条件边都不激活，节点会被整体剪枝 —— 此时整图仍可能是 `SUCCESS`（`SKIPPED` 算终态），所以框架在剪枝点打 `graph.branchPruned` WARN，逐条写明「要求 `state[k]='PASS'`，但该键从未被写入」。**上线前务必给这条 WARN 配告警。**
- 汇聚点语义（M3 起为"死分支精确传播"，旧"替代上游结构可达"规则已删除）：节点的每条**活跃**上游边要么已 `SUCCESS`、要么是被剪枝的 `SKIPPED`（无失败标记，"该分支无人再走"），且至少一条活跃上游 `SUCCESS`（水流到达过），节点才点火。死分支的纯下游（如无条件边的源头被剪）由 `markInactiveBranches` **级联剪枝**（WARN 带 `upstreamPruned=true`），不会留下永远 PENDING 的节点把零 FAILED 的整图判成 FAILED。注意菱形汇聚的点火时机：兄弟分支**剪枝落定后**下游才放行，不再在它还是 PENDING 时抢跑。
- demo 的 `flow.yaml` 全是无条件边，因此这条路径由 `RuntimeHardeningTest`、`SkippedProvenanceTest` 与 `AlternativeUpstreamTest` 的小图覆盖。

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
    Duration timeout,       // 节点声明的超时（框架按 attempt 强制执行，见 §6.6）
    Logger logger,          // SLF4J，logger 名 longtask.node.<nodeId>
    Map<String, Object> attrs,          // 预留扩展（不可变）
    CancellationProbe cancellationProbe // 取消探针
) {
    boolean cancellationRequested();    // 推荐用这个便捷方法自查取消
}
```

框架在每次尝试前后维护 SLF4J MDC（`instanceId / graphId / graphVersion / nodeId / attempt`），
`ctx.logger` 与业务节点自己的 logger 都能带上这些字段；但 **MDC 是 thread-local，不会传播到节点内自行派生的线程**。

### 4.3 返回值 `NodeResult`

```java
record NodeResult(Map<String, Object> stateUpdates) {
    static NodeResult empty();           // 无 state 写入, 下游正常推进
    static NodeResult of(Map updates);   // 写入 state, 下游正常推进
    static NodeResult success();         // 同 empty()
}
```

节点成功后，框架把 `stateUpdates` 通过 `putAll` 合并进共享 `State`（节点内直接 `state.put(...)` 效果相同）。

> **没有"跳过下游"的返回值可用** —— 原 `skipDownstream` 字段全仓库无消费方，已删除。
> 条件分支只能靠**边上的条件**（见 §3.5）实现：节点负责把决策写进 `State`，由后续边按该值决定激活与否。

### 4.4 抛异常

| 异常 | 行为 |
| --- | --- |
| 不抛 | 节点 `SUCCESS` |
| `RetryableException` | 按 `RetryPolicy` 退避重试；耗尽后 `FAILED` |
| 其它 `RuntimeException` | 立即 `FAILED`，不重试 |
| `Error` | 同上，立即 `FAILED`；节点错误文本照常写入 `nodeErrors`，整图判 `FAILED`（框架按 `Throwable` 兜底，`NoClassDefFoundError` 这类不会消失在 worker 线程里） |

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

`nodeErrors` 里以 `__` 开头的键是**框架保留键**（`ReservedKeys`），业务节点请勿写入或复用：

| 保留键 | 含义 |
| --- | --- |
| `__cancel__` = `cancelled by user` | 取消意图标记，跨 JVM 通过共享 store 生效 |
| `__skipped_by_failure__:<失败节点 id>` | 该节点是因上游失败/整图中止被兜底置 SKIPPED 的（区分"本该跳过"的剪枝型 SKIPPED），`resume` 会把它复位重跑 |

### 6.1 提交（submit / submitAsync）

```java
// 阻塞（yamlPath 必须是文件系统真实路径，见 §1.5 的 flowPath()）
TaskInstance ti = engine.submit("/etc/myapp/flow.yaml", "order-2025-001",
        new State().put("inputPath", "/data/in.pptx"));
assert ti.overall() == NodeStatus.SUCCESS;

// 异步
Future<TaskInstance> f = engine.submitAsync("/etc/myapp/flow.yaml", "order-2025-002", init);
TaskInstance ti = f.get(5, TimeUnit.MINUTES);   // 超时由调用方自己控制，框架不管
```

`submitAsync` 的外层包装跑在引擎自有的守护线程池上，**不占用** `max-pool-size` 的节点线程；并发提交数可以多于池大小。

**幂等性**：`submit` 是幂等可重入的 —— 同一 `instanceId` 多次提交效果是"读最新持久化状态 + 从 PENDING 节点续跑"。配合集群派发器可安全做 redelivery。

### 6.2 查询（status）

```java
TaskInstance ti = engine.status("order-2025-001");
// ti.overall(), ti.statusOf("nodeId"), ti.attemptsOf("nodeId"), ti.errorOf("nodeId")
// 不触发任何执行, 纯读取.
```

### 6.3 重跑指定节点（retry）

```java
// 把目标节点及其**传递下游**全部重置为 PENDING（并清空 error、attempts 归零），然后 resume.
TaskInstance ti = engine.retry("order-2025-001", "upload_image");

// 第二个参数也可以是节点的 type（bean 名），便于传稳定常量而不依赖 yaml 里的 id：
engine.retry("order-2025-001", "imageUploadNode");
```

查找顺序是先按 `id`、找不到再按 `type`（多个节点同 type 时取第一个）。上游已 SUCCESS 的节点保留状态不被重算。

复位范围是「目标节点 + 其传递下游」的闭包，**不含**与目标无上下游关系的兄弟分支的复位*声明*——但 `retry` 内部走的恢复逻辑（`recoverInterrupted`）会连带复位**所有**带 `__skipped_by_failure__` 标记的 SKIPPED 节点，所以一次失败的整图里被兜底置 SKIPPED 的无关节点会随任意一次 `retry` 一起被救回；想单独救兄弟分支而**不**重跑失败节点，对兄弟节点 id 调 `retry` 即可。注意：残余 FAILED 节点存在时直接调 `resume` 会被入口硬拒绝（见 §6.5），不再有"靠 resume 救兄弟"的路径；`retry` 只保证闭包内的节点回到 PENDING，同时清掉它们身上的 `__skipped_by_failure__` 标记，避免留下过期的失败归因。

### 6.4 取消（cancel）

```java
engine.cancel("order-2025-001");
// 整图置 FAILED, 写入 instance.errorOf("__cancel__") = "cancelled by user"
// 不强制中断正在跑的节点 —— 节点仍会跑完, 但其结果不再推进下游.
```

**跑在同一个 JVM 的 `submit`/`resume` 不会以异常收尾。** 取消后调度器在节点边界感知到标记、停止推进下游，主循环照常收敛，最终把 `overall=FAILED`（未执行的节点带 `__skipped_by_failure__` 标记落成 SKIPPED）**落盘后返回该实例**，而不是抛 `TaskCancelledException`，store 里也不会残留 `RUNNING` 节点。

`TaskCancelledException` 因此只作为**框架内部的节点边界信号**存在（`RetryExecutor` 在每次尝试前抛、检查点冲突且确认到 `__cancel__` 时抛），它会被 worker 的 `catch (Throwable)` 收下并收敛成 FAILED 实例 —— 业务侧不需要、也几乎不可能在 `submit`/`resume` 上捕获到它。节点内主动抛它同样是合法的让出方式。

**注意**：`cancel` 是"软取消"，且**取消路径自身不强制中断任何节点**。可用的让出手段：

- 在节点内轮询 `ctx.cancellationRequested()`（框架暴露的取消探针），长循环里主动抛 `TaskCancelledException` 退出；
- 或自行检查 `Thread.interrupted()` —— `cancel` **不会**置起该标志；但要留意：即便没取消，**超时裁决**（见 §6.6）到点也会 `Future.cancel(true)` 中断 worker 线程，检查中断标志时无法区分两者；
- 节点里若自行起线程/线程池，需自己保证退出（超时判弃只中断 worker 线程本身，节点自管子线程不受影响）。

### 6.5 续跑（resume）

```java
TaskInstance ti = engine.resume("order-2025-001");
// 从 StateStore 加载 instance, 重新解析 yamlPath 指向的 YAML,
// 校验 graph 版本兼容 (VersionResolver), 然后从所有 PENDING 节点续跑.
// 注意: 实例若残余 FAILED 终态节点, 此调用抛 IllegalStateException（零副作用）——
// resume 不重排 FAILED, 放行只会空转回 FAILED 假续跑; 请改用 retry（见下表）。
```

续跑前 `recoverInterrupted` 会先把上次进程遗留的中间态复位成可续跑：

| 落盘状态 | resume 后 | 说明 |
| --- | --- | --- |
| `SUCCESS` | 保持 | 不重算 |
| `RUNNING` | → `PENDING` 重跑 | 上次进程崩溃/被杀时正在执行的节点 |
| `FAILED` | **入口硬拒绝** | 残余 FAILED 节点时 `resume` 抛 `IllegalStateException`（零副作用：不改 store、不清 error），拒绝"空转一圈原样 FAILED"的假续跑。重跑失败节点用 `retry`；先 `cancel` 再 `resume` 也可——取消清理会把 RUNNING/FAILED 一起复位为 PENDING |
| `SKIPPED` 且 `nodeErrors` 带 `__skipped_by_failure__` | → `PENDING`、清 error、`attempts=0` 重跑 | 上次只是"没轮到"，这次上游已修好 |
| `SKIPPED` 且无标记 | 保持 | 剪枝的结果（条件边未激活，或 M3 级联：活跃上游全是已剪死的分支），本来就不该跑；resume 不会把它重新拉起 |

最后一行是 resume 不破坏条件路由的关键：剪枝型 SKIPPED 不带标记，因此反复 resume 也不会让被裁剪的分支复活（`SkippedProvenanceTest.resume_keeps_condition_pruned_node_skipped` 钉住这条）。

适用场景：

- JVM 在节点中途崩溃，重启后从持久化恢复。
- 集群下把 instance 派发到另一 JVM 续跑（owner 转移）。
- 修好失败的根节点后救回整张图：`retry(instanceId, 失败节点)` 会复位该节点及其下游，内部再走一次 `resumeInternal`（跳过残余 FAILED 检查，兄弟 SKIPPED 由 `recoverInterrupted` 连带复位重跑），实例可以重新收敛到 SUCCESS（`SkippedProvenanceTest` 钉住）。

### 6.6 超时强制执行（H3）

节点的 `timeout`（毫秒，未声明取 `longtask.default-timeout`）现在**由框架强制执行**，按**每次尝试**计：

1. 本 attempt 超期 → 框架对 worker 线程 `Future.cancel(true)`（`node.timeout.interrupt` WARN）。可中断的节点（阻塞在 sleep/wait/可中断 IO）就此走常规 FAILED 路径，`nodeErrors` 里是它抛出的异常文本（通常 `InterruptedException: …`）。
2. 2s 宽限期内节点仍没返回 → **判弃**（`node.timeout.abandoned` WARN）：调度器替节点落 `FAILED`，error 文本 `TimeoutException: node exceeded Nms; interrupted and abandoned (side effects may still be running)`，整图随即收敛（下游 SKIPPED 带失败溯源）。`submit` 正常返回 FAILED 实例，不抛异常。
3. 僵尸节点之后跑完也不许翻案：它的任何落盘被框架拒绝，store 维持判弃终态。

**必须知道的两条副作用**：判弃只是"框架不再等你"，节点线程可能仍在运行、**外部副作用（写库、调下游）还会继续发生**——超时过的节点必须幂等，重跑（`retry(nodeId)`）前要有这个预期。吞中断的节点（busy-spin、catch InterruptedException 不恢复标志）只会走判弃路径，白白占一个池线程。

心跳按 attempt 刷新：重试策略下的每个新尝试都重新获得完整的 `timeout` 预算，累计时长超过单个 `timeout` 不会误杀（`TimeoutEnforcementTest.per_attempt_heartbeat_...` 钉住）。

关闭方式：`longtask.scheduler.timeout-enforcement: false`（退回纯声明性元数据，挂死节点 = 整图永久挂死，仅调试用途）。

> 超时终态是节点 `FAILED`：`resume` 会对残余 FAILED 硬拒绝（§6.5），恢复一律走 `retry(instanceId, nodeId)`。

### 6.7 检查点落盘失败与幂等（M2）

节点状态每次跃迁都会做一次"检查点落盘"（`mutateAndCheckpoint`：先改内存、后写 store）。如果写 store 失败（磁盘满、NFS 抖动、自定义 `StateStore` 抛错），框架的口径是：**绝不静默、绝不伪装成业务失败，终态由收尾的 `persistFinal` 兜底**：

- 节点**业务失败**但 FAILED 检查点写不进 → ERROR `node.failed.persist_error`；内存终态保留，随 `persistFinal` 落盘。
- 节点**成功**但 SUCCESS 检查点写不进 → ERROR `node.success.persist_error`，节点判 `FAILED`，error 文案为 `CheckpointPersistException: node succeeded but checkpoint persist failed: <原因>` —— "写不进盘"与"业务失败"在数据上可区分。注意此时节点的 `stateUpdates` 已进共享 State：resume 重跑会把 putAll 再执行一遍。
- **协调线程**自有落盘（超时判弃终态、剪枝 SKIPPED）写不进 → ERROR `scheduler.persistDegraded`，调度照常推进，不被单次落盘失败击穿。
- 若连 `persistFinal` 也写不进 → `submit`/`resume` 原样上抛异常，磁盘滞留 `overall=RUNNING`（节点可能已带 FAILED+error）。此时实例仍可按 §6.5 由 `resume` 复位重跑。

**因此：业务节点必须幂等。** 落盘失败窗口内的崩溃、超时判弃后的僵尸副作用、成功路径的 stateUpdates 重放，三种形态都可能让同一节点逻辑执行两次——写外部系统时以 `instanceId + nodeId` 做幂等键是推荐做法。

---

## 7. 配置参考

完整配置（`application.yml` → `LongTaskProperties`）：

| 属性 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `longtask.store.type` | string | `json` | **仅支持 `json`**。自定义 store 的正确做法是**自己声明一个 `StateStore` Bean**（自动装配是 `@ConditionalOnMissingBean`，你的 Bean 会直接顶掉默认的），**不是**把该值改成 `custom` —— 若没有自己的 Bean 而填了别的值，启动即抛 `IllegalStateException`。 |
| `longtask.store.json.path` | string | `./data/longtask` | `JsonFileStateStore` 根目录；不存在会自动创建。 |
| `longtask.executor.max-pool-size` | int | `16` | **生效**：节点 worker 固定线程池大小，同时作为调度器的 `parallelism`。`submitAsync` 不占这个池（引擎自有 dispatch 池），无需为异步提交预留槽位。 |
| `longtask.default-timeout` | Duration | `5min` | **生效**：YAML 节点**未写 `timeout:`** 时的缺省值，注入 `YamlGraphParser` 后随 `NodeContext.timeout()` 传给节点。裸数字按毫秒解析（`60000` = `60s`）。该超时**强制执行**（先中断、2s 宽限后判弃，见 §6.6）。 |
| `longtask.scheduler.timeout-enforcement` | bool | `true` | **生效**：H3 超时裁决总开关。`false` 时 `timeout` 退回纯声明性元数据（挂死节点 = 整图永久挂死），仅调试用途。 |
| `longtask.default-retry.max-attempts` | int | `1` | **生效**：YAML 节点**未写 `retry:`** 时的缺省重试次数（`1` = 不重试）。 |
| `longtask.default-retry.interval-ms` | long | `1000` | **生效**：同上，缺省退避间隔。 |
| `longtask.default-retry.backoff` | string | `FIXED` | **生效**：同上，缺省退避类型（`FIXED` / `EXPONENTIAL`，大小写不敏感）。 |

这三项缺省值由 `longTaskYamlGraphParser` Bean 组装；要整体替换，声明自己的 `YamlGraphParser` Bean（非 Spring 环境直接 `new YamlGraphParser(defaultTimeout, defaultRetry)`）。

YAML 内**节点级**配置会覆盖这些默认值：

```yaml
nodes:
  - id: foo
    type: myNode
    timeout: 30000          # 覆盖 longtask.default-timeout（每次尝试的执行超时，强制，见 §6.6）
    retry:                  # 覆盖 longtask.default-retry.*
      maxAttempts: 3
      intervalMs: 1000
      backoff: EXPONENTIAL
```

### 7.1 默认文件 store（`JsonFileStateStore`）的落盘行为

每个实例两个文件，都在 `longtask.store.json.path` 下：

| 文件 | 作用 |
| --- | --- |
| `<safe(instanceId)>.json` | 快照本体（临时文件 + fsync + `ATOMIC_MOVE` 落盘，读侧永远看不到半写内容） |
| `<safe(instanceId)>.lock` | sidecar 咨询锁，**只串行化带版本写**（`save(instance, expectedVersion)`）的"读-校验-写"临界区；空文件，可随目录一起备份/清理 |

运维要知道的四条：

- **崩溃安全**：rename 前对临时文件 `getFD().sync()`（只 fsync 文件，不 fsync 目录，因此极端断电下 rename 本身可能回退，但绝不会留下内容未落盘的快照）。测试/批量导入想提速可以自己 `new JsonFileStateStore(dir, false)` 关掉（自动装配走默认 `true`）。
- **跨进程**：咨询锁是 POSIX `FileLock` 语义 —— 只防别的**进程**，同一 JVM 内仍由 store 自身的方法串行。等锁最多 2000ms，超时抛 `IllegalStateException`（消息含实例 id 与锁文件路径）而不是无限挂住调用线程；NFS 等不支持咨询锁的挂载会一次性打 `store.fileLockUnsupported` WARN 后退化为进程内串行。
- **文件名折叠**：`safeName` 把非 `[A-Za-z0-9._-]` 的字符换成 `_`，因此 `order/1` 与 `order_1` 会落到同一个文件。store 现在会校验快照里的 `instanceId` 与请求一致，不一致直接拒绝并抛 `IllegalArgumentException`（`Instance id collision ...`）而不是静默互相覆盖 —— **别用会被折叠的 id 前缀命名空间**。
- **兼容与损坏**：读侧忽略未知字段（新版本写的快照可被旧版本读），但 `overall` / `nodeStatusMap` 的枚举名或 `version` 解析不了会抛 `CorruptedStateStoreException`；`listByStatus` 遇到坏文件跳过并打 `store.unreadableSnapshot` WARN，不会让整张列表失败。手工修快照时保持 JSON 结构不变即可。

> 这个 store 的定位是**单机开发**。多 JVM 共用同一目录不等于集群正确性（咨询锁只保证单次写不交错，不保证"同一实例只有一个 owner"），生产集群请按 §8.1 换成带条件更新的实现。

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

    /** 无条件持久化（upsert 原语：setup/迁移/工具场景；框架不调用本方法, M4 起） */
    void save(TaskInstance instance);

    /** 带版本校验的持久化 —— 框架唯一的写路径, 抽象方法（M4）:
     *  认领、每个检查点、终态收尾全部走这里, 不存在默认转发的静默退化选项. */
    void save(TaskInstance instance, long expectedVersion);

    /** 本 store 的 save(instance, expectedVersion) 是否做**真实**版本校验.
     *  默认 false（覆盖了方法但忽略版本参数也必须保持 false）: 框架的 owner 认领与
     *  终态落盘权防御(DESIGN §4.4)整体失效, 并打一次性 WARN graph.versionlessStore.
     *  集群实现必须覆盖为 true. */
    default boolean supportsVersionedSave() { return false; }

    Optional<TaskInstance> load(String instanceId);
    void delete(String instanceId);
    List<TaskInstance> listByStatus(NodeStatus status);
}
```

**集群实现的契约**：

1. `save(TaskInstance, long expectedVersion)` 是**抽象方法**（M4 起；只实现无条件 `save(instance)` 的旧式 store 直接编译不过——乐观锁退化从运行期静默发生提前到编译期暴露），实现使用 `UPDATE ... WHERE instance_id=? AND version=?` 形式的条件更新；无条件 `save(TaskInstance)` 保留给 setup/迁移，框架不调用，可复用条件写路径实现；
2. 当 `WHERE version=?` 影响行数为 0 时，**抛 `OptimisticLockException`**（不要抛 `RuntimeException`，框架会按类型分支处理它）；
3. `expectedVersion` 是**上次成功落盘（或上次加载）的版本号**，即 `TaskInstance.loadedVersion()`，不是 `instance.version()` —— 后者已经含本次 `mutateAndCheckpoint` 里的 `touch()` 自增。落盘成功后框架自己把 `loadedVersion` 推进到**所写快照的 `version`**（M1 起落盘对象是快照副本，推进不再读活实例）；
4. 写入成功后落盘的版本号就是入参 `instance.version()`（框架已自增，实现方**不要**再加一）；
5. 加载时把持久化的 `version` 同时回写到 `TaskInstance.version` 与 `loadedVersion`（反序列化瞬间两者基线一致），用 `ti.setVersion(v); ti.setLoadedVersion(v);`；
6. 快照里以 `__` 开头的 `nodeErrors` 键是框架保留键（见 §6 开头的表），必须原样存取，不能过滤或改写 —— 剪枝/取消/失败归因都靠它们跨 JVM 生效。
7. `TaskInstance.ownerToken()`（per-run 认领令牌）必须随快照往返存取，加载时回填（H2 的 takeover 判定靠它）；带版本 `save` 已是抽象方法，实现后还必须把 `supportsVersionedSave()` 覆盖为 `true`——只签名对齐、实际忽略 `expectedVersion` 的谎报实现保持 `false`，此时框架打 `graph.versionlessStore` WARN 且认领防御不生效。注意 `setOwnerToken` 与其他 setter 一样会 `touch()` 自增版本，反序列化时必须排在 `setVersion/setLoadedVersion` **之前**。
8. **入参生命周期（M1）**：检查点路径传给 `save` 的是 `TaskInstance.copy()` 出的不可变快照副本（DESIGN §4.8）——实现方可以安全地在锁外读取它，但**不得持有引用跨调用使用、不得向入参写回**；`claimOwner`/`persistFinal` 仍传运行中的实例对象（在实例 IO 串行锁内），两种形态下字段内容规则一致，按"用完即弃"处理总是正确的。

**JDBC 参考实现骨架**：

```java
@Component
public class JdbcStateStore implements StateStore {

    private final JdbcTemplate jdbc;

    @Override
    public void save(TaskInstance instance, long expectedVersion) {
        int rows = jdbc.update(
            "UPDATE longtask_instance SET version=?, status=?, state=?, node_status=?, " +
            "node_attempts=?, node_errors=?, owner_token=?, updated_at=? " +
            "WHERE instance_id=? AND version=?",
            instance.version(),                              // 框架已 touch()，不要再 +1
            instance.overall().name(),
            toJson(instance.state().snapshot()),
            toJson(instance.nodeStatusMap()),
            toJson(instance.nodeAttempts()),
            toJson(instance.nodeErrors()),
            instance.ownerToken(),                           // 认领令牌必须往返 (H2)
            Timestamp.from(instance.updatedAt()),
            instance.instanceId(),
            expectedVersion);
        if (rows == 0) {
            // rows==0 有两种：行不存在（仅 expectedVersion==0 的新实例合法，应 INSERT）
            // 与版本不匹配（必须抛异常）。默认文件 store 就按这个语义实现。
            throw new OptimisticLockException(instance.instanceId(),
                    expectedVersion, currentVersion(instance.instanceId()));
        }
    }

    @Override
    public Optional<TaskInstance> load(String instanceId) {
        // SELECT * WHERE instance_id=? → 反序列化为 TaskInstance
        // 记得 ti.setOwnerToken(tok) 排在 ti.setVersion(version); ti.setLoadedVersion(version); 之前
        // (setter 会 touch 自增版本); 并回填三件套.
    }

    @Override
    public boolean supportsVersionedSave() { return true; }  // 本实现做真实 WHERE version 校验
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

`submit` 是幂等的：同一 instance 多次提交，效果是"读最新持久化状态 → 从 PENDING 节点续跑"。每次 run 开头框架会做一笔 **owner 认领写**（`ownerToken` 换成新的 per-run 随机令牌，见 DESIGN §4.4）：串行重入不自撞（加载后基线对齐，认领必过）；只有当别的调度器在"加载→认领"窗口内推进了版本才会抛 `OptimisticLockException` —— 这正是期望行为，说明实例并未易主崩溃，而是有人在同时调度。

### 9.6 retry / resume / cancel 是 owner-only

这三个方法**假定调用 JVM 是当前 owner**。跨 JVM 调用应直接通过 `StateStore` 修改 `overall` 或节点状态，**不通过本接口**。

框架侧有一层防御（H2）：每次 run 以 `ownerToken` 认领，后到的调度器在认领写即被拒（`graph.claimConflict`，零节点派发）；已被 takeover 的旧调度器收尾时发现 holder 是外人会**放弃终态写**（`graph.finalClaimLost`），不会覆盖接管者进度。这是"响亮失败"的兜底，不是派发机制——MQ 重投递、双消费等场景的正确性仍由上面的派发协议保证；且前提是 store 做真实版本校验并往返 `ownerToken`（`supportsVersionedSave()`，见 §8.1）。

---

## 10. 错误与异常处理

### 10.1 异常清单

| 异常 | 触发时机 | 处理建议 |
| --- | --- | --- |
| `RetryableException` | 节点主动抛出 | 框架按 `RetryPolicy` 重试；不必捕获。 |
| `GraphValidationException` | flow.yaml 校验失败 | 业务侧修复 YAML；提交前可在 CI 阶段校验。 |
| `IncompatibleGraphVersionException` | resume 时 stored / current 跨 MAJOR | 业务侧发新版 instance 处理；旧 instance 标记废弃。 |
| `IllegalStateException`（YAML hash mismatch） | **同一 `version` 下 flow.yaml 内容变了**，导致 `submit`(重入) / `resume` / `retry` 的定义一致性校验失败 | 最易踩的坑：改了 YAML 拓扑就必须升 `version`。否则老实例无法续跑。按日志里的 `stored=/current=` 哈希回滚文件或升版本。 |
| `IllegalStateException`（残余 FAILED 节点） | `resume` 入口硬拒绝：实例存在 FAILED 终态节点（resume 不会重排它们，放行的"续跑"只会空转一圈原样落回 FAILED）。抛错零副作用，消息里列出节点 id | 用 `retry(instanceId, 失败节点)` 重跑失败节点；只想救回带 `__skipped_by_failure__` 标记的兄弟分支，对兄弟节点 id 调 `retry`（见 §6.5 状态表）。 |
| `CorruptedStateStoreException` | `JsonFileStateStore.load` 解析快照 JSON 失败（文件损坏，**不等于**实例不存在） | 修复/清理该 `.json`；不要用 `submit` 直接覆盖，先确认历史状态可否恢复。 |
| `NodeNotFoundException` | flow.yaml 的 `type` 找不到对应 bean | 检查 `@Component("xxx")` 名与 YAML 一致。 |
| `OptimisticLockException` | `StateStore.save(instance, v)` 版本冲突。三处落点：**派发前认领写**（`claimOwner`，撞上即拒绝执行任何节点，`graph.claimConflict`）与**运行中检查点**原样上抛；**整图收尾**检查点分流（见 §10.2）：holder 是他人 `ownerToken` → 直接放弃终态写上抛（`graph.finalClaimLost`）；否则当作"重放版本基线再落盘"信号最多 5 次后用尽上抛 | 重新 `load` 后再 `submit`；或派发到另一 JVM。`finalClaimLost` 说明实例已被接管，**不要**盲目重试，确认接管方状态即可。 |
| `TaskCancelledException` | 框架在节点边界感知到 `__cancel__` 时抛出，**不会**从 `submit`/`resume` 逃出（收尾路径已改为返回 FAILED 实例，见 §6.4）；业务节点内可主动抛它做让出 | 节点可提前退出，避免浪费资源；调用方无需按它分支。 |
| `IllegalArgumentException` | `resume`/`retry`/`status`/`cancel` 传入的 `instanceId` 在 store 中不存在；`retry` 的 `nodeIdOrType` 在图中无匹配；或 `JsonFileStateStore` 检测到 `safeName` 折叠后的**文件名归属冲突**（见 §7.1） | 检查调用参数；实例可能已被 `delete`。文件名冲突请改用不会被折叠的 id。 |

> 引擎入口（`submit` / `resume`）对上述 `RuntimeException` 与 `Error` **原样上抛**，不再统一裹一层 `RuntimeException`；只有受检异常（如节点内 `IOException` 逃出）才会被包成 `RuntimeException`。因此可以直接 `catch (OptimisticLockException e)` 这类按类型分支，不需要 `e.getCause()` 拆包。走 `submitAsync` 时异常挂在 `Future#get()` 抛的 `ExecutionException` 的 cause 上，用 `e.getCause()` 取回原类型。

### 10.2 `OptimisticLockException` 的处置边界

**框架不做节点级的冲突重试** —— 节点边界（RUNNING / SUCCESS / FAILED 检查点）遇到版本冲突一律原样上抛，由业务侧决定重试、重派发还是走死信：

```java
try {
    engine.submit(yamlPath, instanceId, init);
} catch (OptimisticLockException e) {
    // 策略 1: 同 JVM 内重试 (max 3 次, 指数退避)
    // 策略 2: 重新拉取最新 instance, 重新派发到另一 JVM
    // 策略 3: 标记 stale, 走告警 / 死信
}
```

唯一例外是**整图收尾检查点**：此时已没有后续动作需要被拦住，丢掉终态会让实例永久停在中间态。但它先看最新快照的 `ownerToken`（H2）：holder 是**别人的令牌**说明已被 takeover，重放基线等于覆盖接管者的进度 —— 此时直接放弃终态写、上抛冲突（`graph.finalClaimLost`），**不进重试预算**。holder 是自家令牌（或缺令牌的历史快照按既有语义放行）才以 store 最新快照重放版本基线、最多重试 5 次（每次打一条 `graph.finalCheckpointConflict` WARN），并把并发方写入的 `__cancel__` 标记并回本地（整图 SUCCESS 时不采纳，实际执行结果优先）。5 次用尽仍原样上抛，**有界**，不会挂死调用线程。

前提仍是 store 做真实版本校验：重放基线意味着这次终态落盘覆盖并发写方的版本推进，`supportsVersionedSave()` 返回 false 的 store 上认领与落盘权防御全部失效（框架只打一次性 `graph.versionlessStore` WARN）。同一实例被多个 JVM 并发调度时正确性仍靠 §9.2 的派发约束 —— 框架层现在做的是把"静默互相覆盖"变成"响亮失败"。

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
| `graph.nodeFailure` | worker 内节点抛任何 `Throwable`（业务异常 / 取消 / `Error`） | nodeId, cause |
| `graph.runComplete` | 主循环退出 | instanceId, statuses（全节点状态摘要） |
| `graph.branchPruned` | 条件边未激活导致节点被剪成 SKIPPED；M3 级联：死分支的纯下游同样被剪 | instanceId, nodeId, unsatisfiedEdges（含期望值/实际值或"从未被写入"）或 upstreamPruned=true（级联剪枝） |
| `graph.submitRejected` | 节点线程池已关闭，无法派发 | instanceId, nodeId, cause |
| `node.start` | RetryExecutor 每次尝试前 | nodeId, attempt, timeoutMs, maxAttempts |
| `node.success` | 节点 SUCCESS | nodeId, attempt, durationMs |
| `node.retry` | RetryableException 且还有重试次数 | nodeId, attempt, nextAttempt, backoffMs, cause |
| `node.failed` | 重试耗尽 / 非重试异常 / 节点抛 `Error` | nodeId, attempts, durationMs, stackHash, cause |
| `node.failed.persist_error` | 失败落盘时 checkpoint 抛非取消异常（ERROR，§6.7） | instanceId, nodeId, attempt, cause（内存 FAILED 保留，由 persistFinal 兜底落盘） |
| `node.success.persist_error` | 节点体成功但 SUCCESS 检查点落盘失败（ERROR，§6.7） | instanceId, nodeId, attempt, cause（节点判 FAILED，error 文案带 `CheckpointPersistException` 归因） |
| `scheduler.persistDegraded` | 协调线程自有落盘失败：超时判弃终态或剪枝 SKIPPED 写不进（ERROR，§6.7） | instanceId, nodeId, op(`timeoutAbandon`/`branchPruned`), cause（调度照常推进，终态由 persistFinal 收口） |
| `graph.finalCheckpointConflict` | 整图收尾检查点撞乐观锁，重放基线后重试（见 §10.2；holder 为外人令牌时走 `graph.finalClaimLost`，不重试） | instanceId, attempt, expectedVersion, actualVersion |
| `graph.claimConflict` | 派发前 owner 认领写撞锁——另一调度器持有该实例，拒绝派发任何节点后原样上抛（§4.4/§9.6） | instanceId, expectedVersion, actualVersion |
| `graph.finalClaimLost` | 终态落盘撞锁且最新快照 holder 是他人 `ownerToken`（已被 takeover），放弃终态写上抛 | instanceId, expectedVersion, actualVersion |
| `graph.versionlessStore` | `StateStore.supportsVersionedSave()` 为 false，认领/落盘权防御整体失效；进程内一次性 WARN | 无 |
| `scheduler.noSignal` | 协调线程按满 60s 常规窗口等待仍无 worker 信号且仍有在途节点（超时近截止期引起的短轮询不触发） | instanceId, inFlight |
| `node.timeout.interrupt` | 本 attempt 超出 `timeout`，第一拍 `Future.cancel(true)` 中断节点线程（§6.6） | instanceId, nodeId, timeoutMs, cause |
| `node.timeout.abandoned` | 2s 宽限期内仍未交信号，判弃：节点被调度器落 FAILED(timeout)，整图收敛；僵尸落盘此后被拒 | instanceId, nodeId, timeoutMs, cause |
| `store.fileLockUnsupported` | sidecar 咨询锁不被文件系统支持，一次性 WARN 后退化为进程内串行 | dir, cause |
| `store.atomicMoveUnsupported` | `ATOMIC_MOVE` 不被支持，一次性 WARN 后改用普通 rename（读者可能看到半写快照） | dir, cause |
| `store.lockFileDeleteFailed` | `delete` 时 sidecar `.lock` 残留，清理失败 | instanceId, msg |
| `store.unreadableSnapshot` | `listByStatus` 跳过无法解析的快照文件 | file, cause |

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
