# longTask

一个基于 Java 21 的长任务执行框架（类 LangGraph）：用 YAML 声明 DAG 流程，引擎负责拓扑调度、并发执行、超时与重试、检查点持久化与恢复。提供 Spring Boot 自动装配与 JSON 文件型 `StateStore`，并附带 PPT → HTML 的参考演示。

| 版本 | Java | Spring Boot |
| --- | --- | --- |
| `1.0.0` | 21 | 3.4.0 |

## 核心能力

- **YAML 声明式 DAG**：节点、条件边、超时、重试策略（`FIXED` / `EXPONENTIAL`，退避封顶 5 分钟）、流程版本兼容校验。
- **执行与恢复**：拓扑并发调度、节点级超时强制执行、协作式取消、检查点乐观锁落盘，支持 `submit` / `submitAsync` / `resume` / `retry` / `status` / `cancel`。
- **可扩展 SPI**：`StateStore`（持久化）、`NodeRegistry`（节点解析）、`VersionResolver`（版本决策），均可由业务方替换。
- **集群契约**：框架定位为执行 JAR，不内置 leader / 心跳 / 派发；单个实例同一时间由一个 JVM 拥有，共享存储与失败重派发由业务侧提供，框架侧以 owner 认领与乐观锁做防御。

## 模块结构

| 模块 | 职责 |
| --- | --- |
| `longtask-core` | API、模型、YAML 解析、DAG 调度器、重试与 SPI 契约 |
| `longtask-store-json` | 默认 `JsonFileStateStore`（目录化检查点布局，兼容旧平铺文件） |
| `longtask-spring-boot-starter` | Spring Boot 自动装配与配置属性 |
| `longtask-demo` | PPT → HTML 参考流程（10 个 YAML 节点 / 9 个 `NodeExecutor` 实现） |
| `longtask-test` | 脱离 Spring 的集成测试套件 |

## 快速开始

引入 starter（自动传递 `longtask-core` 与 `longtask-store-json`）：

```xml
<dependency>
    <groupId>com.lswq.longtask</groupId>
    <artifactId>longtask-spring-boot-starter</artifactId>
    <version>1.0.0</version>
</dependency>
```

配置检查点目录与执行参数：

```yaml
longtask:
  store:
    type: json
    json:
      path: ./data/longtask
  executor:
    max-pool-size: 16
  default-timeout: 60000
  default-retry:
    max-attempts: 1
    interval-ms: 1000
    backoff: FIXED
```

实现节点（Bean 名对应 `flow.yaml` 的 `type`）：

```java
@Component("helloNode")
public class HelloNode implements NodeExecutor {
    @Override
    public NodeResult execute(State state, NodeContext ctx) {
        state.put("greeting", "Hello, " + state.get("name") + "!");
        return NodeResult.empty();
    }
}
```

定义流程并调用引擎：

```yaml
version: "1.0.0"
id: hello-flow
name: Hello
entry: hello
nodes:
  - id: hello
    type: helloNode
    timeout: 30000
edges: []
```

```java
State init = new State().put("name", "world");
TaskInstance ti = engine.submit(flowPath, instanceId, init);
```

完整接入步骤、配置项、SPI 实现与集群部署契约见 [doc/INTEGRATION.md](doc/INTEGRATION.md)。

## 构建与演示

要求 JDK 21 与 Maven：

```bash
mvn clean test       # 运行全部测试
mvn clean package    # 编译打包全部模块
```

参考演示入口为 `longtask-demo` 的 `com.lswq.longtask.demo.DemoApplication`，流程定义见 [longtask-demo/src/main/resources/flow.yaml](longtask-demo/src/main/resources/flow.yaml)，运行配置与演示开关见 [longtask-demo/src/main/resources/application.yml](longtask-demo/src/main/resources/application.yml)。

## 文档

- [doc/README.md](doc/README.md) — 文档索引
- [doc/INTEGRATION.md](doc/INTEGRATION.md) — 外部业务方接入指南
- [doc/DESIGN.md](doc/DESIGN.md) — 内部设计、状态机、SPI 契约与测试矩阵
