# longTask 文档索引

本目录汇总 longTask 框架的非代码资料。

| 文件 | 读者 | 内容 |
| --- | --- | --- |
| [INTEGRATION.md](./INTEGRATION.md) | **外部业务方**（接入方） | 5 分钟接入、定义流程、写节点、调引擎 API、自定义 SPI、集群部署契约、错误处理。 |
| [DESIGN.md](./DESIGN.md) | 框架内部 / 维护者 | 模块结构、Demo DAG、状态机、执行循环、SPI 契约、重试与退避、持久化、测试矩阵、配置项、观测面。 |

## 关联产物

- 源码根目录：`longtask-core` / `longtask-store-json` / `longtask-spring-boot-starter` / `longtask-demo` / `longtask-test`
- Maven 顶层 POM：`pom.xml`
- 代码图谱：`.codegraph/codegraph.db`（本地索引，不入库），可用于查询调用/依赖边