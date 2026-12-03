**IoTDB 订阅能力与 Node-RED 接入可行性**

核验日期：2026-11-08。目标环境：本地 `D:\work\apache-iotdb-2.0.11`，运行中的 Apache IoTDB 2.0.11，BuildInfo `7c0de06`。本次核验包括官方文档、固定版本源码、npm 发布包、本地 JAR 字节码及只读 SQL。

结论：IoTDB 有原生 Topic/Consumer/Consumer Group 订阅体系，但**当前安装的 Apache IoTDB 2.0.11 构建在编译时关闭了订阅功能**。同时，官方 Node.js 客户端 `@iotdb/client@2.0.11` 没有公开的订阅 Consumer API。Node-RED 接入原生订阅需要分别解决服务端可用性与客户端适配问题。

项目约定：插件及 npm 包名为 `node-red-node-iotdb`，兼容 Apache IoTDB 和 TimechoDB。订阅能力按具体服务端版本及构建核实；本地 Apache IoTDB 2.0.11 的禁用结论仅适用于此次核验目标，两个产品的支持情况分别记录到兼容矩阵。

**当前实例的可用性已经做了实际检查。**

通过安装包自带 CLI 的 Java 入口连接本地实例，执行以下只读语句：

| 检查 | 实际结果 |
| --- | --- |
| `SHOW VERSION` | `Version=2.0.11`，`BuildInfo=7c0de06` |
| `SHOW TOPICS`，树模型 | `1912: Subscription is not enabled.` |
| `SHOW SUBSCRIPTIONS`，树模型 | `1912: Subscription is not enabled.` |
| 本地订阅客户端 | 存在 `lib/iotdb-subscription-2.0.11.jar`，包含树模型及表模型相关 Java Consumer 类 |
| 本地服务端公共配置类 | `CommonConfig.SUBSCRIPTION_ENABLED = false` |
| 本地 getter 字节码 | `getSubscriptionEnabled()` 为 `iconst_0; ireturn`，即固定返回 false |

官方 `v2.0.11` 源码在 `CommonConfig.java` 中对应的定义是：

```java
public static final boolean SUBSCRIPTION_ENABLED = false;

public boolean getSubscriptionEnabled() {
    return SUBSCRIPTION_ENABLED;
}
```

这不是 `iotdb-system.properties` 中某个常规开关漏配。仅添加类似 `subscription_enabled=true` 的属性并重启，不能改变这份已编译代码的返回值。订阅缓存、预取或共识相关配置项的存在，也不等于订阅功能已经启用。

若产品要求原生订阅，应先选择明确启用该功能且版本兼容的服务端发行构建；TimechoDB 文档可作为选型线索，但仍需以所选构建的实际能力验证为准。自行维护源码构建是另一条工程路线，需要承担构建、升级及验证工作。此次没有修改配置、替换 JAR、重启数据库或创建 Topic。

来源：[固定版本 CommonConfig 常量](https://github.com/apache/iotdb/blob/7c0de0654c603b5e8356190e2c3df69194993432/iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/conf/CommonConfig.java#L61)、[getter 实现](https://github.com/apache/iotdb/blob/7c0de0654c603b5e8356190e2c3df69194993432/iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/conf/CommonConfig.java#L2497)。

**从能力模型看，可以设计一个与 TDengine consumer 对应的 IoTDB consumer。**

| 能力 | IoTDB 中的对应概念 | Node-RED 设计含义 |
| --- | --- | --- |
| 订阅对象 | 先创建 Topic，再由 Consumer 订阅 | Topic 管理与持续消费分开；默认引用已有 Topic |
| 数据范围 | 树模型按路径及可选事件时间范围；表模型有独立实现和参数 | 配置中显式区分模型，不能混用路径与表名 |
| 消费组 | 同组 Consumer 分担消息；不同组独立消费 | 多条流程都需要完整数据时，应使用不同 groupId |
| 拉取消费 | Pull Consumer 调用 `poll()` | 适合控制批次、并发、暂停拉取和手动确认 |
| 回调消费 | Push Consumer 调用消费监听器 | Java SDK 内部仍有自动 poll 工作线程，不是浏览器 WebSocket 推送接口 |
| 消费确认 | 自动提交、`commitSync`、`commitAsync`；Push 提供确认策略 | 消费进度提交必须与选定的业务成功边界一致 |
| 数据输出 | 记录/Tablet/ResultSet，或 TsFile | Node-RED 首版优先输出记录数组；文件订阅单独规划 |
| 运行管理 | 心跳、集群端点同步、关闭及订阅关系管理 | 需要处理断连、部署重建、资源清理和恢复 |

投递语义不能按端到端 exactly-once 设计。消息在失败或未确认情况下可能重投，跨 Region 也不能假设全局事件时间有序。下游执行告警、外部写入等动作时，需要明确幂等与乱序处理方式。

IoTDB Topic 也不能直接照搬 TDengine 的 `CREATE TOPIC ... AS SELECT ... WHERE ...`。基础树模型 Topic 主要定义路径、时间和消费模式；对于测点超限告警，Node-RED 首版可采用 `iotdb-consumer → Switch 条件判断 → 告警处理`。数据库侧处理插件及表模型过滤能力应单独按版本核实。

来源：[Apache 订阅概念](https://iotdb.apache.org/UserGuide/latest/User-Manual/Data-subscription_apache.html)、[Java 订阅 API](https://iotdb.apache.org/UserGuide/latest/API/Programming-Data-Subscription_apache.html)、[2.0.11 Pull 接口](https://github.com/apache/iotdb/blob/7c0de0654c603b5e8356190e2c3df69194993432/iotdb-client/subscription/src/main/java/org/apache/iotdb/session/subscription/consumer/ISubscriptionTreePullConsumer.java)、[Push 的自动拉取实现](https://github.com/apache/iotdb/blob/7c0de0654c603b5e8356190e2c3df69194993432/iotdb-client/subscription/src/main/java/org/apache/iotdb/session/subscription/consumer/base/AbstractSubscriptionPushConsumer.java)。

**Node.js 当前具备读写 SDK，但还缺订阅消费的高层封装。**

本次查询 npm，`@iotdb/client` 最新发布版本为 `2.0.11`，发布于 2026-09-11。检查发布包的导出声明后，确认包含 `Session`、`SessionPool`、`TableSession`、`TableSessionPool`、`SessionDataSet`、Tablet 及类型工具；没有 `SubscriptionPullConsumer`、`SubscriptionPushConsumer` 或等价的公开 Consumer API。发布包 SHA-512 已与 npm registry 的 integrity 核对一致。

底层生成的 Thrift RPC 声明中存在 `pipeSubscribe(TPipeSubscribeReq)`，这提供了自行实现客户端的技术入口，但不能把一个 RPC 方法等同于完整订阅 SDK。Java 实现还处理 HANDSHAKE、HEARTBEAT、POLL、COMMIT、CLOSE、SUBSCRIBE、UNSUBSCRIBE、SEEK，以及消息解码、连接管理、重试和确认上下文。

因此，普通 SQL 节点在支持订阅的服务端上可以承担 Topic 管理，但不能通过执行一个 SELECT 或 CREATE TOPIC 自动获得持续消费能力。

来源：[npm 客户端元数据](https://registry.npmjs.org/@iotdb/client)、[发布版本导出接口](https://github.com/apache/iotdb-client-nodejs/blob/c7342cf9f514844a3e7c09841490df2c74535693/src/index.ts)、[生成的 RPC 接口](https://github.com/apache/iotdb-client-nodejs/blob/c7342cf9f514844a3e7c09841490df2c74535693/src/thrift/generated/IClientRPCService.d.ts)、[IoTDB 订阅请求类型](https://github.com/apache/iotdb/blob/7c0de0654c603b5e8356190e2c3df69194993432/iotdb-client/subscription/src/main/java/org/apache/iotdb/rpc/subscription/payload/request/PipeSubscribeRequestType.java)。

**接入路线有三个，选择取决于服务端能力和产品交付目标。**

| 路线 | 前提 | 优点 | 成本与边界 |
| --- | --- | --- | --- |
| Java SDK 桥接 | 服务端启用订阅；部署匹配的 Java SDK 与 Java 运行环境 | 复用官方消费协议、消息解析和提交机制，适合先验证原生订阅闭环 | 需要管理一个桥接进程/服务；Node-RED 与桥之间也要设计流控和 ACK |
| 原生 Node.js Consumer | 服务端启用订阅；自行补齐或推动官方 Node.js SDK 增加订阅 API | 长期可形成 npm 安装即可使用的 Node-RED 插件 | 要实现完整订阅协议及生命周期，工作量明显大于包装 SQL API |
| 定时增量 SQL 查询 | 当前数据库能正常查询即可 | 适合先满足看板刷新、周期查询等需求，沿用现有 Node.js 客户端 | 不具备数据库 Consumer Group/commit 语义；需要自己处理游标、重叠窗口、迟到数据与去重 |

若目标是正式对齐 TDengine 的 consumer，建议把原生订阅纳入路线图：先完成服务端构建选择，再用 Java Pull Consumer 做最小闭环验证，同时把 Node-RED 的消息和 ACK 接口与桥接实现分离。若交付目标要求纯 Node.js，则将补齐 Node.js 订阅客户端列为独立工作项。

对当前安装包，可以先交付 `iotdb-sql` 和 `iotdb-write`。如提供定时查询节点，应在界面与文档中明确标为轮询；不要让用户将其误认为带有服务端消费进度的原生订阅。

**建议的节点设计需要把下游成功确认纳入接口。**

原生订阅可采用两个业务节点，配合已有连接配置：

- `iotdb-consumer`：选择服务器、模型、Topic、groupId、consumerId、poll 超时、最大未确认批次数和输出格式；持续输出记录数组及确认 token。
- `iotdb-ack`：在业务成功路径上接收确认 token，提交对应数据库消息的进度。确认错误通过 Catch 返回，token 只作为不透明关联标识，不包含凭据。

```mermaid
flowchart LR
    DB["启用订阅的 IoTDB"] --> BR["Java Pull Consumer 桥"]
    BR --> IN["iotdb-consumer"]
    IN --> BIZ["Node-RED 业务处理"]
    BIZ --> ACK["iotdb-ack"]
    ACK -->|"确认对应批次"| BR
    BR -->|"commitSync / commitAsync"| DB
```

图中的箭头表示数据与确认的流向；实际数据由桥接 Consumer 通过订阅 RPC 拉取。桥与 Node-RED 可以使用双向本地 IPC 或明确约定的网络接口，这是拟议架构，不是 IoTDB 现成的 WebSocket 订阅端点。

`node.send(msg)` 只表明消息已交给 Node-RED，不代表后续所有业务已完成。对于有多条分支或一个数据库消息拆成多条 Node-RED 消息的情况，必须定义哪些分支、哪些子消息全部成功后才能提交原消息。未确认数量达到上限时暂停获取更多数据，并保持必要的心跳；关闭时停止接收新工作，处理在途状态并释放 Consumer。

建议默认以一条订阅消息或可明确跟踪的一批消息为 ACK 单位。自动确认可以作为简单看板场景的选项，但界面应写清它确认的是“交付给流程”还是“业务处理成功”。需要保留稳定的 groupId，并对重启、取消订阅及订阅关系清理后的恢复行为做专项测试。

建议输出契约包含：`msg.topic` 为 Topic 名称，`msg.payload` 为记录数组，独立元数据字段包含模型、消费组、时间精度和确认 token。INT64 与高精度时间戳需要采用无损表示；原始 Java 对象和二进制提交上下文不直接暴露给普通流程用户。

**文档与版本必须分开看。**

- Apache 通用订阅页面介绍的是自 1.3.3 起出现的能力，其中仍使用 `live`、`SessionDataSetsHandler` 等旧名称；不能直接据此推断当前构建已启用。
- `v2.0.11` 源码和本地 `TopicConstant` 中已经包含 `initial`、`snapshot`、`incremental`，以及 `SubscriptionRecordHandler`、`SubscriptionTsFileHandler`；存在旧名称兼容逻辑。由于当前服务端禁用，本次没有创建这些模式的 Topic 验证运行行为。
- 本次读取的 TimechoDB `latest` 文档是 V2.0.12.x：树模型页面注明自 V2.0.11.1 起支持，表模型页面注明自 V2.0.12.1 起支持。这是 TimechoDB 的版本说明，不等同于 Apache IoTDB 2.0.11 的发行承诺。
- 本地安装包包含表模型 Consumer 类，只能证明客户端组件存在，不能据此宣称当前实例的表模型订阅已可用。本次实际 SQL 核验使用树模型。

来源：[2.0.11 Topic 常量](https://github.com/apache/iotdb/blob/7c0de0654c603b5e8356190e2c3df69194993432/iotdb-client/subscription/src/main/java/org/apache/iotdb/rpc/subscription/config/TopicConstant.java)、[TimechoDB 树模型订阅](https://www.timecho.com/docs/zh/UserGuide/latest/User-Manual/Data-subscription_timecho.html)、[TimechoDB 表模型订阅](https://www.timecho.com/docs/zh/UserGuide/latest-Table/User-Manual/Data-subscription_timecho.html)。

本次没有执行写入、创建/删除 Topic、订阅消费或端到端恢复测试；当前构建的禁用状态已经通过只读 SQL、对应源码及本地字节码三方面交叉确认。

## TimechoDB 2.0.12.1 本地联调

核验日期：2026-11-08。测试实例：`D:\work\timechodb-2.0.12.1`，CLI Context `local-6667`，`127.0.0.1:6667`，树模型。

| 检查 | 结果 |
| --- | --- |
| `SHOW VERSION` | 成功，`Version=2.0.12.1`，`BuildInfo=c05111d` |
| 订阅开关 | 用户将 `subscription_enabled` 设为 `true` 并重启；重启后查询成功 |
| `SHOW TOPICS` / `SHOW SUBSCRIPTIONS` | 重启后均成功；测试前为空，测试清理后也为空 |
| 安装包 Consumer API | `timechodb-server-2.0.12.1.jar` 含 `SubscriptionTreePullConsumer`、`SubscriptionTablePullConsumer` 及 Pull Consumer builder 类；树模型 Consumer 提供 `poll`、`commitSync`、`commitAsync` 等 API |

官方 TimechoDB V2.0.12.x 树模型文档注明订阅自 V2.0.11.1 起支持；表模型订阅自 V2.0.12.1 起支持。本地发行包包含对应 Consumer 类。订阅开关启用并重启后，树模型 Topic 与 Pull Consumer 的端到端流程已经通过本地实例验证。

干净树模型测试在 `root.node_red_iotdb_smoke_final.device01.temperature` 创建 FLOAT 序列并写入一条测试记录，SQL 查回 `25.5`；创建匹配 `root.node_red_iotdb_smoke_final.**` 的 `initial` Topic 后，使用安装包的 Java `SubscriptionTreePullConsumer`，以 `autoCommit=false` 订阅唯一测试组。Consumer 实际收到 `messageType=0` 的 1 条消息、1 行记录（时间戳 `1794133480573`，值 `25.5`），调用 `commitSync` 成功，随后 2 秒轮询没有消息重投。测试程序取消订阅并关闭 Consumer 后，`SHOW SUBSCRIPTIONS` 返回空。

复用同一个测试序列路径和 Topic 名称进行删除、重建时，有一轮 Consumer 返回了 1 条消息、2 行；同一时刻 SQL 查询只看见当前写入的一行。随后使用新消费组复测得到 1 行，全新路径和 Topic 的干净测试也得到 1 行。该重建场景下额外一行的来源尚未确认，不能据此断言是重复投递或服务端缺陷；避免复用测试资源名，并将同名删除/重建及订阅恢复列为后续专项验证。

所有测试 Topic 和测试序列随后均已删除；最终 `SHOW TOPICS`、`SHOW SUBSCRIPTIONS` 及两个测试路径下的 `SHOW TIMESERIES` 全部为空。复测程序位于 [`tools/SubscriptionPullSmokeTest.java`](../../tools/SubscriptionPullSmokeTest.java)，密码从 `IOTDB_TEST_PASSWORD` 环境变量读取，未放入源码或 JVM 参数。该测试验证了 TimechoDB 端原生 Java Consumer 的拉取和手动提交，但还没有验证 Node-RED 与 Java Consumer 之间的进程桥接，也没有完成表模型订阅及未确认消息重投测试。

`@iotdb/client` 仍没有公开的 Node.js Subscription Consumer API。因此 Node-RED 插件若要提供原生订阅，需要另行选择 Java SDK 桥接或实现/等待原生 Node.js Consumer；本次成功结果只证明服务端和官方 Java SDK 的树模型订阅闭环，不代表纯 Node.js 插件已经实现。
