**TDengine 官方 Node-RED 插件调研与 IoTDB 设计参考**

调研日期：2026-11-08。主要对象：`node-red-node-tdengine@1.0.3`。交叉参考：Node-RED 官方节点开发规范、MySQL 节点和 InfluxDB 社区节点。

核心结论：TDengine 采用“官方数据库驱动的轻量封装 + 通用 SQL 节点 + 独立订阅节点”。它提供了清晰的工业数据接入、查询和告警示例，适合参考节点组织和消息约定。结合其他数据库节点的做法，IoTDB 首版更适合提供共享连接配置、SQL 操作、结构化写入三类节点，并优先做好凭据、数据类型、消息生命周期和批量处理。

本次依据公开文档、npm 发布包、对应源码及隔离模拟检查，不包含真实 TDengine 服务、完整 Node-RED 编辑器运行或吞吐压测。下面区分已核实行为与设计建议；IoTDB 的协议、客户端和订阅能力需要在下一阶段针对 2.0.11 单独核对。

2026-11-08 订阅专项核验补充：当前本地 Apache IoTDB 2.0.11（7c0de06）的 `SHOW TOPICS`、`SHOW SUBSCRIPTIONS` 返回 1912，且 `CommonConfig.SUBSCRIPTION_ENABLED` 在对应源码和本地 JAR 中均固定为 false，不能通过普通配置启用。官方 `@iotdb/client@2.0.11` 也未提供公开 Consumer API。原生订阅接入需要支持该功能的服务端构建，并采用 Java SDK 桥接或补齐 Node.js 消费客户端。详见 [IoTDB 订阅专项调研](/D:/coding/codex/node-red-node-iotdb/docs/research/iotdb-subscription.md)。

**产品形态及发布情况已通过 npm 和官方仓库交叉核实。**

| 项目 | 调研结果 |
| --- | --- |
| 发布主体 | TaosData Inc.；GitHub 位于 `taosdata` 组织；npm 维护者为 `tdengine` |
| 最新 npm 版本 | `1.0.3`，2025-11-12 发布；本次查询时仍为 `latest` |
| 历史版本 | `1.0.0`：2025-06-19；`1.0.1`：2025-06-21；`1.0.2`：2025-09-22；`1.0.3`：2025-11-12 |
| 许可 | MIT |
| 文档要求 | TDengine ≥ 3.3.2.0；运行中的 taosAdapter；Node-RED ≥ 3.0.0 |
| 包声明 | Node.js ≥ 16；直接依赖 `@tdengine/websocket >=3.1.8` |
| 安装 | Node-RED 用户目录执行 `npm install node-red-node-tdengine`，也已收录到 Flow Library |
| npm 发布体积 | 18 个文件，解包后约 104 KB；连接器及其传递依赖另计 |
| 发布代码基线 | npm `gitHead`：`d1c3606e8e13fac6ffda0c2b540ef30b870664d8` |
| 公开质量信号 | 本次查看的默认分支文件树中未见自动化测试、CI 配置或 changelog；GitHub Releases 列表为空，npm 有版本发布 |
| 规模信号 | npm downloads API 返回 2026-10-09 至 2026-11-07 共 73 次下载；该数字不等于用户数或生产部署数 |

`1.0.2` 对应的主要变更是调整连接管理以使用连接池；`1.0.3` 修复异步处理中的消息发送问题。版本声明只能说明包的支持范围，不能据此推定已经完成所有 Node.js、Node-RED 或 TDengine 组合的兼容测试。

来源：[npm 元数据](https://registry.npmjs.org/node-red-node-tdengine)、[官方仓库](https://github.com/taosdata/node-red-node-tdengine)、[提交记录](https://github.com/taosdata/node-red-node-tdengine/commits/main/)、[Flow Library](https://flows.nodered.org/node/node-red-node-tdengine)、[下载统计](https://api.npmjs.org/downloads/point/2026-10-09:2026-11-07/node-red-node-tdengine)。

**它实际注册三个节点类型，其中两个用于画布上的业务流程。**

| 节点 | 定位和接口 | 主要配置 | 设计含义 |
| --- | --- | --- | --- |
| `TDengineServer` | `config` 节点，不是流程中的数据处理节点 | 名称；连接串或主机/端口；用户名、密码、数据库 | 多个 operator 可以共用连接配置和状态管理 |
| `tdengine-operator` | 1 输入、1 输出；SQL 读、写、DDL、元数据操作共用 | 名称；引用一个 `TDengineServer` | 少量节点覆盖较多能力，使用者需要构造 SQL |
| `tdengine-consumer` | 0 输入、1 输出；部署后持续订阅、消费 | URI、凭据、topic、消费组、客户端 ID、起始位点、poll 超时、提交设置 | 把事件数据源独立成节点；它自己保存连接配置，没有复用 `TDengineServer` |

Operator 的编辑面板很小，只有名称和数据库配置选择；SQL 来自上游消息，没有内置 SQL 编辑器、测点映射向导或表结构浏览器。运行时类别为 `storage-input`，配置了品牌图标和节点颜色，提供 `zh-CN`、`en-US` 的标签及编辑器内帮助。

Consumer 支持逗号分隔的多个 topic。默认消费组 `group1`，默认起始位置 `earliest`，poll 超时和自动提交间隔都是 5000 ms；支持 `latest`，客户端 ID 留空时由节点生成。画布上没有控制输入口，因而没有暴露供下游确认处理完成的 ACK 接口。

来源：[Operator 编辑器定义](https://github.com/taosdata/node-red-node-tdengine/blob/d1c3606e8e13fac6ffda0c2b540ef30b870664d8/tdengine-operator.html)、[Consumer 编辑器定义](https://github.com/taosdata/node-red-node-tdengine/blob/d1c3606e8e13fac6ffda0c2b540ef30b870664d8/tdengine-consumer.html)、[中文帮助](https://github.com/taosdata/node-red-node-tdengine/tree/d1c3606e8e13fac6ffda0c2b540ef30b870664d8/locales/zh-CN)。

**通信路径依赖 TDengine 官方 WebSocket 连接器和 taosAdapter。**

```mermaid
flowchart LR
    SRC["Inject / MQTT / OPC UA / Modbus"] --> MAP["Function / Change：组织数据和 SQL"]
    MAP --> OP["tdengine-operator"]
    CFG["TDengineServer 配置"] -.-> OP
    OP <--> SDK["@tdengine/websocket"]
    CON["tdengine-consumer"] <--> SDK
    SDK <--> ADP["taosAdapter：ws / wss"]
    ADP <--> DB["TDengine"]
    OP --> OUT["Debug / 看板 / 业务处理"]
    CON --> ALERT["Switch / 告警处理"]
```

MQTT、OPC UA、Modbus 数据采集由 Node-RED 生态中的其他节点完成。TDengine 插件负责数据库操作；官方示例采用 Inject 和 Function 模拟智能电表，用 operator 写入、定时查询，再用 consumer 接收超限数据。

本地连接使用 taosAdapter 的 WebSocket 服务，示例端口为 6041；云端示例使用 `wss` 和 token。主机/端口模式在代码中构建 `ws://`，需要 `wss` 时通过连接串配置。

Operator 每次处理消息都获取连接，完成后调用 `conn.close()`。这里不能理解成每次一定新建和断开物理 WebSocket：检查 SDK 3.1.8 和当前 3.5.0 的源码后，确认底层 `WsClient` 从共享连接池获取连接，`close()` 将连接归还池。节点封装本身没有提供池大小、最大并发、排队长度等配置。

`TDengineServer` 每 5 秒执行 `select server_version()` 检查连接状态，通过事件通知 operator，显示灰色连接中、绿色正常、红色异常。Consumer 的重连间隔也是固定 5 秒，未在节点界面提供退避策略配置。

来源：[官方场景文档](https://docs.tdengine.com/ecosystem-integrations/iot/Node-RED/)、[连接和健康检查实现](https://github.com/taosdata/node-red-node-tdengine/blob/d1c3606e8e13fac6ffda0c2b540ef30b870664d8/tdengine-operator.js#L105)、[SDK 3.1.8 连接池](https://github.com/taosdata/taos-connector-node/blob/20e4152554721f067723068300718469ecdfbe2c/nodejs/src/client/wsConnectorPool.ts)、[SDK 版本元数据](https://registry.npmjs.org/@tdengine/websocket)。

**消息协议遵循 Node-RED 常见的“请求放 topic、结果放 payload”习惯。**

查询输入示例：

```javascript
msg.topic = "SELECT * FROM test.d0 LIMIT 10";
return msg;
```

查询输出示例：

```javascript
{
  topic: "SELECT * FROM test.d0 LIMIT 10",
  isQuery: true,
  payload: [
    { ts: 1749609744000, current: 20, voltage: 200, phase: 5 }
  ]
}
```

写入及其他非查询操作的输出示例：

```javascript
{
  topic: "INSERT INTO test.d0 VALUES (NOW, 20, 200, 5)",
  isQuery: false,
  payload: {
    affectRows: 1,
    totalTime: 3,   // 总耗时，毫秒
    timing: 1683311 // 服务端执行耗时，纳秒；实际 JS 类型取决于连接器
  }
}
```

Operator 复用原来的 `msg`，覆盖 `payload`、设置 `isQuery`，其他消息属性可以继续向后传递。查询结果按列名组装为对象数组；写入结果字段使用包中的实际拼写 `affectRows`。

Consumer 输出示例：

```javascript
{
  topic: "topic_overload",
  database: "test",
  vgroup_id: 4,
  precision: 0,
  payload: [
    { tbname: "d1", current: 31, voltage: 217 }
  ]
}
```

Consumer 的 `topic` 是订阅主题名，而 operator 的 `topic` 是 SQL 字符串；这是不同节点各自的约定。错误主要通过 Node-RED 的 Catch 节点处理，没有单独的错误输出端口。用户可以将 Catch 连接到 Debug 或业务错误处理流程。

来源：[发布版本 README](https://github.com/taosdata/node-red-node-tdengine/blob/d1c3606e8e13fac6ffda0c2b540ef30b870664d8/README.md)、[消息处理实现](https://github.com/taosdata/node-red-node-tdengine/blob/d1c3606e8e13fac6ffda0c2b540ef30b870664d8/tdengine-operator.js#L415)、[消费结果组装](https://github.com/taosdata/node-red-node-tdengine/blob/d1c3606e8e13fac6ffda0c2b540ef30b870664d8/tdengine-consumer.js#L141)。

**官方示例把“写入—查询—告警—错误处理”完整串起来，这一点值得直接借鉴。**

示例先创建电表超级表和子表；每秒模拟设备数据写入；每分钟查询平均电流、电压等结果；提前创建数据库 topic，筛选电流或电压超限的数据；consumer 将其送入告警流程。所有操作的错误再统一汇入 Catch。

这里的数据库建模和 topic 创建在文档中由 CLI 预先完成，并没有做成可视化建模界面。仓库提供了 `demo/flows.json`，便于手动导入；但发布包未使用 Node-RED 约定的根目录 `examples/`，不应把它等同于规范的内置 Examples 菜单交付。

对于 IoTDB，可复用同样的案例结构：设备测点写入、历史时间范围查询、窗口聚合、错误处理。真正的订阅示例应等待 IoTDB 2.0.11 的接口与客户端支持核实后再安排。

来源：[官方场景说明](https://docs.tdengine.com/ecosystem-integrations/iot/Node-RED/)、[示例 flow](https://github.com/taosdata/node-red-node-tdengine/blob/d1c3606e8e13fac6ffda0c2b540ef30b870664d8/demo/flows.json)、[Node-RED 打包规范](https://nodered.org/docs/creating-nodes/packaging)。

**与其他数据库节点对照后，可以看到两种常见产品路线。**

| 对照项 | TDengine 官方插件 | MySQL：`node-red-node-mysql` | InfluxDB 社区插件：`node-red-contrib-influxdb` |
| --- | --- | --- | --- |
| 节点组织 | 通用 SQL operator + consumer + 连接配置 | 通用 SQL 节点 + 连接配置 | 查询 `in`、写入 `out`、批量 `batch` + 连接配置 |
| 查询输入 | `msg.topic` | `msg.topic` | 节点内查询配置或 `msg.query` |
| 查询输出 | `msg.payload` 对象数组 | `msg.payload` 结果 | `msg.payload` 结果 |
| 数据写入 | 使用者构造 SQL | SQL，可用 `msg.payload` 提供占位参数 | `msg.payload` 直接提供字段、标签、时间戳或批量点 |
| 批量处理 | 可以提交多行 INSERT SQL；未提供结构化批写节点或跨消息攒批设置 | 取决于 SQL 和底层驱动用法 | 有专门的 batch 节点和结构化批量格式 |
| 事件订阅 | 有独立 consumer | 所参考 README 未提供同类能力 | 所参考插件文档未提供同类能力 |
| 错误和完成通知 | 文档指导 Catch；完成时机存在下述问题 | 使用 Node-RED 节点机制 | 文档明确说明 Catch、额外错误信息和 Complete 支持 |
| 适合学习的点 | 节点少、SQL 能力覆盖面广、工业案例完整 | 参数化查询和通用 SQL 消息习惯 | 结构化写入、批量节点、时间精度配置 |

通用 SQL 路线开发面小、能力覆盖广，但用户需要写 SQL；结构化写入路线能把协议节点输出的 JSON 更直接地映射到数据库。对于工业时序数据，两种方式并存更容易同时服务开发者和低代码用户。这是基于以上样本的设计判断，不代表市场份额统计。

来源：[MySQL 节点 README](https://github.com/node-red/node-red-nodes/blob/master/storage/mysql/README.md)、[InfluxDB 节点文档](https://flows.nodered.org/node/node-red-contrib-influxdb)、[配置节点规范](https://nodered.org/docs/creating-nodes/config-nodes)。本次查询到 MySQL 最新 npm 版本为 3.0.4，InfluxDB 为 0.7.0；对照用于理解设计方式，不是对这些插件全部版本进行兼容或质量认证。

**实现中有几处需要改进的地方，不能仅凭官方身份推定生产成熟度。**

| 观察 | 证据与适用范围 | 对 IoTDB 的启示 |
| --- | --- | --- |
| 默认连接串可包含明文凭据 | `uri` 是普通 `defaults` 字段，默认形式带用户名和密码；单独的 user/password 才进入 `credentials`。带 token 的 URI 同样属于普通字段 | 地址与秘密分开；密码/token 放入 Node-RED credentials；日志脱敏；导出 flow 不包含秘密 |
| 异步 `done()` 过早且重复调用 | Operator 在回调尚未完成时进入 `finally` 调用 `done()`，成功回调又调用一次；隔离模拟已复现 | 每条消息仅在真实完成后通知一次；按官方约定使用 `done(err)` 触发 Catch |
| 写错误携带的上下文不一致 | 写入失败分支调用 `node.error(err, sql)`，而查询分支是 `node.error(err, msg)` | 保留原消息、关联 ID、数据库错误码，统一读写错误结构 |
| 查询结果全部累积到内存 | `rows.push(obj)` 直到结果结束后一次发送；节点没有最大行数或分块配置 | 设置结果上限，按需支持分页或分块；明确截断行为 |
| 未实现结构化参数绑定写入 | 存在注释掉的 statement 代码；实际操作走 `conn.exec(sql)`，没有完成参数绑定链路 | 区分原始 SQL 和结构化写入；不能把 `msg.payload` 数组误认为已支持绑定或攒批 |
| BigInt 没有统一成可直接 JSON 序列化的输出 | Consumer 对 `BIGINT` 分支构造 `BigInt`，日志用 replacer 转字符串，但发送的消息保持 BigInt；模拟结果 `JSON.stringify` 失败 | 为 INT64、时间戳明确输出契约；超出 JS 安全整数范围时使用十进制字符串等无损格式 |
| 关闭自动提交不等于等待业务 ACK | Consumer 在 `autoCommit=false` 时仍于 `node.send()` 后调用 `consumer.commit()`；模拟顺序为 `send → commit` | 说明消费位点何时提交；未建立下游确认协议时不承诺端到端 exactly-once |
| Consumer 关闭处理存在未定义变量 | `startPolling()` 注册的关闭监听器访问 `pollTimeoutId`，文件中没有定义；模拟关闭回调得到 ReferenceError | 测试重复部署、断连重连、关闭中连接完成等生命周期场景 |
| 健康检查产生重复 info 日志 | 每 5 秒成功检查后仍记录 `connected → connected`；公开 issue #8 反映小型设备日志过多 | 仅在状态变化时记录 info，周期细节使用 debug，并提供合理的日志控制 |
| 示例、依赖范围和发布规范还有完善空间 | 示例在 `demo/`；SDK 依赖写成 `>=3.1.8`，没有主版本上界；源码使用若干 SDK 下划线字段 | 使用 `examples/`；测试明确的 SDK 范围；优先依赖公开接口并记录兼容矩阵 |

关于 BigInt：模拟验证了源码中明确的 `BIGINT` 分支行为，并不声称所有真实查询结果都一定包含 BigInt；真实值类型还受数据库列类型和 SDK 映射影响。

关于连接生命周期：配置节点和 consumer 关闭时均调用 SDK 的全局 `taos.destroy()`。检查的 SDK 实现会清理共享池中的空闲连接，因此多个配置节点共享进程时，资源归属值得进一步验证；本次没有据此断言其他节点的在途请求必然失败。

来源：[URI 与凭据定义](https://github.com/taosdata/node-red-node-tdengine/blob/d1c3606e8e13fac6ffda0c2b540ef30b870664d8/tdengine-operator.html#L59)、[Operator 异步处理](https://github.com/taosdata/node-red-node-tdengine/blob/d1c3606e8e13fac6ffda0c2b540ef30b870664d8/tdengine-operator.js#L415)、[全量结果累积](https://github.com/taosdata/node-red-node-tdengine/blob/d1c3606e8e13fac6ffda0c2b540ef30b870664d8/tdengine-operator.js#L297)、[未完成的绑定写入](https://github.com/taosdata/node-red-node-tdengine/blob/d1c3606e8e13fac6ffda0c2b540ef30b870664d8/tdengine-operator.js#L185)、[消费转换及提交](https://github.com/taosdata/node-red-node-tdengine/blob/d1c3606e8e13fac6ffda0c2b540ef30b870664d8/tdengine-consumer.js#L141)、[关闭监听器](https://github.com/taosdata/node-red-node-tdengine/blob/d1c3606e8e13fac6ffda0c2b540ef30b870664d8/tdengine-consumer.js#L255)、[日志 issue #8](https://github.com/taosdata/node-red-node-tdengine/issues/8)、[Node-RED credentials 规范](https://nodered.org/docs/creating-nodes/credentials)、[Node-RED 消息生命周期规范](https://nodered.org/docs/creating-nodes/node-js)。

**本项目插件名确定为 `node-red-node-iotdb`，同时兼容 Apache IoTDB 和 TimechoDB。**

用户于 2026-11-08 确定上述插件及 npm 包名。两个数据库使用同一个插件，共同能力采用统一节点和消息接口，版本及功能差异按实际服务端能力处理。具体支持范围通过联调验证并记录兼容矩阵。

作为生态调研背景，Node-RED 官方打包文档要求 2022-01-31 之后首次发布的新包采用 npm scope，TDengine 的包名前缀也在 issue #6 中被提出。该背景保留供发布环节参考；本项目命名以用户确定的 `node-red-node-iotdb` 为准。

来源：[包名 issue #6](https://github.com/taosdata/node-red-node-tdengine/issues/6)、[Node-RED Naming](https://nodered.org/docs/creating-nodes/packaging#naming)。

**本项目可以和 TDengine 一样收敛为三个注册节点类型。**

| 节点类型 | 定位与接口 | 验收关注点 |
| --- | --- | --- |
| `iotdb-server` | 配置节点，共享地址、凭据、连接超时及默认模型；敏感凭据使用 Node-RED credentials | 测试连接；多个业务节点复用；关闭一个节点实例不干扰其他连接 |
| `iotdb-operator` | 通用 SQL 输入/输出节点；首版由 `msg.topic` 提供 SQL，查询和非查询共用 | 明确查询/执行模式和结果契约；一次消息只调用一次 `done`；限制结果行数并保持时间与 INT64 精度 |
| `iotdb-consumer` | 订阅数据源；引用 `iotdb-server`，按模型选择 Topic/Consumer 配置并输出记录批次 | 检查服务端订阅能力；处理关闭、重连和流控；支持自动提交或可追踪的手动 ACK |

这和 TDengine 插件一样是“一个共享配置节点 + 一个通用 operator + 一个 consumer”。因此首版不另注册 `iotdb-write` 或 `iotdb-ack`：结构化写入先由 operator 执行明确的 SQL；如果后续低代码用户对记录映射和批写需求足够强，再把 `iotdb-write` 作为第四种类型评估。手动确认不新增类型，放在 `iotdb-consumer` 的输入契约中：输出消息带不透明 ACK token，下游处理完成后把 token 回送到同一 consumer 节点；若多分支处理，只有所有分支汇合后才回送。自动确认可作为简单场景选项，但不能宣称等同于下游业务成功。

三类型降低了初始画布上的概念数，代价是 `iotdb-operator` 对低代码用户仍要求写 SQL；把 ACK 控制输入并入 `iotdb-consumer` 也比独立 ACK 节点更不直观，因此编辑帮助和导入示例要演示回送与多分支汇合。Topic/Consumer 属于服务端原生订阅，不能用定时 SQL 节点冒充。

以上是产品设计，不代表插件已经实现。TimechoDB 2.0.12.1 本地已验证树模型原生 Topic/Pull Consumer/手动提交；Apache IoTDB 2.0.11 本地发行构建的订阅功能仍是编译时关闭。`@iotdb/client` 没有公开的 Node.js Consumer API；实测使用的是 TimechoDB 安装包内的 Java SDK。因此三个 Node-RED 节点类型可以保持统一，但 Consumer 运行时需要 Java SDK 桥接或独立的 Node.js Consumer 实现，并按服务端版本和模型做能力探测。树模型与表模型的 Topic 语法、范围参数和兼容版本必须显式区分，不能从 TDengine 的 taosAdapter/WebSocket 架构推断 IoTDB 接口。

建议的 P0 验收还包括：查询和非查询消息保留上下文并正确触发 Catch；INT64 和时间戳不丢精度；凭据不进入 Flow 导出或日志；重复部署、关停、断线重连及配置节点共享得到验证；`examples/` 展示 SQL 写入/查询、订阅、手动 ACK 和错误处理。P1 再评估结构化写节点、批量攒批、并发队列与结果分块。

一个有辨识度的首版目标是：保留 TDengine 的简单 SQL 使用方式，同时让 MQTT/OPC UA/Modbus 上游产生的结构化记录能较少转换就写入 IoTDB，并让查询结果直接接 Debug、图表或业务节点。

**核验记录用于限定结论的可信范围。**

- 下载并检查 npm `1.0.3` 发布包，SHA-512 与 registry 的 integrity 一致。
- 发布包中的两个 `.js`、两个编辑器 `.html` 和 `package.json`，与 npm `gitHead` 对应 GitHub 文件逐字节一致。
- 检查 SDK `3.1.8` 和本次查询到的最新 `3.5.0` 中的连接池获取/归还路径，确认连接池由 SDK 提供。
- 在隔离 Node.js VM 中执行实际节点源码，替换数据库 SDK 和 Node-RED 对象，不发起数据库连接。Operator 的观测顺序为 `请求连接 → done → 查询开始 → 连接归还 → send → done`。
- Consumer 模拟检查观测到：BIGINT 分支输出 JS `bigint`；原生 `JSON.stringify` 抛错；`autoCommit=false` 时 `send` 后立即 `commit`；关闭监听器报告 `pollTimeoutId is not defined`。
- 未执行真实数据库集成、UI 交互、重连长稳或性能测试，因此不提供吞吐、延迟、可靠性保证或完整生产缺陷清单。

本次调研产物只新增研究文档，不修改 IoTDB 配置或运行状态。
