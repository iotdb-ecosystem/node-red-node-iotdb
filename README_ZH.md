# @timecho/node-red-node-iotdb

[English](README.md) | 中文

面向 Apache IoTDB 与 TimechoDB 的 Node-RED 节点：为树/表模型提供统一的 SQL 接口，并提供带手动 ACK 的原生 Topic 订阅。

[![CI](https://github.com/iotdb-ecosystem/node-red-node-iotdb/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/iotdb-ecosystem/node-red-node-iotdb/actions/workflows/ci.yml)

## 功能

- `iotdb-server` 是共享配置节点：地址、模型、数据库、Node-RED credentials、超时和队列限制；树、表各使用一个独立配置节点，共用连接不允许改变其他 operator 的模型或库。
- `iotdb-operator` 执行固定 SQL 或 `msg.topic` 中的 SQL，覆盖查询、写入和管理；`msg.iotdb` 提供 operation、model、columns、rowCount、timestampPrecision，INT64 始终输出十进制字符串，单次响应上限 10,000 行 / 8 MiB，超限时整个请求报错而不是悄悄截断。
- `iotdb-consumer` 从已有原生 Topic 拉取，使用稳定的 groupId 与 consumerId，输出不透明的 `ackToken`；把 token 回送同一节点即确认，也可以 `pause` / `resume`。连接失效时 consumer 报告 `RECOVERY_REQUIRED` 并停止拉取，持久化标记用于阻止同一 Topic/组直接建立新消费起点；标记不保存消息或消费位点。
- 查询通过隔离且锁定版本的 `@iotdb/client@2.0.11` 适配层在受限 Worker 中执行，保留原始整数与逻辑列映射；超时会终止该连接，**写入不会自动重试**，调用方需判断未知执行结果。

## 兼容性

| 服务端 | 数据模型 | SQL | 原生订阅 | Node.js / Node-RED |
| --- | --- | --- | --- | --- |
| TimechoDB 2.0.12.1 | 树模型 | 已验证 | snapshot / incremental，存活会话手动 ACK | >= 22.9.0 / >= 4.1.0 |
| TimechoDB 2.0.12.1 | 表模型 | 已验证 | snapshot / incremental，存活会话手动 ACK | >= 22.9.0 / >= 4.1.0 |
| Apache IoTDB 2.0.11 | 树模型 | 已验证 | 发行构建编译关闭；节点明确报错 | >= 22.9.0 / >= 4.1.0 |
| Apache IoTDB 2.0.11 | 表模型 | 已验证 | 发行构建编译关闭；节点明确报错 | >= 22.9.0 / >= 4.1.0 |

`engines` 要求 Node.js >= 22.9.0，`node-red.version` 要求 Node-RED >= 4.1.0；验证运行于 Node.js 22.22.1 / 24.19.0 与 Node-RED 5.0.9。Node-RED 4.1 本身、其他服务端版本以及集群部署均未认证，详见[兼容矩阵](docs/compatibility.md)。

## 构建

前置条件：Node.js >= 22.9.0，以及一套 Node-RED >= 4.1。仅使用 SQL 功能时无需编译。

```bash
git clone https://github.com/iotdb-ecosystem/node-red-node-iotdb.git
cd node-red-node-iotdb
npm ci
```

在 Node-RED 用户目录安装指定版本，然后重启 Node-RED：

```bash
cd ~/.node-red
npm install @timecho/node-red-node-iotdb@0.0.2
```

订阅节点背后的 Java 桥接需要单独编译，**CI 不构建它**：

```bash
export IOTDB_SUBSCRIPTION_CLASSPATH='/path/to/approved-sdk/lib/*'
npm run build:bridge
```

`npm run build:bridge` 需要 JDK 17，以及与服务端相匹配的官方 Java SDK 及其依赖；SDK 既不随仓库也不随 npm 包分发。已有编译产物的部署只需 Java 17 运行时；没有编译产物时会使用 Java 源文件启动，需要 JDK。生产使用前应固定经验证的包版本，设置 Node-RED `credentialSecret`，并按[部署说明](docs/operations.md)配置身份验证与网络边界。

## 测试

```bash
npm ci
npm run check   # 对节点入口与 lib 模块做语法检查
npm test        # 21 项单元与 Node-RED 测试，无需服务端
```

CI 在 Node.js 22.x 上只运行这三条命令，不执行其他脚本。依赖服务端的套件单独运行，且从不进入 CI：`npm run test:integration`、`npm run test:acceptance` 与 `npm run test:server-contract` 需要 `IOTDB_TEST_HOST`、`IOTDB_TEST_PORT`、`IOTDB_TEST_PASSWORD`，原生订阅测试还需 `IOTDB_SUBSCRIPTION_CLASSPATH`。集成测试会创建随机 `nr_test_` 命名空间、Topic 和消费组，并清理自己的资源；未提供密码时数据库测试会跳过，跳过不等于通过。

## 配置

| 字段 | 说明 |
| --- | --- |
| 地址与模型 | 每个模型一个 `iotdb-server`；共用连接不允许 `USE` 或 `SET SQL_DIALECT`，请修改配置 |
| 数据库 | operator 使用的默认数据库 |
| 凭据 | 用户名与密码通过 Node-RED credentials 保存，不写入流程文件 |
| 超时 | 约束单次 SQL 调用；超时终止连接，写入结果对调用方未知 |
| 队列限制 | consumer 待确认批次上限，达到后自动停止新 poll |
| 模式 | `auto`、`query` 或 `execute`；自动分类不明的 SQL 应手动指定模式 |

SQL 按原文执行，不提供占位符替换，不要直接拼接不可信输入。错误交给 Catch 路径，`msg.iotdb.error` 包含稳定错误分类；Complete 在实际操作完成后触发。

## 用法

1. 新建 `iotdb-server` 配置节点，填写地址、模型与凭据。
2. 添加 `iotdb-operator` 节点并选择该服务配置，然后注入 SQL：

```javascript
msg.topic = "SELECT temperature FROM root.factory.device01 LIMIT 100";
return msg;
```

查询输出的 `msg.payload` 为对象数组，非查询成功为 `{success:true}`，原消息的其他字段保留。

3. 需要原生订阅时添加 `iotdb-consumer` 节点，选择已有 Topic 并填写稳定 groupId 与 consumerId：

```javascript
// consumer 输出示意
{
  topic: "temperature_topic",
  payload: [{source: "root.factory.device01", timestamp: "1794133480573", values: {temperature: 25.5}}],
  iotdb: {model: "tree", consumerGroupId: "alarms", consumerId: "worker1", ackToken: "opaque-token"}
}
```

默认手动 ACK：下游全部必要处理成功后，保留 `msg.iotdb.ackToken` 回送同一 consumer（可显式设置 `msg.iotdb.action = "ack"`），ACK 输入成功后不再发出数据消息。多分支处理应在汇合成功后 ACK。`delivery` 模式在 `node.send()` 后提交，只表示已交付流程，不能代表下游业务成功；未确认消息可能重投，业务需要幂等处理。

## 项目状态

由 Timecho 工程师在本组织内维护；以 @timecho/node-red-node-iotdb 发布到 npm。

## 上游来源

本项目是 [`kevinpan45/node-red-contrib-tdengine`](https://github.com/kevinpan45/node-red-contrib-tdengine) 的 Apache IoTDB 对应实现，该上游是面向 TDengine 的消息中间件集成。上游仓未声明可复用的开源协议，因此本项目是面向 Apache IoTDB 独立编写的实现，仅参考上游的功能范围与行为，不含上游代码。

## 许可证

Apache-2.0，见 [LICENSE](LICENSE)。
