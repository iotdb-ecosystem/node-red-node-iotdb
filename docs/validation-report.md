# 验证报告：2026-11-08 至 2026-11-19

功能验证针对 `node-red-node-iotdb@0.1.0-rc.2` 实现；2026-11-20 将相同运行时代码打为包版本 `0.0.1`。`0.0.2` 更新文档和仓库元数据，没有修改插件运行逻辑。SQL 和存活会话中的订阅闭环按下列范围进行过验证；断连、关闭及同组重开行为单独记录，避免与存活会话结果混为一谈。

## 环境与版本

- 开发与测试：Ubuntu 26.04 LTS，Node.js 22.22.1，Java 17.0.20.1，Node-RED 5.0.9。
- 主数据库：Windows 本机 TimechoDB 2.0.12.1 / c05111d，ms 精度，原生订阅已启用。
- Apache 对照：同一 Windows 机器上的隔离 Apache IoTDB 2.0.11 / 7c0de06，RPC 16667，ns 精度。使用独立配置、端口和数据目录；未覆盖用户原有安装的数据。
- Ubuntu 通过 loopback SSH 转发连接数据库。结果包含该网络路径的开销，不能当作本机纯数据库性能。
- SQL SDK 固定 `@iotdb/client@2.0.11`；订阅使用 TimechoDB 2.0.12.1 配套官方 Java SDK。SDK 不包含在 npm 产物中。

## 自动化检查

| 检查 | 实际结果 | 证据 |
| --- | --- | --- |
| 单元与真实 Node-RED helper 运行时 | 21/21 通过，0 跳过 | `npm test`，Ubuntu `.dev/unit-tests.log` |
| 数据库集成 | 18/18 通过，0 跳过 | `test/integration/*.test.js`，Ubuntu `.dev/integration-rc2.log` |
| 插件重开行为 | 重启同一 Topic/组时报告 `RECOVERY_REQUIRED`，不会直接建立新的消费起点 | `test/acceptance/durable-recovery.test.js` |
| 服务端原生 close 行为 | CLOSE/不活跃清理会取消订阅；同组重开观察窗口内未返回关闭前未确认及停机期间写入的记录 | `test/server-contract/close-progress.test.js` |
| 实际 SQL 网络故障 | 通过：丢弃已执行写入的响应，SQL 仅转发一次；随后重连查询确认已写入 | `test/integration/faults.test.js` |
| 实际凭据错误 | SQL 与订阅均拒绝，返回错误不含所用密码 | 同上 |
| 数据完整性 | INT64 上下界、ns 时间戳、NULL、Unicode、重复列、BOOL/BLOB/DATE 通过 | 数据库、Apache 和边界集成用例 |
| 订阅停止保护 | Java 强杀、跨 12 秒停机、旧 token、重部署阻止重新连接通过 | `test/integration/recovery.test.js` |
| 订阅实际断网 | 树/表在等待 ACK 时断开代理，明确报告 RECOVERY_REQUIRED；SDK 空 poll 不再被当作健康空闲 | `test/integration/subscription-network.test.js` |
| 受控重放研究 | 树/表在已有位点且 WAL 保留的用例中，`seekAfter` 可重放停机数据；超限批次可用 `seekToBeginning` 再处理 | recovery / subscription-edges；边界见接口调查 |
| UI 与实际 Flow | 三类型注册、SQL 操作模式、密码控件、树表选项、示例查询已测 | `tools/editor-smoke.js`、`tools/install-demo.js` |

测试用例按真实服务端行为调整后，分别记录插件 Consumer 重开与原生 SDK close/reopen 的观测结果；测试框架重复注册、null/undefined 断言及服务端异步清理等运行问题已修正，结果只统计完整结束的测试运行。

## 有界持续运行

通过真实 Node-RED 流程写入数据库，原生 consumer 输出后回送手动 ACK。每个模型目标负载为每秒一批、每批 200 行。以下 300 秒记录来自上一候选版本，不把它当作 rc.2 已做相同时长测试的证据。

| 300 秒运行 | 树模型 | 表模型 |
| --- | ---: | ---: |
| 写入行数 | 59,800 | 59,800 |
| 收到不同记录数 | 59,800 | 59,800 |
| 总投递记录数 | 59,800 | 59,800 |
| 已确认批次数 | 297 | 296 |
| 写入延迟 p50 | 9.60 ms | 9.46 ms |
| 写入延迟 p95 | 24.53 ms | 25.71 ms |
| 最大写入延迟 | 1,931.62 ms | 1,931.18 ms |

本轮流程错误为 0，测试记录未观察到缺失或重复。测试进程还维护全量记录 ID 集合用于核对，采样 RSS 约 140–177 MiB；单个 Java 进程 RSS 约 210–232 MiB，高于配置的 128 MiB Java 堆上限。堆配置与进程 RSS 是不同指标；该次 5 分钟观测只描述当次采样。

加入停止保护后又进行 60 秒复测，树/表各 11,400 行全部收到并确认，错误为 0。该轮与其他集成测试同时运行，写入 p95 约 1.62 秒；这是资源竞争下的观测值，不与前一轮混合汇报。

原始报告由开发工作区保存为 `.dev/soak-report-20261108.json` 和 `.dev/soak-guard-report-20261108.json`。本报告的持续运行观测时长为 5 分钟、60 秒及独立 60 秒；日级运行、大规模设备数、多 DataNode、故障转移和容量场景不在这些记录范围内。

`rc.2` 增加连接健康检查后完成独立 60 秒复测：树、表各写入并收到 11,600 条，分别 ACK 53 批，无缺失、重复或流程错误。该轮同时执行集成测试，写入 p50 约 12.6/12.2 ms、p95 约 1.45 s，不用于承诺生产性能。原始记录为 `.dev/soak-rc2-report-20261108.json`。

## 本轮恢复接口研究

真实 SDK 在 22 秒代理断网中持续返回空 poll，没有向调用方抛出异常；树/表分别观察到 53/54 次空 poll，服务端订阅关系消失。恢复网络后继续观察约 27.5 秒，进程仍存活但没有收到后续测试记录。此结果用于实现并验证 rc.2 的连接状态检查；该用例观察的是健康检测行为，不包含自动重订阅流程。

将真实序列号 1 的 checkpoint 改成未产生的 1,000,001 后，树/表 `seekAfter` 均被接受，`positions` 返回请求值。该实验不是实际 WAL 过期测试；它证明 seek 成功不能用作位点有效性的验证。详细步骤、证据及需明确的恢复契约见[接口调查](research/subscription-recovery-contract.md)。

## Docker 数据库重开场景：2026-11-19

使用 dev2 独立 Node-RED 容器连接用户指定的 TimechoDB `192.168.99.26:6667`。实测版本为 `2.0.12.1 / c05111d`，时间精度 `ms`；容器内插件为 `0.1.0-rc.2`。数据库凭据只从容器 secrets 文件加载，没有写入脚本或报告。

| 模型 | 插件 consumer 重开 | 原生 SDK 同组重开 |
| --- | --- | --- |
| 树模型 | 首条未确认记录已收到，写入离线记录后重开触发 `RECOVERY_REQUIRED`；重开流程未输出这两条记录 | 重开后约 17.9 秒内 37 次 poll 均为空；观察窗口内未输出未确认记录或离线记录 |
| 表模型 | 首条未确认记录已收到，写入离线记录后重开触发 `RECOVERY_REQUIRED`；重开流程未输出这两条记录 | 重开后约 17.9 秒内 37 次 poll 均为空；观察窗口内未输出未确认记录或离线记录 |

原生对照绕过插件 Consumer 的持久化标记，使用插件内 `BridgeClient` 调用匹配版本 Java 订阅 SDK；关闭前两模型均收到 counter `1`，关闭后各写入 counter `2`，然后以相同 Topic、消费组及 Consumer ID 重开。该次观察窗口内，原生 SDK 未返回 counter `1` 或 `2`；插件 Consumer 的 `RECOVERY_REQUIRED` 表示需要对照业务记录核对消费进度。

首轮尝试使用新建数据库时，树/表在 SchemaRegionGroups 创建阶段返回错误，未进入订阅步骤，因此不纳入订阅场景数据。复测使用已有 `root.ai_demo` 和 `node-red` 数据库。四个测试对象的 Topic 和 schema 均在结束后由独立只读查询确认不存在；Node-RED 容器最后检查为 `running healthy`。

本机脱敏证据位于 `.dev/dev2-retests/`；插件报告为 `durable-recovery-retest-1795083734706.json`，原生 SDK 对照为 `native-close-progress-1795084344877.json`。这组记录描述 TimechoDB 2.0.12.1 上的树、表同组重开观测。

## 安装包与依赖

`tools/verify-package.js` 会打包、检查文件白名单、在新目录安装 tarball、审计运行依赖、启动独立 Node-RED，再执行包内示例的真实版本查询并校验凭据存储。每个交付包另附 `package-verification.json` 和 SHA-256；报告字段逐项记录对应检查结果。

插件自身生产依赖审计为零漏洞。Node-RED 开发运行环境固定补丁后无 high/critical，仍有 35 条 moderate 依赖链，根问题为 npm bundled `glob` 与 `minimatch`：

- [GHSA-3g3m-2fjr-6pw4](https://github.com/advisories/GHSA-3g3m-2fjr-6pw4)
- [GHSA-g3hv-75wg-m249](https://github.com/advisories/GHSA-g3hv-75wg-m249)

开发编辑器仅监听 loopback，关闭 palette 安装/更新/上传及外部模块自动安装；这些限制降低暴露面，但不会消除依赖中的问题。

## 订阅恢复场景记录范围

后续订阅恢复场景可覆盖：未确认记录和停机写入在重启、超时、重部署及数据库故障后的处理；WAL 位点的可用范围与错误返回；首次空位点、新 Region、ACK 乱序/并发、进度文件故障，以及恢复过程中再次崩溃。测试应保留稳定 groupId，并校验每个业务记录的投递和 ACK 结果。

依据：[TimechoDB 官方 Java 订阅 API（连接超时与资源清理）](https://www.timecho.com/docs/zh/UserGuide/latest/API/Programming-Data-Subscription_timecho.html)、2.0.12.1 字节码、服务端日志以及对应的插件与原生 SDK 测试用例。官网文档与实测构建分别记录，不外推到其他版本。
