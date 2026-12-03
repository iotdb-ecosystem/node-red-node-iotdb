# 兼容矩阵

公开包 `@timecho/node-red-node-iotdb@0.0.2`。下表功能验证基于 `0.1.0-rc.2` 的运行时代码，核验日期 2026-11-08；2026-11-19 对 TimechoDB 2.0.12.1 树/表订阅进行了重开场景测试。0.0.2 更新说明与仓库元数据，未改变插件运行逻辑；具体能力以服务端和模型对应的测试为准。

| 服务端 | 树模型 SQL | 表模型 SQL | 树模型订阅 | 表模型订阅 |
| --- | --- | --- | --- | --- |
| TimechoDB 2.0.12.1 / c05111d | Windows、Ubuntu 联调通过 | Windows、Ubuntu 联调通过 | snapshot / incremental、存活会话手动 ACK；断连后 consumer 返回 `RECOVERY_REQUIRED`，重开场景需核对数据 | snapshot / incremental、存活会话手动 ACK；断连后 consumer 返回 `RECOVERY_REQUIRED`，重开场景需核对数据 |
| Apache IoTDB 2.0.11 / 7c0de06 | Ubuntu 连隔离实例通过，包括 ns 时间戳 | Ubuntu 连隔离实例通过，包括 ns 时间戳 | 发行构建编译关闭；明确报错 | 发行构建编译关闭；明确报错 |

| 组件 | 当前环境 | 验证状态 |
| --- | --- | --- |
| Windows Node.js | 24.19.0 | 单元测试及 SQL 联调通过 |
| Ubuntu | 26.04 LTS / 7.2 GiB RAM | 作为开发与集成测试主机；通过 SSH 隧道连接 Windows 数据库 |
| Ubuntu Node.js | 22.22.1 | 21 项单元/Node-RED 测试和 18 项数据库集成测试通过 |
| Node-RED | 5.0.9 | 三类型注册、配置控件、真实查询流程、加密凭据和有界持续运行已测 |
| Java | Windows 21 / Ubuntu 17.0.20.1 | 编译和原生 Tree/Table Pull Consumer 桥接通过；企业 SDK 不随 npm 分发 |
| Node.js IoTDB SDK | 2.0.11 固定版本 | 适配层覆盖高精度时间、逻辑列映射和 BLOB；升级必须重测 |

官方表模型文档说明 2.0.12.1 起支持 snapshot/incremental；incremental 仅适用于 IoTConsensus，需显式启用订阅。能力无法仅由产品名推断。节点在 SDK/服务端拒绝时明确报错，不以定时 SELECT 代替原生订阅。

TimechoDB 2.0.12.1 在 CLOSE 或不活跃清理时会取消订阅；本次同组重开测试中，插件报告 `RECOVERY_REQUIRED`，原生 SDK 在观察窗口内未返回未确认及停机期间的记录。当前节点遇到连接丢失时停止，并使用持久化标记阻止同 Topic/组被自动重建；该标记不是消费位点或数据备份。

`rc.2` 修复 SDK 空 poll 掩盖连接失效的问题，树/表等待 ACK 时的实际断网回归通过。发布验收直接测试插件 Consumer 的重启连续性；服务端 CLOSE 行为在独立 server-contract 用例中保留，客户端将来可以采用其他可靠机制满足目标。

受控 WAL 重放研究用例通过，不代表过期 WAL、动态 Region、集群切换或多消费者恢复已获支持。SQL 原生 TLS 尚未做真实证书环境联调，订阅桥不支持原生 TLS。Node-RED 4.1、其他 Node.js/数据库版本以及集群部署均未认证。首轮持续运行只有 5 分钟，不能外推为日级稳定性或性能容量保证。

详细证据见[验证报告](validation-report.md)和[验证范围](production-readiness.md)。发行包附带单独的干净安装报告及 SHA-256。
