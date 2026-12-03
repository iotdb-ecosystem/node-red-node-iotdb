# 验证范围与运行行为

本文件归纳 `@timecho/node-red-node-iotdb@0.0.2` 的功能验证范围。该版本更新发布说明和仓库元数据，运行代码沿用 `0.0.1`。

## 已验证功能

- 注册 `iotdb-server`、`iotdb-operator`、`iotdb-consumer` 三种节点，并通过真实 Node-RED 流程执行 SQL 和原生订阅。
- TimechoDB 2.0.12.1 树、表模型的 SQL 查询、写入、数据类型转换、Topic snapshot/incremental 订阅和存活会话手动 ACK。
- Apache IoTDB 2.0.11 的树、表 SQL；该发行构建未启用原生订阅时，节点返回明确错误。
- SQL 队列、行数/字节上限、连接超时、错误脱敏、Flow 凭据存储和消息上下文。
- 订阅实际断网时检测连接状态；暂停或等待 ACK 时也检查桥接连接健康度。

详细版本范围见[兼容矩阵](compatibility.md)，自动化结果见[验证报告](validation-report.md)。

## 订阅生命周期行为

- TimechoDB 2.0.12.1 在 Consumer CLOSE 或不活跃清理时取消订阅关系并清理组进度文件。相同 Topic 和消费组重新订阅时，未确认记录及停机期间写入是否重新投递取决于服务端的进度保留行为；本版本实测的同组重开窗口内未收到这些记录。
- 插件首次连接尝试前，会在 Node-RED userDir 写入持久化标记。检测到连接丢失后，consumer 报告 `RECOVERY_REQUIRED`、使旧 ACK token 失效并停止拉取；再次部署同一 Topic/组时，已有标记会阻止直接建立新的消费起点。
- 该标记只记录启动尝试身份和时间，不保存消息或消费位点。重启前应核对下游处理记录与数据库数据，并按[运行说明](operations.md)完成数据核对或补数。
- `positions`/`seekAfter` 在已有位点且 WAL 保留的受控场景中重放过停机数据。空位点、新 Region、WAL 清理边界及并发 ACK 需要分别验证；桥接目前不会把这项研究流程作为自动恢复步骤。
- 连接健康检查用于识别 SDK 空 poll 掩盖的网络故障。它会让失效会话明确停下，恢复连接后仍需按上述步骤核对状态。

## 验证命令

```bash
npm ci
npm test
npm run check
npm run test:integration
npm run test:acceptance
npm pack --dry-run
```

集成测试使用独立的随机测试命名空间、Topic 和消费组。`test:acceptance` 覆盖 Consumer 关闭后使用同一 Topic/组重新启动、检查未确认及离线记录的投递并执行 ACK。运行数据库测试前，应配置与待测服务端版本相匹配的测试地址、凭据和订阅 SDK。

首次连接尝试会创建持久化标记。重新运行同一 Topic/组的测试前，应先查看[恢复状态处理说明](operations.md)，不要为了重新运行而自动删除标记。
