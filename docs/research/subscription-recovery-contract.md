# TimechoDB 2.0.12.1 订阅恢复接口核验

核验时间：2026-11-08。本文记录 TimechoDB 2.0.12.1 原生订阅在关闭、超时和同组重开场景中的接口行为，以及插件的连接保护和恢复状态处理方式。

## 环境与可复现版本

- 服务端与 Java SDK：TimechoDB 2.0.12.1 / c05111d；树、表两种模型，单 DataNode，原生订阅启用，incremental + SubscriptionRecordHandler。
- 客户端：Ubuntu 26.04、Java 17.0.20.1、Node.js 22.22.1；通过 loopback SSH 转发访问 Windows 本机数据库。
- `timechodb-server-2.0.12.1.jar` SHA-256：`5225a14db10b46f17fe11bd4e2309bd8e75f31b3cb3d725b6db4c82e7ef63e6b`。
- `common-dependency.jar` SHA-256：`59502da20ee798349b7122b36dd18f1829c905768e1dcce5e6c3120f7deab848`。
- 测试工具只创建随机 `nr_test_` 资源并清理自身资源；没有更改服务端监听、配置、用户数据或服务进程。凭据由测试运行器通过环境或私有管道提供，不放入参数或报告。

## 发现一：关闭连接与取消订阅共享清理路径

用例：原生 Pull Consumer 订阅、收到一行但不 ACK、正常 close；停机期间写入第二行；以相同 groupId 和 consumerId 重开并 poll。树、表模型均未收到这两行。SQL 仍能查到这些写入。

服务端日志记录 CLOSE 前执行 `unsubscribe all subscribed topics ... before close consumer`。字节码进一步确认：

1. `SubscriptionReceiverV1.closeConsumer` 取消该 Consumer 的订阅关系。
2. `ConsensusSubscriptionSetupHandler.teardownConsensusSubscriptions` 解除相应预取队列，并调用 `ConsensusSubscriptionCommitManager.removeAllStatesForTopic`。
3. `removeAllStatesForTopic` 删除对应组/Topic 的内存状态，并调用 `deleteTopicProgressFiles` 删除持久化进度文件。

官方 Java API 文档也说明，不活跃断开会同步触发取消订阅。这是当前版本的已观察行为，不能仅因与插件的持久消费需求不符就断言违反现有文档。需要确认是否有受支持的持久消费组机制，或由客户端承担全部恢复责任的正式契约。Topic `retention.ms` 与组进度持久性是不同问题。

原始诊断用例位于 `test/server-contract/close-progress.test.js`。它验证服务端行为，不替代插件端到端验收；客户端若能通过其他可靠机制恢复，不要求这个原生用例必须通过。

## 发现二：seek 成功不证明请求位点实际存在

`tools/recovery-lab.js` 通过真实消费得到单 Region、单 Writer 的 `TopicProgress`，当前 localSeq 为 1。使用官方序列化格式，仅将 localSeq 改成尚未产生的 1,000,001，然后调用 `seekAfter`，再调用 `positions`。

| 模型 | seek 是否被接受 | positions 是否返回所请求位点 | 明确的无效位点错误 |
| --- | --- | --- | --- |
| 树 | 是 | 是 | 无 |
| 表 | 是 | 是 | 无 |

因此，`seekAfter` 成功及随后 `positions` 相等不能用来证明目标记录仍在 WAL 中。这项实验使用的是不存在的未来位点，**不是实际删除或过期 WAL 的实验**；不能把它表述为已实测“过期 WAL 一定静默丢数据”。它排除了此前考虑的客户端位点有效性检查方式。

其他已验证边界：首次 `seekToEnd` 后 `positions` 可以为空；对空 TopicProgress 调用 `seekAfter` 不会回放之前的记录。字节码显示，`ConsensusSubscriptionBroker.seekQueueToRegionProgress` 对缺失或空 RegionProgress 直接返回。已有真实位点且 WAL 仍保留时，树/表 `seekAfter` 重放停机记录通过；这只证明该受控场景。

## 发现三：SDK 可持续返回空批次而不向调用方报告连接失效

使用单独的官方 SDK 探针，连接测试专用 TCP 代理。先收到并 ACK counter=2，然后断开代理全部连接并拒绝新连接 22 秒，期间直接向数据库写入 counter=3；恢复代理后写入 counter=4。探针使用 SDK 文档中的 120 秒端点同步周期，整个网络观察小于该周期，以降低绕过代理的风险；测试同时记录断网期间收到的数据。

| 模型 | 断网期间空 poll 次数 | 22 秒后原订阅关系存在 | SDK 抛出的异常 | 本轮收到的 counter |
| --- | ---: | --- | --- | --- |
| 树 | 53 | 否 | 无 | 仅 2 |
| 表 | 54 | 否 | 无 | 仅 2 |

恢复代理后额外观察约 27.5 秒，探针进程仍存活，但没有收到 3/4。断网期间未收到数据，代理共观察到 7 次连接尝试。该结果证明“进程存活 + poll 返回空”不能作为健康订阅状态；不将其夸大为 SDK 重新订阅后已静默跳过所有数据。

插件连接保护：桥接使用已验证的 SDK protected 扩展点 `getAvailableDataNodeIds()` 检查连接可用性，poll 前后和 ACK 前检查；Consumer 在暂停、等待 ACK 时也请求健康状态。树/表断网回归中，连接失效会报 `RECOVERY_REQUIRED` 并停止；该状态用于要求调用方核对消费进度。

## 需要明确的恢复契约

下列信息决定能否在当前发行版上安全实现客户端 checkpoint；仅提供成功调用 seek 的示例不足以证明完整性：

1. CLOSE / 超时后，是否有受支持的选项保留组订阅及已提交位点？若没有，官方建议的持久化与重开流程是什么？
2. 如何查询每个 Region/Writer 可重放的最早和最晚位置，并区分合法的过滤间隙、尚未产生的位置和已被清理的位置？目标位置不可恢复时，哪一个公开 API/错误码能可靠地报告？
3. 没有活跃 Consumer 时，Topic 保留策略怎样约束 WAL 清理？时间、字节及磁盘压力之间的优先级是什么？
4. 首次空位点、停机期间出现的新 Region、Topic 删除重建，如何建立不会跳过写入的恢复边界，并验证订阅实例身份？
5. 同组多消费者与 ACK 乱序时，怎样取得可以原子保存、恢复且不会越过未确认消息的组 checkpoint？seek 的作用范围及并发隔离条件是什么？
6. SDK 在失去连接、订阅被回收或位点失效后，哪些异常保证向应用传播，哪些会被转为空 poll？

若实现自动恢复，应先依据上述接口边界验证每个 Region/Writer 的位点与 WAL 可用范围，再将 `positions` 保存和 `seekAfter` 接入恢复流程。当前节点保留连接状态检查、流控和重开保护；研究脚本用于复核特定的 WAL 保留场景。

## 复现命令与验收范围

在已授权的开发数据库环境，使用现有私有测试凭据运行器：

```bash
node tools/run-ubuntu-tests.js tools/recovery-lab.js
node tools/run-ubuntu-tests.js --test --test-concurrency=1 test/server-contract/*.test.js
node tools/run-ubuntu-tests.js --test --test-concurrency=1 test/acceptance/*.test.js
```

实验 JSON：Ubuntu `.dev/recovery-lab.json`；Windows 工作区副本 `.dev/recovery-lab-20261108.json`。网络研究 Java 探针在 `tools/SubscriptionRecoveryProbe.java`，不随 npm 插件分发。

重开场景测试位于 `test/acceptance/durable-recovery.test.js`：使用插件 `Consumer`，关闭后写入，再创建新的 Consumer，检查原未确认记录与停机期间记录是否重新投递并能 ACK。TimechoDB 2.0.12.1 的树、表用例重开后报告 `RECOVERY_REQUIRED`；该结果与当前节点的重开保护行为一致。

官网发布历史截至本次查询列出的最新版本为 V2.0.12.1（2026-10-29），下载说明为联系 Timecho 工作人员；未找到公开列出的更高修复版本。

官方依据：[Java 订阅 API](https://www.timecho.com/docs/zh/UserGuide/latest/API/Programming-Data-Subscription_timecho.html)、[订阅手册](https://www.timecho.com/docs/zh/UserGuide/latest/User-Manual/Data-subscription_timecho.html)、[发布历史](https://www.timecho.com/docs/zh/UserGuide/latest/IoTDB-Introduction/Release-history_timecho.html)。
