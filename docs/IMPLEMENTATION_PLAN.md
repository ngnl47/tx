# 当前基线与后续验收计划

## 当前主线

以 Due 为底座，tx 提供数据、会话及生命周期增强。当前只维护 txgame/txclient；服务级 Node、进程级排水、WS Gate、SID 邮箱、原生 Actor 分派与实体归属以[主线计划](due-native-routing-plan.md)为唯一契约来源。

- [N2 验收表](due-native-routing-plan.md)：已收口；分批证据不等于当前统一构建实测。
- [Due fork 当前清单](due-fork-retention.md)：真实调用、有效测试与保留依据。
- [N3 有限验收](due-native-routing-plan.md)：已收口；普通包九项、当前专项与继承 N2 分列，见[总表](../../txgame/docs/acceptance/n3-entry-map.md)。

文档只维护当前方案与仍有意义的证据，不保留退役原型和专属旧方案报告。新增 fork、协议或职责边界变更先评审。

## v2.6.8 升级收尾

Due 官方基线为 v2.6.8，运行依赖使用 `due-for-tx` 的 `feature/tx-integration`，`main` 保留官方版本。同一普通 test 归档的拆分、合启与最终 Mongo 读回均通过，见 [升级补验](../../txgame/docs/acceptance/due-v268-package-20261128.md)；19 条进程退出记录均为 0，临时依赖已回收。旧 N3 九项结果保留原构建适用范围。本轮不提交、不压测、不扩展生产链路。

## 生产待办与进入条件

以下为尚未覆盖的验收或部署事项，不是已经批准的自动执行清单。开启前确定实际需求、范围与验收标准。

| 事项 | 进入条件与责任边界 | 需要补齐的证据 |
| --- | --- | --- |
| 生产接入与部署 | 应用确定认证、密钥、限流、Gate 稳定地址、备份和升级策略；复用[部署要求](design.md)，不把示例能力等同生产就绪 | 部署契约及恢复步骤在目标环境可执行；控制面认证或 TLS/mTLS 等实现需求另行确认 |
| 当前版本云端容量与长期稳态 | 用户明确提供环境和目标负载；不自动租赁云实例 | 20/50 目标下完成率、P99、CPU/内存、队列及客户端计划发起延迟；现有有限验收不替代容量测试 |
| JetStream 生产可靠性 | 使用可靠任务并确定磁盘、副本及物理故障域，按[部署说明](deployment/jetstream-tasks.md)执行 | 跨宿主故障及持久化恢复；同机容器不证明生产容灾 |
| 会话积压容量 | 取得实际慢客户端、离线时长和消息大小；当前继续使用既定有界邮箱 | 容量、内存与裁剪表现，不放开无界缓存 |
| 大量 Submit 下的滚动排水 | 业务实际使用大量异步 Procedure；先确定并发、接纳额度和期限 | 排队、拒绝、结果、写回与实际退出；同步 Role/独占 World 的结果不覆盖该场景 |

配置中心与进程内热更、异常接管、自动扩容、单实体热迁移及新存储/生成器扩展，需新需求另行评估。历史榜单合并、奖励结算、赛季和 World 数据迁移属于应用业务，不列为 tx 框架待实现功能。

## 当前验收索引

- [N2 分批有效证据](due-native-routing-plan.md#n2-验收表)
- [WS 正式包](acceptance/due-ws-only-20261127.md)
- [Role actor 驻留、Room actor 销毁与写回](acceptance/due-native-resident-20261127.md)
- [Due fork 当前回归](due-fork-retention.md)
- [JetStream 部署与可靠性边界](deployment/jetstream-tasks.md)

框架数据契约继续见[实体访问](entity-access-acceptance.md)、[缓存管理](entity-cache-management-acceptance.md)。应用与生成器待办由各工程维护，不把原型报告作为当前执行入口。
