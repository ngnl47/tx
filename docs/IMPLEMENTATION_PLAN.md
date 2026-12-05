# 当前基线与后续验收计划

2026-12-05，G4 已完成 KCP、Room actor 回收、Gate→Pvp、Game↔Pvp 及 SID/Ack 的本机定向补验。[G4 正式入口普通/race 记录](acceptance/t2-g4-formal-20261205.md)。

同局短断恢复复用 Fightrole 凭据，新 Peer 完成 Due 握手后直接 Resume；冷恢复仍走 Current/Access。当前验收范围与普通/race 结果见[同局原票恢复专项](../../txgame/docs/acceptance/README.md#ticket-resume)。

## 独立端到端验收

2026-12-06，E0 已整理[制品交付、公开调用与首批验收计划](txe2e-plan.md)。txgame 管集群环境，txbot 管玩家连接，由独立 txe2e 使用 pytest 安排步骤并判定结果。E1 已完成 darwin/amd64 普通服务包和玩家程序的[独立目录核对](txe2e-plan.md#e1-本机制品核对2026-12-06)，E2 已完成 [txgame 环境工具启停、登录与回收验收](txe2e-plan.md#e2-独立环境验收2026-12-06)，[E3 两项普通制品端到端验收](../../txe2e/evidence/e3-darwin-amd64.json)已通过，E4 已收口。[Gate 重启入口](../../txe2e/README.md#单独验收-gate-重启)和[战斗重连定向入口](../../txe2e/README.md#单独验收战斗重连)已切换，txbot 已删除重复的 Python 单人重连段并通过[完整 battle 回归](txe2e-plan.md#e4-完整-battle-本地回归)。原构建报告继续按原范围使用。剩余系统编排迁移中，双 Gate 会话、双 Login 替换与双 Gate 重启已迁移，账号专项的建角、跨 Game 投影、跨 Gate 借号与玩家顶回均已纳入普通制品验收。见[迁移表](txe2e-plan.md#剩余系统编排迁移)。

## BON 优化与后续主线

当前按[统一实施计划](client-protocol-txbot-plan.md)记录BON、txbot与Due基座验收。BON与有限链路已收口，发生器及跨机阶段容量已有实测证据。2026-12-03用户确认实例欠费待回收，云端测试已结束；保留[压测报告](../../txbot/docs/acceptance/cloud-final-report-20261202.md)的原始通过/失败边界。前30秒细分复验仅完成本地准备、未云端发流，不计作实测。本地观测隔离、工具退役与文档收口已完成，不自动恢复压测或租机；Protobuf feature仍仅保存进度。

本地观测隔离范围：tx 不承载压测存储 I/O 计时或专属查询；txgame 保留离线快照差分与有效断言，txbot 负责发生器和外部取证。验证状态见[观测隔离收口](client-protocol-txbot-plan.md#压测观测隔离收口2026-12-03)与[在线指标收口](client-protocol-txbot-plan.md#在线指标与验收导航收口2026-12-03)。在线指标保留 SID 邮箱及 Go/进程观测，压测分片汇总由 txbot 承接。[CLI 断言与共享工具收尾](client-protocol-txbot-plan.md#离线汇总与断言归属2026-12-03)已完成本地回归和命令包测试编译；正式打包继续复用 `build.sh`，功能验收及纯统计断言保留。已有云端报告保持原构建边界，不因本地清理补记性能结果。

## T2 常驻客户端与 KCP 交付

T2-A～E 已按[统一计划](client-protocol-txbot-plan.md#t2-常驻客户端与-kcp-接入)完成实现及分批本地验证。KCP 直连已合回主线：tx、txgen、txclient、txbot 使用 main，txgame 使用 master。txconfig 在 main 维护配置，Due fork 的运行依赖仍取 feature/tx-integration。 Pvp node 示例验证安全 KCP 直连和乐观帧同步。开放房间与房主开战用于构造测试对局，容量预估、宿主预占及建房调度优化均在示例范围之外。 当前追帧契约与正式补验见[重连专项](client-protocol-txbot-plan.md#kcp-live-recovery)。T2-A～E 原构建见[原交付核对](acceptance/t2-delivery-20261203.md)，F1～F6 六工程清单见[F 阶段原构建交付](acceptance/t2-f-delivery-20261204.md)；提交和推送由用户操作。

- txbot 的 Runtime、玩家 API、stdin/stdout 与有限场景共用核心；KCP 是普通客户端功能，压测装配独立。
- Actor 接口是唯一 Handler 声明来源；`@invokeFrom client/cluster/local` 声明允许的入口，`@resp:"说明"` 登记主动通知。客户端只生成协议，直连开放集合由同一声明生成，Gate 保留显式登记范围；可信入口建立来源，生成包装在 Handler 前核对允许集合。
- 仅 Pvp node 装配安全 KCP，复用 Due 原生 Server/Client 和握手。Role actor 校验、选择宿主并通过内部 RPC 建房；直连请求经 Room actor 投递 Fightroom 有界队列，不读写 UID→Gate 绑定。
- Fightroom 统一管理阶段、50ms 封帧、有界历史和原连接宽限回收。txbot 完成时间探测、选帧、显式读帧/确认和重连追帧；大厅 SID 邮箱、累计 Ack 和短断回放保持独立。
- E 已验证同机两 Pvp 进程、两玩家各自房间、正常宿主退出及新房承载。未验证同房间多人、弱网、跨机/云端容量、当前 KCP 合并进程装配或战斗进程状态恢复；不能由有限本地结果外推。

上述 T2-A～E 结果保持原构建边界；T2-F 的本地结果单独记录，不回填旧验收。

## T2-F 开放房间 debug 工具：F1～F6 已完成

地图配置决定房间人数、阵营与开战规则。F1 验证配置导出，F1-E 验证从同一份枚举声明生成三端协议，F2 验证房间读取配置快照和准备期开战。[生成顺序](../../txgen/docs/design.md#配置与应用协议的生成顺序) · [F1 配置](acceptance/t2-f1-config-20261204.md) · [F1-E 枚举](acceptance/t2-f1e-enums-20261204.md) · [F2 房间](acceptance/t2-f2-room-20261204.md)

F3～F5 覆盖开放房间、当前对局、整局帧历史、冷恢复及双玩家编排。F6 记录普通包正式入口的本地结果。建房预检失败后回收空 Room actor 的定向回归单列在六工程交付记录中。[开放房间契约](../../txgame/docs/pvp-kcp.md#开放房间与当前对局) · [F6 原构建](acceptance/t2-f6-formal-20261204.md) · [六工程交付](acceptance/t2-f-delivery-20261204.md)

## G1～G4 房间归属与可信分派

Fightroom/Fightrole 持有凭据、连接代次及退出状态。G1 记录迁移时的核心断言，G2 使用本机隔离依赖补验正式 KCP 接入、空 Room actor 回收与关闭排水。[房间状态归属](../../txgame/docs/pvp-kcp.md#g1房间唯一持有接入状态) · [G1 原构建](acceptance/t2-g1-ownership-20261204.md) · [G2 正式入口](acceptance/t2-g2-formal-20261204.md)

G3 将可信 client/cluster/local 来源校验接入生成分派。Gate 开放范围、房间鉴权与原路响应各自保留。G4 记录正式入口的定向普通/race 结果及其适用构建。[G3 分派断言](acceptance/t2-g3-invocation-20261205.md#有效断言与迁移) · [G4 正式入口](acceptance/t2-g4-formal-20261205.md)

## 当前主线

以 Due 为底座，tx 提供数据、会话及生命周期增强。活动应用由 txgame、txclient 和 txbot 承接；服务级 Node、进程级排水、WS Gate、SID 邮箱、原生 Actor 分派与实体归属以[主线计划](due-native-routing-plan.md)为唯一契约来源。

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

BON B0 本地回归与测量证据见 [基线记录](acceptance/bon-baseline-20261129.md)；不代表正式包或集群压测结果。

BON B1 编码优化及容量持有取舍见 [对照记录](acceptance/bon-b1-20261129.md)。

BON B2 零值强类型直接解码已保留，契约与测量见 [记录](acceptance/bon-b2-20261129.md)。

BON B3 类型约束与 TS 直接解码已完成，动态对象能力保留，见 [结果](acceptance/bon-b3-20261129.md)。

BON B4 条目级增量隔离验证完成，复用 GDView/BON，未改正式协议；见 [验收边界与结果](acceptance/bon-b4-20261129.md)。B5 结果另列如下。

BON B5 已完成：五个同包场景、32 条正常进程退出、两角色 Mongo 读回及旧 CID Ack 普通/race 专项通过；适用构建与剩余边界见 [收口记录](acceptance/bon-b5-20261129.md)。该 B5 原批次未做 txbot/KCP 或压测，不代表当前 T2 状态。

T2-A～E 的源码、生成产物与分批结果见[原构建交付核对](acceptance/t2-delivery-20261203.md)；F1～F6 及收尾定向回归见[F 阶段原构建交付](acceptance/t2-f-delivery-20261204.md)。后续验收分别见 [G4 正式入口记录](acceptance/t2-g4-formal-20261205.md)和[同局原票恢复专项](../../txgame/docs/acceptance/README.md#ticket-resume)。
