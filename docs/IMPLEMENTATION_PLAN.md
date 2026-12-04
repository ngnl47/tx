# 当前基线与后续验收计划

2026-12-05，G4 已完成 KCP、Room actor 回收、Gate→Pvp、Game↔Pvp 及 SID/Ack 的本机定向补验。[G4 正式入口普通/race 记录](acceptance/t2-g4-formal-20261205.md)。

同局短断恢复复用 Fightrole 凭据，新 Peer 完成 Due 握手后直接 Resume；冷恢复仍走 Current/Access。当前验收范围与普通/race 结果见[房间归属计划](t2-room-ownership-plan.md#ticket-resume)。

## BON 优化与后续主线

当前按[统一实施计划](client-protocol-txbot-plan.md)记录BON、txbot与Due基座验收。BON与有限链路已收口，发生器及跨机阶段容量已有实测证据。2026-12-03用户确认实例欠费待回收，云端测试已结束；保留[压测报告](../../txbot/docs/acceptance/cloud-final-report-20261202.md)的原始通过/失败边界。前30秒细分复验仅完成本地准备、未云端发流，不计作实测。本地观测隔离、工具退役与文档收口已完成，不自动恢复压测或租机；Protobuf feature仍仅保存进度。

本地观测隔离范围：tx 不承载压测存储 I/O 计时或专属查询；txgame 保留离线快照差分与有效断言，txbot 负责发生器和外部取证。验证状态见[观测隔离收口](client-protocol-txbot-plan.md#压测观测隔离收口2026-12-03)与[在线指标收口](client-protocol-txbot-plan.md#在线指标与验收导航收口2026-12-03)。在线指标保留 SID 邮箱及 Go/进程观测，压测分片汇总由 txbot 承接。[CLI 断言与共享工具收尾](client-protocol-txbot-plan.md#离线汇总与断言归属2026-12-03)已完成本地回归和命令包测试编译；正式打包继续复用 `build.sh`，功能验收及纯统计断言保留。已有云端报告保持原构建边界，不因本地清理补记性能结果。

## T2 常驻客户端与 KCP 交付

T2-A～E 已按[统一计划](client-protocol-txbot-plan.md#t2-常驻客户端与-kcp-接入)完成实现及分批本地验证。五个工程保持 `feature/pvp-kcp`，Due fork 保持现有分支策略。T2-A～E 原构建见[原交付核对](acceptance/t2-delivery-20261203.md)，F1～F6 六工程清单见[F 阶段原构建交付](acceptance/t2-f-delivery-20261204.md)；提交和推送由用户操作。

- txbot 的 Runtime、玩家 API、stdin/stdout 与有限场景共用核心；KCP 是普通客户端功能，压测装配独立。
- Actor 接口是唯一 Handler 声明来源；`@invokeFrom client/cluster/local` 声明允许的入口，`@resp:"说明"` 登记主动通知。客户端只生成协议，直连开放集合由同一声明生成，Gate 保留显式登记范围；可信入口建立来源，生成包装在 Handler 前核对允许集合。
- 仅 Pvp node 装配安全 KCP，复用 Due 原生 Server/Client 和握手。Role actor 校验、选择宿主并通过内部 RPC 建房；直连请求经 Room actor 投递 Fightroom 有界队列，不读写 UID→Gate 绑定。
- Fightroom 统一管理阶段、50ms 封帧、有界历史和原连接宽限回收。txbot 完成时间探测、选帧、显式读帧/确认和重连追帧；大厅 SID 邮箱、累计 Ack 和短断回放保持独立。
- E 已验证同机两 Pvp 进程、两玩家各自房间、正常宿主退出及新房承载。未验证同房间多人、弱网、跨机/云端容量、当前 KCP 合并进程装配或战斗进程状态恢复；不能由有限本地结果外推。

上述 T2-A～E 结果保持原构建边界；T2-F 的本地结果单独记录，不回填旧验收。

## T2-F 开放房间 debug 工具：F1～F6 已完成

已修订[开放房间与整局恢复计划](t2-open-room-plan.md)，覆盖地图Excel、列表/当前对局、红蓝阵营、准备与房主开战、整局历史和协议改名。F1 配置源、Go/TS 生成与本地回归已完成，见[F1 证据](acceptance/t2-f1-config-20261204.md)。[F1-E 步骤](t2-open-room-plan.md#f1e)已完成：config 全量输出单个枚举声明，再独立执行 GD/协议生成；三端隔离编译、Go↔TS BON 和应用再生成通过，见 [F1-E 证据](acceptance/t2-f1e-enums-20261204.md)。F2 房间配置快照、准备/实际开战、阵营及 Create/Connect/StartFight 已实施，见 [F2 本地证据](acceptance/t2-f2-room-20261204.md)。F3 开放列表、加入与当前对局，F4 整局历史，F5 冷恢复与双玩家编排，F6 正式有限入口均已完成，见[F6 原构建结果](acceptance/t2-f6-formal-20261204.md)。建房预检失败的空 Actor 回收与定向回归另见[交付收口](acceptance/t2-f-delivery-20261204.md)，不回填 F6 二进制结果。tx、txgen、txgame、txbot、txclient 使用 feature/pvp-kcp；txconfig 当前在 main 上有配置变更，也纳入交付。Due fork 无变更。KCP 白名单收敛已完成 G3，正式补验见 [G4](t2-room-ownership-plan.md#g3)。已确认新增 [T2-G 状态归属收敛计划](t2-room-ownership-plan.md)：保留 Due 薄接入与生成分派，将凭据、连接代次及退出状态收回 Fightroom/Fightrole；G1 已迁移并删除重复 Battle 成员状态，普通/race及跳过边界见 [G1 记录](acceptance/t2-g1-ownership-20261204.md)；G2 已完成本地正式 KCP/空 Actor 回收普通与 race 定向补验，以及 txbot 玩家核心回归，见 [G2 记录](acceptance/t2-g2-formal-20261204.md)；未重复 F6，提交由用户操作。

2026-12-05 已确认下一步 [G3/G4 可信调用入口收敛](t2-room-ownership-plan.md#g3)：统一可信 client/cluster/local 来源与生成分派，同批删除 KCP 重复名单；保留 Gate 开放范围、房间鉴权、原路响应及取消排水。G3 为来源能力、生成器与正式调用方迁移，G4 为定向正式回归；G3 已完成来源能力、模板、正式调用及产物迁移，普通/race 和跳过边界见 [G3 本地记录](acceptance/t2-g3-invocation-20261205.md)；G4 已完成，不扩大 Due fork、不压测、不提交。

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

T2-A～E 的源码、生成产物与分批结果见[原构建交付核对](acceptance/t2-delivery-20261203.md)；F1～F6 及收尾定向回归见[F 阶段原构建交付](acceptance/t2-f-delivery-20261204.md)。后续验收分别见 [G4 正式入口记录](acceptance/t2-g4-formal-20261205.md)和[同局原票恢复专项](t2-room-ownership-plan.md#ticket-resume)。
