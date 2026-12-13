# 当前基线与后续验收计划

2026-12-12，[E5～E6 玩家端统一](txe2e-plan.md#e5-e6) 已完成 E5-A 分步账号、E5-B 单向上行与独立错误事件、E5-C 玩家协议观测与暂停消费、E5-D stdio 接线及离线回归。E6 四组观察器已切换到普通 txbot 与 pytest，普通、合服和发布制品离线核对完成。复用 E6 普通制品的[双 Gate 回放、单 SID 容量与实例预算](../../txe2e/evidence/e6-gate-darwin-amd64.json)、[账号创建、跨 Game 归属、跨 Gate 借号与并发选角](../../txe2e/evidence/e6-account-darwin-amd64.json)、[Game/Pvp 合进程](../../txe2e/evidence/e6-combined-darwin-amd64.json)和[Room 生命周期与双 Login/Gate 替换](../../txe2e/evidence/e6-room-darwin-amd64.json)共 10 项通过本机 Docker 定向验收，其余 15 项未用 E6 制品复验。[大厅主动离开与重进](../../txgame/docs/runtime.md#可选-pvp-示例)已通过离线普通和 race 回归，另用[新普通包定向补验](../../txe2e/README.md#大厅主动离开补验)通过同房双玩家在线 Leave、重进、短断回放和 Leave 后登出日志检查，结果独立于原 E6 构建。直接 Logout 见 [R2](#r2)。旁路压测见 [P1～P4](txe2e-plan.md#bench)。

2026-12-05，G4 已完成 KCP、Room actor 回收、Gate→Pvp、Game↔Pvp 及 SID/Ack 的本机定向补验。[G4 正式入口普通/race 记录](acceptance/t2-g4-formal-20261205.md)。

同局短断恢复复用 Fightrole 凭据，新 Peer 完成 Due 握手后直接 Resume；冷恢复仍走 Current/Access。当前验收范围与普通/race 结果见[同局原票恢复专项](../../txgame/docs/acceptance/README.md#ticket-resume)。

## R1 内部 Actor 按实体 ID 调用

当前边界见 [Actor 定位与调用时序](actor-placement.md#按实体-id-调用)。大厅低频查询由 Game node 调用 Pvp node 的 Room actor，战斗帧沿独立 KCP 连接同步。R1 处理内部调用，连接边界见 [R2](#r2)。

| 批次 | 范围与验收 | 状态 |
| --- | --- | --- |
| R1-A | tx 提供权威定位，txgame 正式 Resolve 复用。保留原子首次绑定、确认后条件解绑、定位失败与发送后结果未知的不同处理 | 本地普通和 race 定向通过 |
| R1-B | txgen 为 cluster 接口生成按 ID 引用，保留显式选址。验证逐次定位、取消、并发复用、零发送和不重投 | txgame 七类引用已生成，生成包普通和 race 定向通过，四个 Go 模块全包测试编译通过 |
| R1-C | 已有房间、账号和角色准备、可靠任务及 Sched 按实体 ID 调用。[按入口授予首次绑定权限](../../txgame/docs/runtime.md#实体归属与宿主选择)，保留建房选址和定向探针 | 本地 8 个包定向普通及 race 通过，txgame/server 全包测试编译通过。未运行集群验收 |
| R1-D | [收敛定位入口与验收夹具](../../txgame/docs/IMPLEMENTATION_PLAN.md#r1-内部-actor-调用)，保留冷激活核验、定向探针与只读观测。已有房间和已执行调度批次禁止由探针补建归属 | 本机 9 个包定向普通及 race 通过，txgame/server 全包测试编译通过。外部依赖专项未运行 |
| R1-E | 用新构建定向验证首次归属、跨服务房间调用、调度、可靠任务和正常退出恢复 | 2026-12-12 本机通过。[隔离 Go 专项](../../txgame/docs/acceptance/README.md#r1-e)普通和 race 各 19 项，[普通制品 6 项、Sched A/B 专包 1 项](../../txe2e/README.md#r1-e) |

R1 已收口。首次归属由真实 Redis 竞争专项证明，正常退出后的重新定位另由双 Gate、双候选 Game 的制品用例证明。可靠任务的 JetStream 确认与 Fusion 写回只计入 Go 专项。原 E6 各项结果仍按原制品记录。

<a id="r2"></a>
## R2 大厅按需查询与战斗同步

2026-12-12，txgame 的房间周期状态、终局和实时帧仅向已接入的 KCP 连接发送。大厅按需查房间，短断和直接 Logout 不改变战斗资格。tx 和 Due 的通用跨域投递、SID 邮箱及累计 Ack 保持独立。

```text
大厅查询  WS → Gate → Game 的 Role actor → 按房间 ID 调 Room actor.Membership → 原请求响应
战斗同步  KCP ↔ Pvp 的 Room actor ↔ Fightroom 队列 → 已绑定的战斗连接
```

[应用专项](../../txgame/docs/acceptance/README.md#r2)覆盖双 Pvp 绑定、合进程和分进程查询、业务操作权限、终局排水及独立下行回放。[普通制品](../../txe2e/README.md#r2)定向 6 项通过。原构建生命周期补验记录同一 KCP 代次的连续收帧号 5 → 20 → 40，未分别建立大厅短断和登出完成后的观测基线。保留 E6 与 R1-E 的原构建结果。

## 独立端到端验收

### 六工程交付核对（2026-12-13）

按依赖顺序核对当前工作树。先确认 tx 的实体定位与 txgen 的引用生成，再从 txgame 声明同步两端协议，最后由 txe2e 从制品入口核对。下表记录本轮离线结果，未运行系统用例或压测。

| 工程 | 本轮核对结果 |
| --- | --- |
| tx、txgen | 定位与生成引用定向测试通过。[五个输出目录](../../txgen/docs/reference.md#端到端生成流程)在临时目录连续生成两次，181 个文件含清单，路径与内容均与工作树一致 |
| txgame | 服务编译、房间与账号等定向 Go 测试及 23 项命令测试通过。[S1 与 5 秒占位](../../txgame/docs/acceptance/README.md#s1-room)沿用原隔离专项。房间目录需要 Redis 8.0 及以上。主动退房只清理原成员绑定，换代保护由 Go 专项验证 |
| txbot、txclient | 玩家、会话、场景及 txbench 定向测试、Go/TS 互通和 TS 类型检查通过。TS 测试 104 项通过，跳过 1 项测量。系统验收只使用普通 txbot 驱动玩家 |
| txe2e | 127 项离线测试及 19 个子测试通过，含 S2 [多批追帧](../../txe2e/tests/test_player_checks.py)、[分页观测](../../txe2e/tests/test_player_driver.py)和[跨机故障](../../txe2e/tests/test_bench_remote.py)。26 个系统用例仅收集 |

临时交付核对覆盖 darwin/amd64 普通制品、独立外部发生器与 linux/amd64 托管制品。Linux 单、双 Gate 仅执行 `--prepare-only`，核对文件摘要、各 Gate 的内网地址与分片取证参数。原构建另行核对，12 份结果中的 13 处清单引用和 11 份清单中的 58 个制品条目均匹配 SHA-256。E6 配置与合服两份清单仅证明制备，四阶段结果见 R2。

### 定向补验与原构建记录

2026-12-13，[S3-C 压测编排与取证](../../txe2e/bench/README.md#s3-c)完成离线回归。完整计划、实际供给与已发完成分列。托管轮逐 Gate 对账、逐片核对关闭许可时的角色接入并检查逐进程退出证据。P4 四轮的客户端汇总离线重算一致，新增托管断言待新制品验证。生产可观测性已[单独排期](#observability)。

2026-12-13，[S3-B 离线回归](../../txe2e/README.md#s3-b)通过。大厅短断和登出后分别探测 KCP 水位，合服选角区分公开账号错误与 [Go 跨组规则](../../txgame/docs/acceptance/README.md#s3-b)，通用轮询共用整轮截止点。Room 生命周期和合服四阶段的新断言待普通制品补验。

2026-12-12，复用 R2 普通 test 归档与 txbot。[配置 A/B 逐台发布、回滚与候选拒启](../../txe2e/README.md#r2-config)、[合服接线与四阶段连续性](../../txe2e/README.md#r2-merge)均已定向通过。合服接线保留首轮排序断言失败。[五进程装配、单 Gate 在线断链、大厅控制、双 Pvp 宿主和五个玩家场景](../../txe2e/README.md#r2-system)共 9 项通过。

**旁路压测 P1～P3 已交付，P4 本机四轮通过。** [实施分工](txe2e-plan.md#bench)与[本机结果](../../txe2e/bench/README.md#p4-local)。外部单进程只指定一个 Login，按票据接入 Gate，CPU 和堆快照已导入 GoLand。托管单 Gate 和双 Gate 通过最终 Ack 与邮箱裁剪检查。两种模式共用 txbench 发流和汇总。跨机实测待安排，原云端报告只对应原构建。

**系统编排迁移收口。** [跨构建验收表](../../txe2e/README.md#system-coverage)逐项覆盖当前 26 个系统用例。R2 同一普通服务归档与 txbot 有 18 项记录，另 5 项沿用 R1-E、3 项沿用 E6。各项只证明对应构建，保留 E6 原构建 10/25。压测独立于系统用例。

2026-12-06，E0 已整理[制品交付、公开调用与首批验收计划](txe2e-plan.md)。txgame 管集群环境，txbot 管玩家连接，由独立 txe2e 使用 pytest 安排步骤并判定结果。E1 已完成 darwin/amd64 普通服务包和玩家程序的[独立目录核对](txe2e-plan.md#e1-本机制品核对2026-12-06)，E2 已完成 [txgame 环境工具启停、登录与回收验收](txe2e-plan.md#e2-独立环境验收2026-12-06)，[E3 两项普通制品端到端验收](../../txe2e/evidence/e3-darwin-amd64.json)已通过，E4 已收口。[Gate 重启入口](../../txe2e/README.md#单独验收-gate-重启)和[战斗重连定向入口](../../txe2e/README.md#单独验收战斗重连)已切换，txbot 已删除重复的 Python 单人重连段并通过[完整 battle 回归](txe2e-plan.md#e4-完整-battle-本地回归)。原构建报告继续按原范围使用。双 Gate 会话、双 Login 替换、双 Gate 重启、跨 Game 投影与借号顶回已纳入普通制品验收。见[迁移表](txe2e-plan.md#系统编排迁移验收表)。

<a id="observability"></a>
## 生产可观测性 M0～M6

2026-12-13 仅排期，M0 尚未启动。生产监控优先复用标准组件。常驻指标只用低基数维度，详细链路在入口抽样，性能画像按需开启。业务热路径不得为观测新增全局串行点、争用锁、逐消息编码或同步日志与网络 I/O。采集异常不能阻塞业务，观测缺失必须可辨认。

| 批次 | 工作与验收边界 |
| --- | --- |
| M0 | 盘点生产指标、诊断构建、采集脚本和实际调用方。逐项明确观测位置、开关、成本、消费方及缺失值处理，区分生产监控和验收取证 |
| M1 | 评审并收敛 [Prometheus 接线](../metrics/metrics.go)。核对同次抓取重复扫描、关闭后仍计时的问题，验证快照一致性和关闭成本，保留现有指标契约 |
| M2 | 接入 Prometheus 与 Grafana，复用 Go 运行时、进程和框架指标。验证按实例查询、采集失败与真实零值可区分 |
| M3 | 隔离对比 Linux 上 OpenTelemetry eBPF Instrumentation（OBI）与 OpenTelemetry 官方 HTTP、gRPC 中间件。记录平台、权限、协议覆盖和开销，单列 Due 自有传输与 Actor 边界 |
| M4 | 仅补标准组件无法取得且有使用方的 Actor、SID 和业务语义指标。验证入队、处理、投递与确认可区分，禁止按 UID、SID 或房间号建指标序列 |
| M5 | 评估由 Grafana Alloy 接替通用采集脚本，按需接入日志、追踪和性能画像。核对故障隔离与采集上限，保留逐轮验收所需的直接取证 |
| M6 | 同构建、同负载进行观测开关对照，比较 CPU、内存分配、锁竞争、吞吐和 P99，凭实测决定保留范围。实施前另行确认运行环境与负载 |

[旁路压测](txe2e-plan.md#bench)仍由 txe2e 编排，txbench 发流和汇总。仪表盘周期采样不能替代本轮窗口、最终 Ack 与 Gate 实际裁剪的证据。压测专属逻辑不进入 tx 或 Due fork。

## BON 优化与后续主线

当前按[统一实施计划](client-protocol-txbot-plan.md)记录BON、txbot与Due基座验收。BON与有限链路已收口，发生器及跨机阶段容量已有实测证据。2026-12-03用户确认实例欠费待回收，云端测试已结束；保留[压测报告](../../txbot/docs/acceptance/cloud-final-report-20261202.md)的原始通过/失败边界。前30秒细分复验仅完成本地准备、未云端发流，不计作实测。本地观测隔离、工具退役与文档收口已完成，不自动恢复压测或租机；Protobuf feature仍仅保存进度。

本地观测隔离范围：tx 不承载压测存储 I/O 计时或专属查询；txgame 保留离线快照差分与有效断言，txbot 负责旁路发生器和客户端汇总，txe2e 负责外层编排和取证。验证状态见[观测隔离收口](client-protocol-txbot-plan.md#压测观测隔离收口2026-12-03)与[在线指标收口](client-protocol-txbot-plan.md#在线指标与验收导航收口2026-12-03)。在线指标保留 SID 邮箱及 Go/进程观测，压测分片汇总由 txbot 承接。[CLI 断言与共享工具收尾](client-protocol-txbot-plan.md#离线汇总与断言归属2026-12-03)已完成本地回归和命令包测试编译；正式打包继续复用 `build.sh`，功能验收及纯统计断言保留。已有云端报告保持原构建边界，不因本地清理补记性能结果。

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
