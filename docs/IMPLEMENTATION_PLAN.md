# 当前基线与后续验收计划

**主线顺序**　[DA6 独立验收通过](#da6) → [U1～U5 目标模型与分批计划完成](#ubiquitous-language) → [SA 服务装配完成](#service-assembly) → [GD1 契约收口](#gd1) → [GD2～GD5 通信实施与验收完成](#communication-cutover) → [GW 标准玩家接入](#gateway-cutover)。

`feature/service-assembly` 已按 [ADR 0006](adr/0006-service-assembly.md) 完成[声明式装配](#service-assembly)。[装配内核](#sa1-g)及 [SA2-A 服务声明](#sa-cutover)已接入[五服务和宿主夹具](design.md#cmod-lifecycle)。[SA2-B 实例资源与 SA2-C 入口绑定](#sa-cutover)已联合验收。[SA3-A 公开契约](#sa3-a)和 [SA3-B 任务模组迁移](#sa3-b)已完成。[SA4-A 启动准入](#sa4-a)、[SA4-B 统一关闭进度](#sa4-b)、[SA4-C 数据与交接](#sa4-c)与 [SA4-D 物理释放与直接终止](#sa4-d)已完成。[SA5 五服务正式制品联合验收](#sa5)已通过，分支交付复核完成。

GD 指 Go net 单向投递、符合条件的静态直接准入与 gRPC Unary 组合，GW 指可复用的 Gateway 能力。`feature/cluster-communication` 已完成 [GD1-A～D 研判](#gd1)，[GD2 第 1 项](#gd2-outbound)已解除 Sched 出站与绑定等待的耦合。[第 2 项](#gd2-identity)已统一服务实例身份与登记，Sched 在整批公布后才触发恢复任务。[第 3 项](#gd2-locator)已迁移 Locator 按需缓存和稳定归属 Actor 的本地准入。[第 4 项](#gd2-binding)已完成条件绑定与可变关联准入。[GD3](#shared-rpc-acceptance) 按 C1～C5 分批迁移。[C1](#gd3-c1) 已接入实例独占 Unary 宿主和客户端，[C2](#gd3-c2) 已迁移 Actor Call 与生成接线。[C3](#gd3-c3) 已迁移跨 Gate 会话控制，[C4](#gd3-c4) 已迁移 Gate 确认命令。[C5](#gd3-c5) 已完成联合验收与旧路径退役。[GD4-C](#gd4) 已收口单向内核选型。[D1](#gd4-d1) 已完成参数装配和协议验证，[D2](#gd4-d2) 已完成独立发送内核。[D3](#gd4-d3) 已成套切换单向收发，[D4](#gd4-d4) 已完成静态 Actor 直接准入。[D5](#gd4-d5) 已完成联合回归并删除旧 DRPC。[GD5-A](#gd5-a) 已迁移工具并冻结两版制品。[GD5-B](#gd5-b) 已完成同版正式制品联合验收。[GD5-C](#gd5-c) 已完成原数据往返切换。[GD5-D1](#gd5-d1) 已完成职责复核，[D2a～c](#gd5-d2) 已完成独立装配隔离验证，[D3a](#gd5-d3a) 已迁移发现、定位与退出交接。[D3b](#gd5-d3b) 已独立装配 ActorRuntime。[D3c](#gd5-d3c) 已独立装配 OneWay 与实体承载能力。[D3d](#gd5-d3d-discovery) 已收归发现登记，并[切换公开接线、生成代码与就绪工具](#gd5-d3d-wiring)。[Locator 前缀已统一](#gd5-d3d-locator)。[GD5-D4](#gd5-d4) 已通过新版成套交付与同版换代复验。[GD5-E](#gd5-e) 已完成退役清理、OneWay 与 Unary 命名统一及正式制品复验。后续 [GW](#gateway-cutover) 尚未启动。[SCH 调度与执行分离](#sched-execution)与 [Service 和 CMod 生命周期协调](#service-lifecycle)分别作为独立专项，待排期。

2026-12-20 · **[DA6 无旧仓独立验收通过](acceptance/due-absorption-da6-20261220.md)**。五模块无旧依赖，271 项空目录生成及二次生成一致。普通 test 制品完成跨进程接入、退出与 600 秒跨 Game 自然回写。同步修正 txe2e 取证，普通和 race 各 1,214 项逐项相同。

2026-12-20 · **[DA5-C 全局状态与关闭完成](acceptance/due-absorption-da5-c-20261220.md)**。核对不同配置下的包长、运行模式、公布地址、日志与观测身份。修复关闭期限读取竞争和启动期间误报排水完成，普通与 race 各 383 项通过。

2026-12-20 · **[DA5-B 服务声明收敛完成](acceptance/due-absorption-da5-b-20261220.md)**。服务只声明一次 Node，直接依赖决定借用权限。五种服务共用一份清单，普通与 race 各 410 项通过。

2026-12-20 · **[DA5-A 资源接管完成](acceptance/due-absorption-da5-a-20261220.md)**。tx 管理进程级 Cluster 与服务级 Node。三种部署及独立探针通过，普通与 race 各 478 项通过。

2026-12-20 · **[DA4-D 生成与依赖收尾完成](acceptance/due-absorption-da4-d-20261220.md)**。无旧仓副本从空目录导出 271 项，编译和二次导出无漂移。五模块及 15 份制品无 Due 依赖。

2026-12-20 · **[DA4-C 正式接线及三端导出已切换](acceptance/due-absorption-da4-c-20261220.md)**。五个正式入口只装入迁入后的通信内核。

2026-12-20 · **[DA4-B4d 内核联合验证通过](acceptance/due-absorption-da4-b4d-20261220.md)。** 真实 WS 往返、满载拒绝、排水和持久化收尾通过定向普通与 race 回归。登记失败交接项在 DA4-C 用正式宿主复验。

2026-12-20 · **[DA4-B4c Node、Actor 与静态分派已迁入](acceptance/due-absorption-da4-b4c-20261220.md)。** 单邮箱、调用完成、实例隔离、绑定等待、Procedure 排水与 Mesh 观测通过定向普通及 race 回归。

2026-12-20 · **[DA4-B4b Gate、Client 与会话委托已迁入](acceptance/due-absorption-da4-b4b-20261220.md)。** 真实 WS、KCP 握手、拒绝接入、连接事件、短断回放和关闭通过普通与 race 回归。临时副本验证与现有应用互通。

2026-12-20 · **[DA4-B4a Link、成员分派和位置视图已迁入](acceptance/due-absorption-da4-b4a-20261220.md)。** 首次绑定、退出确认与条件清理、UID 确认推送、建连和关闭的普通及 race 回归通过。

2026-12-20 · **[DA4-B3 DRPC 与 Mesh 传输已迁入](acceptance/due-absorption-da4-b3-20261220.md)。** 已在当前 Due 工作副本复现并修复满载关闭和确认推送提前释放。新旧传输双向互通，B3 验证期间五个正式入口沿用原内核。

2026-12-20 · **[DA4-B2 网络与登记定位已迁入](acceptance/due-absorption-da4-b2-20261220.md)。** 新旧接入端双向互通、真实 etcd 和 Redis 定向回归通过。

2026-12-20 · **[DA4-B1 基础类型、缓冲与协议已迁入](acceptance/due-absorption-da4-b1-20261220.md)。** tx 内部新包独立通过普通和 race 回归。

2026-12-20 · **[Due 吸收 DA4-A 迁移基线已冻结](acceptance/due-absorption-da4-a-20261220.md)。** 已核对跨仓输入、实际链接版本、生成差异、普通与 race 回归及持久化边界。当时构建仍需同级 due-for-tx。独立交付已由 [DA6](#da6) 验收。

2026-12-20 · **[通信选型 feature 已完成收口审查](#communication-review)。** [ADR 0004](adr/0004-cluster-communication.md) 选定 GD 与 N1，[ADR 0005](adr/0005-due-absorption.md) 记录 Due 吸收与装配决策。现行通信未切换。

2026-12-18 · **[Actor 运行时 A4-F](#actor-a4-f) 四仓联合验收通过，A4 按当前研发基线收口。** [ADR 0003](adr/0003-actor-runtime.md) 记录职责与删除条件。[验收报告](acceptance/actor-runtime-a4-f-20261218.md)列出同版制品、实际排水、自然回写及资源对照。四仓已配套合入主线。Due 的 `feature/tx-integration` 已快进合入 `main`（`99734ecf`），后续以 `main` 为[自主维护主线](due-fork-retention.md)。

2026-12-17 · **[feature/observability 按研发基线收口](#delivery)。** [R1](#delivery-r1)、[R2](#delivery-r2) 已完成。R3～R5 转为待检查项，该分支停止迭代。[生命周期专项](#node-lifecycle)保持暂停。

2026-12-16 · **[M7-E](#m7-e) 以评估结论收口，不新增存储准入拒绝计数。** M7-F 已完成一期观测只读审查。现有数据可支持初判。

2026-12-16 · **[M7-D](#m7-d) 已完成。** [Handler 内续接 Trace](api-reference.md#handler-trace)复用现有上下文和 SDK。默认链路不变，业务自行选择同步子段。

2026-12-16 · **[M7-C6](#m7-c6) 已完成，M7-C 收口。** [三类观测数据](../../txgame/docs/design.md#process-identity)沿用同一份进程登记身份。日志只读取已有链路上下文。

2026-12-16 · **[M7-C5](#m7-c5) 已完成。** [框架后台操作](api-reference.md#background-metrics)只统计通用能力的本地结果，保留单根异常、异步最终失败、排水失败和 panic 的诊断。业务监控由应用决定。

2026-12-16 · **[M7-C4 方案 D](#m7-c4)已完成。** 按 [EC-11](engineering-conventions.md#ec-11) 复用本地计数，常规抓取不再遍历邮箱。按 Gate 对照物理连接、逻辑 SID 估算和回放计费。[派生指标复核](#m7-derived)将存活 Actor 数移到查询侧。

2026-12-15 · **[M6 本机阶段已收口](#m6)。** 大厅 Ping 的指标组和 1% Trace 组分配均在预算内。取消 M6-H 本机复验，单位 CPU 与响应 P99 的开销预算留到[后续云端容量测试](observability-overhead-plan.md#m6-close)验证。[可观测性整体架构及交付审查](#observability-review)的两项 P1 均已完成本机回归。M5-C 继续暂缓，[M5-D 腾讯云接入](#m5-d)独立待验。

2026-12-15 · **存储重构 ST0～ST11-E 已按计划收口，已完成[可观测性 M1～M5-B 复核](#m5-b-fusion)。** [ST11-E](#st11-e) 第 1、2、4 项通过框架定向回归，[第 5 项](#st11-e-offline)通过 txe2e 离线验证。第 3 项已在[应用观测](#fusion-publish-alert)中明确告警边界并补齐发布超窗曲线。M5-C 继续暂缓。当前分支为 `feature/observability`，保留已有未提交变更及原构建证据。

[存储重构](#storage-refactor) 已完成 ST1、[ST2 同槽提交](#st2-local)、[ST3 存储运行时回归](#st3-local)、[ST4 同步 Procedure](#st4-local)、[ST5 受控物理删除](#st5-local)，[ST6](#st6-local) 已切换 txgame 默认装配，[ST7-A 固定子键](#st7-a)、[ST7-B Save 载荷补漏](#st7-b)、[ST7-C 同页部分领取](#st7-c)、[ST8-A 空 map 首次写入](#st8-a)、[ST8-B 进程 Redis 依赖](#st8-b)、[ST8-C1 撤回 ACL 预检与重复校验](#st8-c1)、[ST8-C2 冷加载与失租处理](#st8-c2)、[ST8-C3 Redis 装配与调用期限](#st8-c3)、[ST9 过期脏记录回收](#st9)、[ST10-A Save 调度](#st10-a)、[ST10-B Save 载荷](#st10-b)、[ST10-C Save 均匀分槽](#st10-c)、[ST10-D 低频观测](#st10-d)、[ST10-E 队列排查](#st10-e)、[ST10-F 回写仪表盘](#st10-f)、[ST11-A1 字符串 map](#st11-a1)、[ST11-A2 校验与验收边界](#st11-a2)、[ST11-B 跨 Game 自然回写](#st11-b) 和 [ST11-C 真实监控](#st11-c) 定向通过。腾讯云目标代理和存量数据对账单列待验。取舍见 [ADR 0001](adr/0001-fusion-storage.md)。[可观测性](#observability) 保留至 M5-B 的结果，M5-C 暂缓。

2026-12-12，[E5～E6 玩家端统一](txe2e-plan.md#e5-e6) 已完成 E5-A 分步账号、E5-B 单向上行与独立错误事件、E5-C 玩家协议观测与暂停消费、E5-D stdio 接线及离线回归。E6 四组观察器已切换到普通 txbot 与 pytest，普通、合服和发布制品离线核对完成。复用 E6 普通制品的[双 Gate 回放、单 SID 容量与实例预算](../../txe2e/evidence/e6-gate-darwin-amd64.json)、[账号创建、跨 Game 归属、跨 Gate 借号与并发选角](../../txe2e/evidence/e6-account-darwin-amd64.json)、[Game/Pvp 合进程](../../txe2e/evidence/e6-combined-darwin-amd64.json)和[Room 生命周期与双 Login/Gate 替换](../../txe2e/evidence/e6-room-darwin-amd64.json)共 10 项通过本机 Docker 定向验收，其余 15 项未用 E6 制品复验。[大厅主动离开与重进](../../txgame/docs/runtime.md#可选-pvp-示例)已通过离线普通和 race 回归，另用[新普通包定向补验](../../txe2e/README.md#大厅主动离开补验)通过同房双玩家在线 Leave、重进、短断回放和 Leave 后登出日志检查，结果独立于原 E6 构建。直接 Logout 见 [R2](#r2)。旁路压测见 [P1～P4](txe2e-plan.md#bench)。

2026-12-05，G4 已完成 KCP、Room actor 回收、Gate→Pvp、Game↔Pvp 及 SID/Ack 的本机定向补验。[G4 正式入口普通/race 记录](acceptance/t2-g4-formal-20261205.md)。

同局短断恢复复用 Fightrole 凭据，新 Peer 完成 Due 握手后直接 Resume；冷恢复仍走 Current/Access。当前验收范围与普通/race 结果见[同局原票恢复专项](../../txgame/docs/acceptance/README.md#ticket-resume)。

<a id="delivery"></a>
## feature/observability 研发基线与待检查项

**阶段结论。** 当前主分支尚无实际项目接入。保留 M1～M6、M7-A～E、M7-F 的只读审查、ST0～ST11-E 及已有优化证据。Actor、摘流和灰度可能改变执行与观测路径，联合验收留给届时的实现。此处仅结束本轮研发，未完成统一制品验收或生产验证。以下编号与早期 Actor R1、大厅 R2 独立。

| 原收口项 | 已完成的工作或后续检查时机 |
| --- | --- |
| [R1 范围冻结](#delivery-r1) · 完成 | 六仓工作区可还原，L2 成果可独立复验。移出分组、Busy 策略和专用夹具，保留观测接线及现有契约回归 |
| [R2 日志器竞争](#delivery-r2) · 完成 | 消除本轮新增的重复启动竞争。单独及组合启停 race 通过，日志输出、级别、实例身份、panic 堆栈和关闭契约不退化 |
| R3 跨仓一致性 · 待检查 | 下次从独立环境构建或变更生成契约时，核对 due-for-tx、tx、txgen、txgame、txclient、txe2e 的版本和本地替换。按输入重新生成，核对产物、配置和监控查询，验证受影响的构建与测试 |
| R4 持久化回归 · 待检查 | 下次改动提交、排水或退出路径时复核，最迟在接入真实业务数据前完成。用真实 Redis、MongoDB 验证提交后退出补漏和实际读回、修订变化与失租结算、pending、失败退避、删除和异常回收 |
| [R5 / M7-F 联合验收](#m7-f) · 待检查 | 主框架执行路径稳定后，使用同组普通制品验证登录、入房、回写三类故障初判，核对指标、日志与 Trace 的身份、关联及高频开销。路径变化时按新的业务入口取证 |

**源码留存。** 本次收口时六仓仍有 136 个未跟踪文件，包含 Lua、日志接线和 Due 失败观测接口。提交时核对必要文件及配套版本。R1 归档对应拆分前状态，未包含 R2 修复。

**风险留存。** [L1](#l1-review) 的 `reportFatal`、身份丢失时同步日志和旧重拨任务退出留给生命周期专项。[配置器关闭后的测试顺序依赖](#delivery-r2)留给测试隔离。Due `Fatalf` 可跳过收尾，保留 P0 定级。R4 重点核对已向业务确认成功的关键写入。若仅驻内存且无法恢复，阻塞对应部署。存量数据切换沿用 [ADR 0001](adr/0001-fusion-storage.md#save-cutover)，停写、备份、排空并核对 Mongo，禁止混跑。

[ST11-B/C](#st11-c) 的 600 秒自然回写与 [M6](#m6) 本机对照仅覆盖原构建。CPU、P99 和容量留给云端。发现实际数据安全问题或功能回归时按 [EC-10](engineering-conventions.md#ec-10) 独立处理，无须等待主框架定型。

<a id="delivery-r1"></a>
### 交付 R1 · 范围冻结与拆分（2026-12-17）

**先保留再拆分。** 本机独立归档 `tx-artifacts/r1-l2-20261217/` 位于六仓之外。拆分前 304 个已跟踪文件变更、140 个未跟踪文件。归档覆盖六仓已跟踪及未忽略的未跟踪文件，清单记录 HEAD、工作区状态和原有删除。解压后核对 2,646 个文件的 SHA-256 与权限。副本的 tx 定位包与 txgame 的 14 个定向普通用例通过，包含分组、Busy、建房、Gate 滚动发布及 L2-C 对照。`L2.patch` 可在本次候选的独立副本中恢复 18 个路径，正反向核对一致。归档不随交付分发。

**候选边界。** [权威定位](../modules/actor/location/location.go)和[建房](../../txgame/server/services/game/modules/fightroom.go)沿用同服务 Work 候选。保留 [Node 就绪测试](../server/node_test.go)、[Actor 计数](../modules/actor/lifecycle/entities.go)、M7-C6 身份和 Due 消息失败与连接计数接线。按类型准备、Fleet、Busy 存量定位及配套用例仅在归档中复验。原候选绑定竞争窗口仍在，不承诺透明切换。

**验证。** 先用 [Busy 归属断言](../modules/actor/location/authority_test.go)确认专项版本仍接受 Busy。拆分后 Busy 与 Shut 均拒绝并保留归属。tx 的 location 包、服务就绪与 Actor 指标定向普通及 race 通过。txgame 的 routing、Game 建房、Gate 和 duegame 共 20 个顶层用例，普通及 race 各通过一轮，包含真实 Redis、etcd 和 Mesh 调用。未覆盖 R2 的同进程重复启动。

<a id="delivery-r2"></a>
### 交付 R2 · Due 全局日志器竞争（2026-12-17，完成）

**复现与修复。** 在 R1 上复现[原启停用例](#l4-logger)的 race，旧 DRPC 重拨调用 `Warnf` 读取全局记录器，下一轮 Start 调用 `SetLogger` 替换它。[新增回归](https://github.com/ngnl47/tx/blob/9cdae07910e4c3138182b7977cfd0ed917bb2b2f/internal/framework/logging_due_test.go)在普通模式也先观察到记录器被换掉。[日志接线](https://github.com/ngnl47/tx/blob/9cdae07910e4c3138182b7977cfd0ed917bb2b2f/internal/framework/logging_due.go)改为进程内只安装一次，后续启动原子切换本轮 Shared。实际级别、实例绑定、写入和成本边界见[日志契约](api-reference.md#log-fields)。未改 Due、退出条件或重拨生命周期。

**本机验证。** 原失败用例单独 race 连续 10 轮通过。tx 的 server、internal/framework 包按默认顺序普通和 race 通过。注册、准入、启动回滚与关闭等 6 个用例乱序组合 race 通过 5 轮。日志切换、级别及并发写入 3 个用例 race 通过 20 轮。tx 日志门面、txgame 启动失败清理和 OTLP 身份定向普通与 race 通过，包含本机 etcd。tx 两包 vet 通过。未验证 JetStream 专项或旧重拨任务实际退出。

**存量待办 · 测试顺序。** 额外执行 `go test -race -shuffle=1797474744568935000 -count=3 ./server` 时，3 轮均在[配置超时](../server/service_node_shutdown_test.go)处返回 `configurator is closed`。[前一个 Run 用例](../server/shutdown_result_test.go)经 [Container](../../due-for-tx/container.go) 关闭了进程级配置器。固定种子缩小组合，用 R1 的两个日志源文件做 Go overlay 对照，修复前后均复现，单跑通过。此项另作测试隔离处理，不改变正式生命周期。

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

2026-12-13，[S3-C 压测编排与取证](../../txe2e/bench/README.md#s3-c)完成离线回归。完整计划、实际供给与已发完成分列。托管轮逐 Gate 对账、逐片核对关闭许可时的角色接入并检查逐进程退出证据。P4 四轮的客户端汇总离线重算一致，新增托管断言待新制品验证。[生产可观测性](#observability)独立推进。

2026-12-13，[S3-B 离线回归](../../txe2e/README.md#s3-b)通过。大厅短断和登出后分别探测 KCP 水位，合服选角区分公开账号错误与 [Go 跨组规则](../../txgame/docs/acceptance/README.md#s3-b)，通用轮询共用整轮截止点。Room 生命周期和合服四阶段的新断言待普通制品补验。

2026-12-12，复用 R2 普通 test 归档与 txbot。[配置 A/B 逐台发布、回滚与候选拒启](../../txe2e/README.md#r2-config)、[合服接线与四阶段连续性](../../txe2e/README.md#r2-merge)均已定向通过。合服接线保留首轮排序断言失败。[五进程装配、单 Gate 在线断链、大厅控制、双 Pvp 宿主和五个玩家场景](../../txe2e/README.md#r2-system)共 9 项通过。

**旁路压测 P1～P3 已交付，P4 本机四轮通过。** [实施分工](txe2e-plan.md#bench)与[本机结果](../../txe2e/bench/README.md#p4-local)。外部单进程只指定一个 Login，按票据接入 Gate，CPU 和堆快照已导入 GoLand。托管单 Gate 和双 Gate 通过最终 Ack 与邮箱裁剪检查。两种模式共用 txbench 发流和汇总。跨机实测待安排，原云端报告只对应原构建。

**系统编排迁移收口。** [跨构建验收表](../../txe2e/README.md#system-coverage)逐项覆盖当前 26 个系统用例。R2 同一普通服务归档与 txbot 有 18 项记录，另 5 项沿用 R1-E、3 项沿用 E6。各项只证明对应构建，保留 E6 原构建 10/25。压测独立于系统用例。

2026-12-06，E0 已整理[制品交付、公开调用与首批验收计划](txe2e-plan.md)。txgame 管集群环境，txbot 管玩家连接，由独立 txe2e 使用 pytest 安排步骤并判定结果。E1 已完成 darwin/amd64 普通服务包和玩家程序的[独立目录核对](txe2e-plan.md#e1-本机制品核对2026-12-06)，E2 已完成 [txgame 环境工具启停、登录与回收验收](txe2e-plan.md#e2-独立环境验收2026-12-06)，[E3 两项普通制品端到端验收](../../txe2e/evidence/e3-darwin-amd64.json)已通过，E4 已收口。[Gate 重启入口](../../txe2e/README.md#单独验收-gate-重启)和[战斗重连定向入口](../../txe2e/README.md#单独验收战斗重连)已切换，txbot 已删除重复的 Python 单人重连段并通过[完整 battle 回归](txe2e-plan.md#e4-完整-battle-本地回归)。原构建报告继续按原范围使用。双 Gate 会话、双 Login 替换、双 Gate 重启、跨 Game 投影与借号顶回已纳入普通制品验收。见[迁移表](txe2e-plan.md#系统编排迁移验收表)。

<a id="storage-refactor"></a>
## 存储重构 ST0～ST11-E

目标是让 Game 可替换。已确认的 Fusion 变更要能被下一台 Game 读到，原进程退出后仍有任务驱动 Mongo 回写。Role actor 粘性继续减少并发，故障接管与自动迁移另议。当前行为见[存储与成功边界](design.md#存储接口与-redismongofusion)和 [Fusion 流程](api-reference.md#fusion-流程)。各项取舍见 [ADR 0001](adr/0001-fusion-storage.md)。

```text
Game  根 Procedure 持有本次 GD → 校验一致性域、路由、槽和写入条件
       → 数据 Redis 同槽提交变更、修订、脏数据 TTL 和 Dirty Index → 返回提交结果
          ├─ 首次变脏 → 有界异步发布 ──┐
          └─ 超期未清 → 后台仅补缺失 ──┴→ Redis Save → Fusion 领取并读取最新数据
                                             → 条件写 Mongo → 校验令牌、修订和整组文档后清脏
```

只读事务不提交写入。条件创建单独校验存在性，物理删除走[受控流程](adr/0001-fusion-storage.md#deletion)。显式独占的有状态服务可保留 EntityCache 和 WriteBack。Redis-only、Mongo-only 及要求 Mongo 当场确认的业务维持原成功边界。

### 实施顺序与通过条件

ST0 为静态评审。ST1～ST5 先验证框架、存储与生成入口，ST6 切换 txgame，ST7-A 校验索引式 Fusion 的子键完整性，ST7-B 用 Dirty Index 修复 Save 载荷缺失，ST7-C 允许同页健康任务在补漏前完成回写。ST8-A 补齐条件创建与后续 Procedure 首次写入集合的组合验证。ST8-B 在 txgame 按进程实际依赖装配 Redis，沿用 ST3 的 Save 故障边界。ST8-C1 撤回部署权限预检，收敛回写依赖和任务载荷解码。ST8-C2 去掉带修订冷加载的重复读和索引模式的失租补登记。ST8-C3 统一 Redis 解析与建连，区分请求超时和后端故障。ST9 复用 Save 消费路径记录并回收整组热键已消失的超期任务。ST10-A 将 Save 的任务发现与执行分开，按空位领取。ST10-B 从原任务标识恢复身份，Save 载荷仅保留原始到期时间。ST10-C 共用 Dirty 的 Slot 反查表，调整 Save 键布局和生产桶数。ST10-D 在既有 Save 与 Dirty 工作流上记录进程内指标。ST10-E 以独立工具按需查询共享排期。ST10-F 在 txgame 的 Grafana 与 Prometheus 中消费两组指标。ST11-A1 修正普通更新与 Fusion 共用的 Lua 数组判断。ST11-A2 收敛变更源校验，明确合服投影与 Dirty 索引统计范围。ST11-B/C 用同一次普通包验收核对跨 Game 存储连续性、自然回写及真实监控。ST11-D 核对全链路及原构建证据，ST11-E 处理审查遗留项。每批结果只适用于当批构建及实测条件。

| 批次与依赖 | 交付范围 | 必须取得的证据 |
| --- | --- | --- |
| ST0 · 方案已定 | 核对 tx、txgen、txgame 的受管根、独立存取、创建、删除与后台路径。保留数据键和 Save 分桶，增加[同槽 Dirty 与切换方案](adr/0001-fusion-storage.md#layout) | 区分内存待写与热写后漏发。记录域键、路由、槽、发现成本与旧数据处置。进程中断、代理和恢复的实测随 ST2～ST6 取证 |
| ST1 · 依赖 ST0，定向通过 | tx 分离[根事务内的 GD 访问](procedure-locks.md#st1-根事务内的-gd-访问)与跨请求缓存，保留多 Lockey、动态补锁、排序、死锁检测、子过程回滚和已接纳工作排水 | 同根同记录只加载并登记一次，子过程读到本次修改，回滚恢复对象及标脏。新根及死锁重试不复用旧对象，死锁最多重试一次。独占缓存仍保护创建中、使用中和待写对象 |
| ST2 · 依赖 ST0，本机通过，云代理待验 | 数据 Redis [同域多根 Lua 提交及显式单根保存](api-reference.md#fusion-hot-commit)。显式传入全部键，保留首次应写回时间，区分创建与干净回填 | 验证 16384 槽映射、真实分槽与腾讯云目标代理同槽不同标签、跨槽拒绝、脚本缓存。覆盖独立双根、子键、零值、删除字段、回源后旧修订拒绝。跨域、跨后端、第二根冲突及未支持的混合操作均在首写前拒绝。确认后终止进程仍可读数据与 Dirty，未知结果不重投 |
| ST3 · 依赖 ST2，[本机定向通过](#st3-local) | [限量发布与关闭](api-reference.md#fusion-indexed)，专用 Save 故障隔离，按数据后端轮转 Dirty 并仅补缺失。复用 Fusion 领取、记录锁、Mongo 条件写与清脏 | 验证队满、断供、进程退出、共享后端健康门禁、同分值分页、过期租约与积压恢复。已有排期和退避不变，写回中再写及清脏后新写不被吞。覆盖单条及批量回源、并发创建、热键丢失、无清洁 TTL、版本冲突和实际退出 |
| ST4 · 依赖 ST1～ST3，[定向通过](#st4-local) | 根 Procedure 接同步数据与 Dirty 提交。txgen 分开生成事务访问与缓存选择，保留 Find、Snapshot、投影和[业务存取入口](../../txgame/server/internal/db/README.md) | 读写、创建冲突、回滚、只读零写入、取消、未知结果、确认后回调错误分别断言。核对 Call、Submit、排水及跨 Game 读回，禁止未知结果重投与旁路写受管根 |
| ST5 · 依赖 ST3、ST4，[定向通过](#st5-local) | 同槽登记删除意图与 Dirty，保留按 ID 修复、同步删除及后台恢复 | 删除中单读、批读、投影、旧回填和旧写入均不得恢复可见性。注入 Mongo 删除失败、Redis 收尾失败、漏发和失锁，验证恢复与顺序同 ID 重建。迟到首次插入按异常取证和人工复核验收 |
| ST6 · [默认装配已切换](#st6-local) | txgame 切换默认策略，替换无界发布，重生成并编译，同步 API、工程约定、配置及验收索引 | 重复生成一致。停旧写者，排空并核对无索引旧数据。演练新写入后的回退。普通 test 同制品验证 Bag、角色变更、换 Game 后读回、Mongo 及退出排水。独占模式另验离散刷写与关闭失败保留 |
| ST7-A · 依赖 ST6，[本机定向通过](#st7-a) | [固定子键及空文档](api-reference.md#fusion-fixed-subkeys)，修复 Clear 按路径覆盖 | 保留全字段回填和 `omitempty`，区分子键缺失、字段省略、合法清空及整组过期。验单读、批读、投影、多根预检、回写前和清脏前丢键 |
| ST7-B · 依赖 ST3、ST7-A，[本机定向通过](#st7-b) | [Save 载荷补漏](api-reference.md#fusion-save-recovery)，复用原有 Dirty 轮转和入队脚本 | 仅补缺失字段，保留既有排期、租约、后续登记和退避。孤立 pending 报错。载荷恢复后 GD 缺键仍拒绝覆盖 Mongo 和清脏 |
| ST7-C · 依赖 ST7-B，[本机定向通过](#st7-c) | [Save 同页部分领取](api-reference.md#fusion-save-recovery)，合并到期候选遍历 | 缺载荷保留原排期和尝试次数。健康任务先结算，缺失项补漏后单独推进。整页缺失不扩大扫描 |
| ST8-A · 依赖 ST4、ST7-A，[本机定向通过](#st8-a) | [生成 Store](../../txgen/gen/templates/store.go.tmpl)处理已加载空 map 的首次插入 | 保留显式 null、字段省略、按键增量与回滚。跨 Procedure 读回新增条目，检查修订只推进一次 |
| ST8-B · 依赖 ST3、ST6，[本机定向通过](#st8-b) | [按服务选择 Redis 路由](../../txgame/docs/runtime.md#进程的-redis-路由)，合启取并集 | 专用 Save 临时断供不阻断无关服务。共享后端故障、已选配置错误和认证失败拒启 |
| ST8-C1 · 依赖 ST2、ST4、ST7-A，[本机定向通过](#st8-c1) | 撤回[同槽提交](api-reference.md#fusion-hot-commit)的逐键 ACL 预检，按路径检查回写依赖，复用严格任务解码 | 保留多根冲突拒绝和结果未知不重投。索引回写无需普通读取器，非法载荷不影响同批有效任务 |
| ST8-C2 · 依赖 ST3、ST4、ST7-B，[本机定向通过](#st8-c2) | [带修订的读取](api-reference.md#fusion-indexed)未命中后直接取锁，旧处理者失租后不再改写索引模式的排期 | 锁内命中跳过 Mongo，解锁后读回配对的正文与修订。已完成、后续登记和退避不受旧处理者影响，无索引恢复仍生效 |
| ST8-C3 · 依赖 ST3、ST8-B，[本机定向通过](#st8-c3) | [具名 Redis](api-reference.md#redis-具名存储) 每个 URI 解析一次，装配共用解析结果，调用期限覆盖套接字读写 | 请求期限到达不关闭全局健康入口，独立 Save 断供与共享后端故障仍分别处理。复验积压上限、Dirty 补漏和在途排水 |
| ST9 · 依赖 ST3、ST5、ST7，[本机定向通过](#st9) | [过期异常回收](api-reference.md#fusion-expired-dirty)沿用现有 TTL 和 Dirty 首次排期，记录损失后只移除对应成员 | 验证整组过期、仍有残键、重新写入、失锁和排期变化。共享索引其他成员及 Mongo 基线不受影响，Save 正常结算 |
| ST10-A · 依赖 ST3、ST7-C、ST9，[本机定向通过](#st10-a) | [Save 分段轮询和并发回写](api-reference.md#fusion-save-polling)。保留单轮领取、现有桶数、数据格式和租约 | 验证多实例分段、尾段轮转、热桶让出、游标故障恢复、慢任务与空位补领、部分成功先结算、取消与排水 |
| ST10-B · 依赖 ST10-A，[本机定向通过](#st10-b) | [方案 D](api-reference.md#fusion-save-payload) 沿用任务标识，Save 载荷仅保存原始 `DueAt` 的 Unix 毫秒值 | 核对身份、桶位置、Dirty、跨时区到期、租约、补漏、退避和格式切换与回退 |
| ST10-C · 依赖 ST10-B，[本机定向通过](#st10-c) | [Save 按逻辑桶均匀分槽](api-reference.md#fusion-save-polling)，release 使用 512 桶 | 核对原 Dirty 标签、六键同槽、生产首尾桶轮转、租约、配置与空队列切换 |
| ST10-D · 依赖 ST10-C，[本机定向通过](#st10-d) | [Save 与 Dirty 进程内观测](api-reference.md#fusion-save-metrics) | 核对发布、部分领取、修订确认、失租、补漏和超期，限制序列与分配，不新增后端查询 |
| ST10-E · 依赖 ST10-C、ST10-D，[本机定向通过](#st10-e) | [共享队列排期检查](api-reference.md#fusion-save-inspect) | 独立工具读取实际桶，区分等待、到期和退避。失败不报零，抓取不查库 |
| ST10-F · 依赖 ST10-D、ST10-E，[本机定向通过](#st10-f) | [Fusion 五组视图与告警](../../txgame/monitoring/README.md#fusion-dashboard) | 进程与队列独立筛选，区分快照缺失、真实零、持续积压与超期热键消失 |
| ST11-A1 · 依赖 ST7-A、ST8-A，[本机定向通过](#st11-a1) | [Lua 局部路径类型](api-reference.md#局部路径的类型约束) | 字符串键不改变容器类型。验证生成 Store 增量写入和 Fusion 局部更新，保留空容器、Clear、null、深层路径和安全整数 |
| ST11-A2 · 依赖 ST11-A1，[本机定向通过](#st11-a2) | Redis 公开入口校验、合服只读投影与生成 Procedure 验收 | 保留空源拒绝、无变更跳过路由、租约结算和跨根删除隔离。按角色字段核对合服，按槽标签统计 Dirty 索引 |
| ST11-B · 依赖 ST11-A2，[本机通过](#st11-b) | [新普通 test 制品](../../txe2e/manifests/st11-base-darwin-amd64.json) | 验证跨 Game 的 Redis 主文档、固定子键和修订，首次 Dirty 与分桶 Save 原排期，600 秒自然回写、TTL 和租约清理 |
| ST11-C · 依赖 ST10-F，[与 ST11-B 联验通过](#st11-c) | [真实 Fusion 抓取](../../txe2e/README.md#st11) | 按需启用 Game 指标。核对发布、领取、修订确认与结算，分清 Game 停止、共享排期真实零和采集失败 |
| ST11-D · 依赖 ST11-B/C，[只读审查完成](#st11-d) | ST0～ST11 实现、断言、制品及活动文档 | 区分原构建实测与静态风险，明确保留的职责和待修正项 |
| ST11-E · 依赖 ST11-D，[已收口](#st11-e) | 失租续排、回写期限、共用退避计算、短时重投与验收断言 | 真实 Redis 换代、可控慢 Mongo、普通及 `-race` 定向回归、验收脚本离线验证 |

### ST1 本地回归（2026-12-14）

- [根事务查询](../tests/txn_find_test.go)覆盖嵌套复用、子过程和根回滚、私有根拒绝旧脏数据、加载中取消、拒绝延迟写回及关闭等待已接纳加载。两次调用反序动态补锁形成真实等待环，共加载五次，两次成功各加载两个根，另一次加载随死锁回滚。[连续成为死锁受害者](../modules/txn/lockey_contract_test.go)时，标准调用最多执行两次。
- tx 的 `modules/txn`、`modules/entitycache`、`lifecycle` 全包及 `tests`、`internal/framework`、`server` 相关用例普通和 race 均通过。txgen 的缓存开关与生成 Store 回滚测试入口普通和 race 均通过，入口内部对临时生成包运行普通测试。
- txgame 的 `internal/db`、`internal/operation`、`internal/writeback` 定向普通和 race 通过。另用临时内存读取器与实际生成的 GDRole 核对示例，父子过程只加载一次，根回滚恢复名称和脏标记，普通与 race 通过。未运行依赖外部服务的 `TestFormalProcessWriteBackShutdown`，未切换 Game 默认路径，未验证 Redis 同槽提交或腾讯云代理。

<a id="st2-local"></a>
### ST2 本地回归（2026-12-14）

- 本机 Docker 隔离 Redis 8.8.0 单机和原生三主分槽，三个主分片各持有 0～5460、5461～10922、10923～16383，全部槽正常。[离线遍历](../storage/redis/dirty_test.go)核对 16384 个索引映射。原生集群以 `CLUSTER KEYSLOT` 抽查 15391 和 3196，`{1001}` 与 `{s21366}` 同槽脚本成功，跨槽脚本返回 `CROSSSLOT`。两种环境均验证冷脚本 `NOSCRIPT` 回退及命中。
- [发送前反例](../tests/fusion_commit_test.go)核对无变更、取消、非法身份、跨域、跨后端、跨槽、键重叠和缺修订均未发送。[真实 Redis](../tests/fusion_commit_integration_test.go)核对普通命中一次脚本读、不同记录 ID 同域双根一次脚本写。第二根冲突、删除中或路径错误时第一根与索引不变。确认后读回零值、字段删除、子键补丁和脏期限，重复保存保持首次分值，索引无 TTL。
- 条件创建登记 Dirty，持锁回填不登记。令牌过期、重复创建、热键过期后旧修订和缺正文的脏记录均有拒绝断言。真实脚本成功后在调用方丢弃响应，验证结果未知、标脏保留、仅发一次且修订只增一次。子进程确认创建后直接退出，父进程读回正文、修订和 Dirty。未模拟 Redis 自身宕机。
- `go test -mod=readonly -count=1` 普通及加 `-race` 均通过。范围为 `./storage/...`、单机设置 `TX_REDIS_ENDPOINT` 与 `TX_ST2_REDIS_URI` 后的 `./tests -run '^Test(Fusion|Redis|Storage|DelayTask|TaskBackend|TransactionFind)'`，以及原生分槽设置 `TX_ST2_CLUSTER_ADDR` 后的 `./tests -run '^TestFusionCommit'`。单机跳过的分槽专项已在三主环境执行。未配置 `TX_MONGO_URI` 的 10 项 Mongo 集成测试跳过，回填使用测试文档。
- `TestFusionCommit*` 普通与 race 各轮均为单机 5 项通过、1 项分槽专属跳过，三主分槽 6 项通过。最终两种环境共四个 Redis 进程的 `tx:st2:*` 临时键均为零，隔离容器已移除。
- **腾讯云代理待验。** 使用授权隔离实例复验同槽不同标签、跨槽拒绝、脚本加载和回退，核对目标代理版本及限制。未做在线迁槽、Save 补漏、Mongo 最终确认、应用切换或压测。

<a id="st3-local"></a>
### ST3 本地回归（2026-12-14）

- [运行时与存储集成](../tests/fusion_indexed_test.go)使用本机 Docker Redis 8.8.0、MongoDB 8.0.26。独立 Save 断供用关闭的本机端口模拟。原写者成功创建并关闭后，另启存储运行时，接入可用的独立 Save，验证调度器补漏、Mongo 读回和清脏。再冷读、带修订更新，验证正常发布和租约结算。[健康门禁](../storage/runtime/indexed_test.go)区分专用 Save 与共享 Redis。
- 子进程写入同槽正文和 Dirty 后直接退出，父进程接手补漏并读回 Mongo。单机和真实三主均用同一 Redis 后端的独立任务键验证该用例。缩短遗留记录锁期限，推进测试游标、记录分值或传入的检查时间。未等待整轮 16384 槽或实际 TTL 到期，未模拟 Redis 自身宕机。
- 验证有界发布、同分分页、坏成员隔离、保留排期与退避、过期租约接管、在途续接、排水超时后再次等待。并发创建仅一方成功。Mongo 条件写冲突、锁失效和快照过时均不误清。未配置清洁期限也清脏，保留有限 TTL。覆盖单条和批量回填、清脏后再写、重复任务及热正文丢失。
- 复查反例发现续接任务仍持有记录锁，跳过回填的冷读能读到旧 Mongo。已调整为先解锁再访问 Save，并使索引模式跳过回填时仍核对 Dirty。两项均在修正后复验。
- 以下均执行 `go test -mod=readonly -count=1` 及加 `-race` 的两轮回归。按 Go 测试事件计数，包含子用例，各行存在重复覆盖。单机配置 `TX_ST2_REDIS_URI`、`TX_ST3_SAVE_URI`、`TX_REDIS_URI`、`TX_REDIS_ENDPOINT` 和 `TX_MONGO_URI`，存储全包另设 `TX_MONGO_LATE_WRITE_ADDRESS`。分槽配置 `TX_ST2_CLUSTER_ADDR` 和 `TX_MONGO_URI`。

| 范围 | 普通 | race | 边界 |
| --- | --- | --- | --- |
| `./storage/...` | 106 通过 | 106 通过 | 含既有 Mongo 迟到写入和应答丢失探针 |
| 单机 `./tests ./internal/framework` 定向 | 319 通过 | 319 通过 | 每轮仅跳过分槽专项。8 项 `TestIndexed*` 全通过 |
| 三主 `./tests -run '^Test(Indexed\|FusionCommit)'` | 23 通过 | 23 通过 | 每轮仅跳过双单机运行时用例。7 项 `TestIndexed*` 通过 |

单机定向使用 `-run '^Test(Indexed|Fusion|Redis|DelayTask|TaskBackend|Storage|TransactionFind|BuiltInStorageCModsWaitForFusionWorkerBeforeRollbackConnections|RuntimeConfigRejectsInvalidDelayTaskLeasePrecision)'`。结束后五个 Redis 进程均无 `tx:st[23]:*` 测试键，两个隔离容器已移除。

本批只启用存储层，未切换生成访问和 Game 默认路径。物理删除留到 ST5。未做腾讯云代理、在线迁槽、长时间积压恢复、正式应用验收或压测。原 ST2 证据边界不变。

<a id="st4-local"></a>
### ST4 本地回归（2026-12-14）

[同步 Procedure](api-reference.md#fusion-procedure)和 [txgen 事务域](../../txgen/docs/reference.md#fusion-domain)现可显式启用。生成器在临时模块生成并运行[角色与背包样例](../../txgen/tests/testdata/fusion/procedure_test.go)，未切换 txgame。普通与 race 均以 `-count=1` 执行，按外层 Go 测试通过事件计数，含子用例，未重复计入临时模块内部测试。

| 范围 | 普通 | race | 覆盖 |
| --- | --- | --- | --- |
| tx 的 txn、entitycache、writeback、storage/... 和 runtime | 201 | 201 | 锁、撤销、读写、回填和延迟回写 |
| tx 的 server、internal/framework、tests 定向 | 143 | 143 | 装配互斥、Call、Submit、排水、提交与索引。每轮另跳过一次 `TestFusionCommitClusterSlots` |
| txgen 的 gen、tests 定向 | 29 | 29 | 临时生成包同步执行相同模式，含域声明、跨根更新和宿主读回 |
| txgame/server 的 internal/db | 11 | 11 | 现行业务便利入口回归，沿用原装配 |

- 使用本机隔离的 Redis 8.8 和 MongoDB 8.0。生成包通过 `TX_ST4_REDIS_URI`、`TX_ST4_MONGO_URI` 连接，同进程启动两个独立宿主，共享数据后端，本例 Save 与数据共用 Redis。缺少任一环境变量时仅跳过实际双宿主用例。
- 条件创建单根，冲突及混写拒绝。两个宿主共享本机锁，直接推进第二根的 Redis 修订模拟竞争，验证第一根修订和正文均未改变。成功批次两根修订各加一，同槽 Dirty 保留两条，另一宿主读到新值。只读不发提交，事务外可读快照和投影。
- 通过生成包探针覆盖子过程回滚、发出前取消、应答未知时只清理且不重投、确认后回调失败、在途提交阻止提前排水。真实 Redis 应答丢失的存储层断言仍由 [ST2 用例](../tests/fusion_commit_integration_test.go)承担。
- 本轮未重跑真实分槽，沿用 ST2、ST3 的存储层证据。未等待样例 600 秒 Mongo 回写，未验证腾讯云代理、实际 Game 跨进程切换或压测。索引模式物理删除和默认装配切换分别留至 ST5、ST6。

<a id="st5-local"></a>
### ST5 本地回归（2026-12-14）

[维护入口](api-reference.md#fusion-delete)和[存储故障用例](../tests/fusion_delete_indexed_test.go)使用隔离 Redis 8.8、MongoDB 8.0。单机与本机三主均执行相同的三个删除专项。三主覆盖全部 16384 个槽，角色 1001 对应的主记录和索引同属 15391 槽。使用测试专属游标和推进的检查时间验证补漏，未等待实际轮转。

- 原实现拒绝索引删除。修正后验证 Mongo 删除失败时意图和 Dirty 均无 TTL，单读、批读及投影隐藏记录，旧更新、回填和重建被拒。追加跳过回填的反例后，修正了带选项查询仍返回删除错误的差异。丢弃本地提示后仅靠 Dirty 补漏完成删除，顺序重建拒绝旧修订，旧任务只处理当前状态。
- 损坏的正文按 ID 修复。索引类型错误先拒绝，失锁不清理新锁及意图，Mongo 已不存在时后台仍能收尾。实际执行清理后丢弃应答，调用返回未知且未重发。
- 复查时在 `items` 子键写入 `@tx:deleted`，首次实测后台错误删除了 Mongo 主记录。改为只认主键的意图，单次脚本读取及批量 MGET 对损坏子键报错。复测确认 Mongo 主记录仍在，持锁但没有删除标记也不能收尾。
- 主动打破隔离前提，阻塞首次 Mongo 插入并移除测试记录锁，完成删除后再允许旧插入继续。实测 Mongo 出现旧文档，旧任务报告失锁和修订，Redis 无残留，重复消费不会自动再删。须按 [ADR 0001](adr/0001-fusion-storage.md#deletion)人工复核，不能据此承诺并发重建安全。
- [txgen 生成包](../../txgen/tests/testdata/fusion/procedure_test.go)在同进程双宿主验证事务内拒绝删除、带修订的 Find 和独立快照隐藏标记、单键及复合键删除、同槽其他根及其 Dirty 未被误清。

| 范围（外层 Go 通过事件，含子用例） | 普通 | race | 边界 |
| --- | --- | --- | --- |
| tx 单机，存储、runtime、txn、entitycache、writeback | 200 | 200 | 单列下述 Mongo 计数器专项 |
| tx 单机，tests、server、internal/framework 定向 | 423 | 423 | 每轮跳过分槽专项 |
| tx 三主，`Test(Indexed\|FusionCommit)` | 26 | 26 | 每轮跳过双单机运行时用例，单机已覆盖 |
| txgen 的 gen、tests 定向 | 33 | 33 | 含临时生成包普通和 race，未重复计数 |

**原构建失败记录。** 扩大回归时 [TestCounterReserveMongoIntegration](../storage/mongo/mongodriver/counter_integration_test.go) 普通通过，race 两次出现首次并发预留的 Mongo `E11000`（14/16、15/16），单独复跑曾通过。用未修改的 `3af8ce3` 归档执行该专项 race 三次，两次通过、一次 15/16。上表使用 `-skip '^TestCounterReserveMongoIntegration$'` 单列该项，当时未修改计数器。后续结果见[计数器专项](#mongo-counter)。

本轮未切换 txgame，未验证腾讯云代理、在线迁槽、真实业务集群或压测。保留原 ST2～ST4 的各自证据边界。

<a id="mongo-counter"></a>
### ST6 前置修复 · Mongo 计数器并发首次预留（2026-12-14）

本机隔离 MongoDB 8.0 上，修复前普通专项 5 轮有 2 轮只成功 15/16，race 3 轮未复现。[驱动模拟](../storage/mongo/mongodriver/database_test.go)固定返回同键冲突，复现了首次插入失败后直接返回错误的问题。

- [预留契约](api-reference.md#mongo-存储模型)保持正常路径一次写入。只在确认同一 `_id` 插入冲突后，按原上下界对已有记录更新一次。不同索引、不同键、超时和写确认失败不触发重投，第二次失败也不再发起写入。
- [真实 Mongo 专项](../storage/mongo/mongodriver/counter_integration_test.go)修复后普通和 race 各 5 轮全部通过。每轮两个适配器并发预留 16 个各含 100 个编号的号段，上界从 100 到 1600，完整且无重复。末段可取到 `MaxInt64`，耗尽与负值均拒绝，读回原值未变。
- tx 驱动、分片路由、健康门禁和服务访问边界定向普通及 race 各 29 项通过。[txgame 业务编号](../../txgame/server/services/internal/businessid/sequence_test.go)使用测试计数器，两种模式各 4 项通过。数量含子用例。未切换 Game 存储装配，未做集群验收。

<a id="st6-local"></a>
### ST6 本机切换与回退（2026-12-14）

- [Game 声明](../../txgame/server/services/game/registration.go)按名称选取同步 Procedure。Role、Legion、存储探针分域，根内复用、跨请求重新加载。建角仍条件写 Mongo 并读回确认。debug/test/release 沿用延迟任务前缀隔离 Dirty。两次生成的 `server/gen/cmd`、`server/gen/data` 全部 173 个文件逐项同摘要，含 169 个 Go 文件、三份清单与一个占位文件。服务端全包编译通过。
- [普通包实测](../../txe2e/evidence/st6-fusion-handoff-darwin-amd64.json)使用 [darwin/amd64 制品](../../txe2e/manifests/st6-base-darwin-amd64.json)。同角色换 Gate、换 Game 时 Mongo 仍为空背包、等级 0。新 Game 读回原奖励，以等级 1 升到 2，修订加一。等待 601.24 秒后在线核对 Mongo，停机复读一致，Dirty 为 0。六次进程启动均正常退出，四个隔离容器已回收。证据保留两次观察失败与对应构建。
- [Go 专项](../../txgame/docs/acceptance/README.md#st6)覆盖建角、背包、升级、榜单、Submit 与真实 Actor 关闭。首次可靠任务验收等待 Ack 超时，发现探针在事务外直接保存。改用同步根后，重复请求不重复创建，真实 JetStream 与内部 RPC 分别核对 Redis 和 Mongo。
- [切换与回退](../tests/fusion_indexed_test.go)在隔离 Redis、Mongo 上用同一条带子键的记录先跑无索引写入、排空和读回，再用索引模式修改，故意不发布首次 Save。空队列不改变 Mongo，Dirty 仍有一条。推进补漏游标和调度时间，核对写回、清脏和空队列，再切回无索引路径读、写并核对 Mongo。另验发布失败、进程退出补漏与写回期间新修改。该演练覆盖存储接口，没有混跑新旧写者。
- [独占 WriteBack](../tests/writeback_shutdown_test.go)用虚拟时钟复现四根同时刷出，分批后前三根依次写入，取消后第四根可立即排水。失败根有限重试、失败保留及进程非零退出仍单独验证。
- 本轮按顶层测试名去重，tx、txgen、txgame 定向普通与 `-race` 各 218 项通过，含另行指定 Redis 的 5 项榜单用例。两个 Sched 集成用例未启用，未计入通过数。txe2e 离线 130 项及 19 个子用例通过，系统用例收集 27 项。
- 真实云代理、在线迁槽、生产数据对账、整套旧二进制回退与容量未验。切换存量环境前按 [ADR 0001](adr/0001-fusion-storage.md#切换和回退)停写、备份、排空、核对无索引数据。不能从正常换机推断宕机自动迁移。

<a id="st7-a"></a>
### ST7-A 固定子键与 Clear（2026-12-14）

- 首次故障注入复现了缺键后多根仍提交、Mongo 的非空背包被残缺快照覆盖，以及 Mongo 已写入后丢键仍清脏。生成 Store 单独清空非空 map 后旧条目仍在，清空非空队列返回路径类型错误。
- [单读、批读、投影和回写](../tests/fusion_indexed_test.go)验证从 Mongo 全字段回填、字段省略时写 `{}`、缺键时报错且不覆盖旧背包。Mongo 已写入后丢键，两种清洁期限配置都保留 Dirty。恢复原文档后可继续回写。[多根提交](../tests/fusion_commit_integration_test.go)验证第二根丢键时修改或只续期均整批拒绝，删去最后一个字段仍保留子键，整组过期后可重建。[物理删除](../tests/fusion_delete_indexed_test.go)仍支持按 ID 清理损坏记录。
- [生成代码](../../txgen/tests/testdata/fusion/procedure_test.go)用真实 Redis 核对 map、slice 各自的字段级和集合级 Clear、删除最后一项、清空再添加以及空队列丢键。追加断言时曾把创建时的显式 nil 当成字段省略。实测 `AllTouch` 写入 `{"items":null}`，与完整编码省略字段后的 `{}` 分别验收。保留 `omitempty`，未修改业务模型或生成模板。
- 普通和 `-race` 各通过 397 个去重顶层测试。tx 的 `storage/...` 与 `tests` 定向共 380 项，txgen 生成与 Clear 相关 7 项，txgame `internal/db` 10 项。tx 单机 379 项、三主分槽 18 项有重合。槽位专项仅在分槽运行，独立 Save 故障专项仅在两台单机 Redis 运行。txgen 临时生成包同步启用 race，不重复计数。
- 使用隔离的本机 Redis 和 MongoDB。未运行完整业务集群、压测、腾讯云代理或存量切换。[切换与回退](adr/0001-fusion-storage.md#切换和回退)要求先核对旧稀疏记录。ST6 的普通包结果仅适用于当时构建。

<a id="st7-b"></a>
### ST7-B Save 载荷补漏（2026-12-14）

- 修复前复现了单条任务丢失载荷导致同页领取失败、已有排期时补漏返回成功却未修复、孤立 `pending` 被忽略。[入队脚本](../storage/task/redis/scripts/enqueue.lua)现通过 `HSETNX` 只写缺失载荷。正常入队、领取和结算流程不变。
- [真实 Redis 任务队列](../tests/task_backend_redis_test.go)验证两个补漏者并发修复后，原到期时间可领取同页两条任务各一次，保留大整数 ID 和路由键类型。[索引回写](../tests/fusion_indexed_test.go)覆盖失败退避、租约到期前后、执行中正常再登记、已有载荷保留及孤立 `pending` 原样报错。首次回归对旧 `Complete` 返回错误的预期有误，已按原契约分别核对幂等完成、`Retry` 报错和新令牌不变。
- 组合故障在 Save 载荷修复后再次修改 GD，再移除背包子键。调度器领取后退避，Mongo 保留原背包和旧名称，Dirty 保留。测试将背包子键恢复为原始内容，到达重试时间后写入最新名称并清理 Dirty 和 Save 状态。
- 本机隔离 Redis 与 MongoDB，普通和 `-race` 各通过 **382** 个去重顶层测试。单机组 `storage/...` 和 `tests` 定向各轮 381 项，真实三主分槽组各轮 20 项。槽位专项在分槽组执行，独立 Save 故障专项在两台单机 Redis 执行。组合故障在单机和分槽均用同一后端的独立任务键，推进测试游标和调度时间，未等待完整轮转。未验腾讯云代理、存量切换或性能，未启动业务集群。

<a id="st7-c"></a>
### ST7-C Save 同页部分领取（2026-12-14）

- 旧脚本在三条定向用例中复现了单条载荷缺失导致同页无租约。[领取脚本](../storage/task/redis/scripts/claim.lua)合并预检和发租约两次遍历，每个到期候选只做一次 `HGET`。[后端](../storage/task/redis/backend.go)返回有效租约和缺失任务的错误，复用原 Scheduler 结算与 ST7-B 补漏。
- [任务队列](../tests/task_backend_redis_test.go)验证缺失项前后的健康任务都能完成。真实 Redis 中，已失败一次的任务丢失载荷后保留原退避分值和尝试次数，两个补漏者并发修复后仅该任务再次领取，尝试次数变为 2。候选上限为 1 时首条缺失不越页，未引入领取游标或额外隔离队列。
- [索引回写](../tests/fusion_indexed_test.go)将两个角色放在同一 Save 桶。补漏前从 Mongo 读回健康角色的新值，只有缺载荷的角色仍脏。复用 Dirty 补漏后，GD 子键缺失仍触发退避，恢复完整后回写最新值并清理 Dirty 和 Save 状态。
- 本机隔离 Redis、MongoDB 的普通和 `-race` 回归各通过 **382** 个去重顶层测试。每轮单机组 `storage/...` 和 `tests` 定向共 381 项，真实三主分槽组 20 项。槽位专项在分槽组执行，独立 Save 故障专项在两台单机 Redis 执行。组合故障使用同一后端的独立任务键，推进测试游标和调度时间，未等待完整轮转。未验腾讯云代理、存量切换或性能，未启动业务集群。

<a id="st8-a"></a>
### ST8-A 空 map 首次写入（2026-12-14）

- [生成的 Fusion 夹具](../../txgen/tests/testdata/fusion/procedure_test.go)在本机 Redis 8.8、MongoDB 8.0 上复现。创建后 Redis 保留 `{"items":null}`，后续 Procedure 调用 `ItemsStore().Set(3, 7)` 返回 `storage: document path type mismatch: items`。修复后重新读取条目值为 7，修订加一。原有 Clear、Dirty 和缺键断言保留。
- 声明事务域的根复用已加载标记和按键操作记录，空 map 首次写入替换父字段。省略字段加载后回滚恢复干净的空 map，同一轮按键删空再添加保留两条增量。[普通投影](../../txgen/tests/store_behavior_test.go)仍按键记录。[背包](../../txgame/server/services/game/modules/internal/bag/module.go)移除首次领取分支，[连续五次领奖](../../txgame/server/services/game/modules/bag_procedure_test.go)只在首次建立整个背包。
- tx 的原子提交、子键完整性、路径与省略字段共 6 项，txgen 的 Store、生成编译和 Fusion 夹具，以及 txgame 的 db、背包与 BON 增量定向普通和 race 均通过。通过 `GOFLAGS=-race` 覆盖临时生成包。连续两次生成的 228 份文件摘要一致，仅 txgame 的 GDRoleStore 和 GDStorageProbeStore 产物变化。
- [异步领奖专项](../../txgame/server/services/game/modules/submit_storage_test.go)在冷加载和预热两种条件下分别通过普通和 race 回归。每组接纳并排水 16 次 Procedure，按 4 个角色核对 Redis 奖励和最终 Mongo 读回。用调度器的时间参数推进到期任务，未等待自然 600 秒。
- 本次只验证本机单 Redis 与 MongoDB 及生成代码，未重新打包或重跑 ST6 普通包，未验分槽、云代理及性能。分进程 Redis 依赖隔离见 [ST8-B](#st8-b)。

<a id="st8-b"></a>
### ST8-B 按进程装配 Redis（2026-12-14）

- 修复前，Gate、Pvp、Sched 单启和三者合启都向未使用的 Save 发起 Ping，端口拒绝连接即启动失败。修复后，[正式服务注册表](../../txgame/server/internal/app/redis_test.go)解析的 8 组服务选择均得到预期路由。Login 不装配 Redis，Gate 和各 Node 保留邮箱或 Locator 所需地址。Game 从生成注册表取得数据路由，调度和 Save 分别使用自身配置。
- 使用两台本机隔离 Redis，`TestProcessRedisAvailability` 实测选定路由的启动及健康探测。独立 Save 端口关闭时，上述四组以及 Game 单启、Game/Gate/Sched/Pvp 合启均通过。Save 与调度路由同地址不同 DB 时，在线按共享端点识别，断供时拒启。错误 URI 和错误认证也拒启。缺失数据路由、Save 与业务同名在配置装配阶段拒绝。普通和 `-race` 均通过。此组只启动 Redis 存储运行时。
- 在隔离 Redis、MongoDB、etcd 和临时 debug 配置下，将 `redis-save` 指向关闭的回环端口。[Sched 单启与两种合启顺序](../../txgame/server/tests/integration/sched_mailbox_test.go)、[Game 与独立 Sched 进程重启](../../txgame/server/tests/integration/sched_test.go)均通过普通及 `-race` 回归。调度状态由验收侧独立读取。[合服观察器](../../txgame/server/tools/acceptance/merge-observe/main.go)的 `wiring` 另行通过只读接线核对。
- txgame 配置、应用装配、服务入口和合服观察器包，以及 tx 的 [Save 健康门禁](../storage/runtime/indexed_test.go)和 [Dirty 补漏与 Mongo 读回](../tests/fusion_indexed_test.go)均通过针对性普通及 `-race` 回归。未重打普通包或重跑 ST6，未验证腾讯云代理、分槽或性能。

<a id="st8-c1"></a>
### ST8-C1 撤回逐键 ACL 预检与重复校验（2026-12-14）

- **历史实验**。同槽 Role、Bag 两根提交时，撤掉 `INCR` 权限曾造成 Role 正文和子键已变、Dirty 已登记，修订仍为 1，Bag 未更新。原预检构建在本机 Redis 8.8 单机通过四组权限拒绝实验。该结果仅适用于当时的构建，当前已删除逐键 ACL 预检、专属错误映射和受限账号用例。
- **当前契约**。部署方确认命令和权限。[同槽提交](api-reference.md#fusion-hot-commit)仍校验修订、锁令牌、固定子键、Dirty 索引及补丁。明确的数据冲突在首写前拒绝。脚本执行中报错可能已有部分写入，和应答丢失一样按结果未知处理，不自动重投。取舍见[审计标准](architecture_audit_standard.md#防御依据与校验位置)。
- **重复检查**。[索引回写](../tests/fusion_indexed_test.go)仅配置记录锁和索引读取能力即可获取快照，修正前缺普通读取器会被误拒。[普通回写](../tests/fusion_task_handler_test.go)缺读取器或 Mongo 写入器仍在加锁前拒绝。注册表只检查一次。[领取任务](../tests/task_backend_redis_test.go)复用单值 JSON 解码和严格字段校验，缺字段、尾随第二个值、未知字段均报错，同批有效任务仍保留整数 ID。
- **本机回归**。Redis 8.8 单机与三主分槽验证同槽多根提交、修订边界、脚本缓存、应答丢失和创建后退出，三主另验跨槽拒绝。单机配合 MongoDB 8.0 验证条件创建与回填、固定子键、并发更新及 Save 补漏。tx 的存储与事务目标包、上述定向用例及 txgen 的[生成 Procedure](../../txgen/tests/fusion_procedure_test.go)均通过普通和 `-race` 回归。
- 腾讯云目标代理及存量数据对账仍待验证。未验证外部故障切换或性能。后续仅核对依赖超时与健康判定、积压上限和关闭排水，不在 tx 内接管外部高可用。

<a id="st8-c2"></a>
### ST8-C2 冷加载与失租处理（2026-12-14）

- [带修订的冷加载](../storage/runtime/indexed.go)首次未命中直接进入锁内复查。保留 Dirty 完整性检查、全量回填及重新成对读取正文和修订。[读取顺序探针](../storage/runtime/indexed_test.go)模拟等锁期间其他实例已回填，解锁后又更新。修正前读取 4 次，修正后 3 次，均不读 Mongo，最终读到最新正文和匹配的修订。次数只统计该场景的文档读取，不含加解锁。
- [失租处理](../storage/fusion/scheduler.go)按回写处理器是否有 Dirty Index 区分。修正前，在独立 Save Redis 上推进领取时间让新处理者接管，旧处理者失败后重新入队，会重建已完成的任务，或覆盖新持有者的 `pending` 和失败退避。修正后上述三种状态均保持，旧处理错误与 `ErrLeaseLost` 均可识别。覆盖直接使用回写处理器及运行时健康检查包装。[无索引补登记](../tests/fusion_lease_recovery_test.go)保留。
- [定向集成](../tests/fusion_indexed_test.go)使用本机独立的数据 Redis、Save Redis 和 MongoDB，复验正常回填、子键完整性、切换与回退、回写期间更新、Dirty 补漏、删除及关闭排水。普通和 `-race` 各通过 tx 目标包 76 项、tx 定向用例 128 项、txgen [生成 Procedure](../../txgen/tests/fusion_procedure_test.go)入口 1 项，按顶层用例计。未重跑真实分槽，未验证云代理或性能。

<a id="st8-c3"></a>
### ST8-C3 Redis 装配与调用期限（2026-12-14）

- [普通与索引模式](../storage/runtime/runtime.go)建连前按 URI 去重解析，[独立 Save 判断](../storage/runtime/indexed.go)复用解析出的地址。修正前，普通模式中较早的端点断供会遮住后续配置错误。修正后先报告错误的存储名，避免打印含密码的完整 URI。[原生命令验收](../storage/runtime/redis_client_test.go)使用 100 毫秒调用期限等待空列表，修正前等到 2 秒命令结束才收到 `redis.Nil`，修正后按调用期限返回超时，后续命令仍可执行。
- 在本机临时 Redis 上用 `CLIENT PAUSE 300 WRITE` 暂停写入，给单次写入 75 毫秒。修正前套接字超时被分类为 Redis 后端故障，修正后保留底层错误和 `context.DeadlineExceeded`，不关闭全局入口，两次后续 Ping 均成功。[脚本错误分类](../storage/redis/goredis/client_test.go)同时验证调用期限未到时的网络超时仍计入后端故障。写入应答超时不证明数据未写入。
- 沿用[健康探测](../storage/runtime/health_test.go)和[发布排水](../tests/fusion_indexed_test.go)机制。旧探针不能清除新故障。积压按记录合并，保留首次到期时间，超过 4096 条交由 Dirty 补漏。在途发布未退出时保留依赖，待其退出再排水。独立 Save 断供后重启恢复和 Mongo 读回通过。
- 普通与 `-race` 各通过 tx `./storage/...` 74 项、`./tests` 与 `./internal/framework` 定向 257 项、[txgame Redis 装配](../../txgame/server/internal/app/redis_test.go) 3 项，按顶层用例计。数据 Redis、Save Redis 和 MongoDB 均为本机隔离实例。另用本机三主 Redis 各通过 `TestFusionCommit*` 6 项，含单机跳过的 `TestFusionCommitClusterSlots`，其余 5 项与单机重复。未启动游戏集群、验证腾讯云代理或压测。

<a id="st9"></a>
### ST9 过期脏记录回收（2026-12-14）

- 角色和军团沿用 evo 的 600 秒回写延迟，清洁缓存分别保留 24 小时和 16 小时。脏数据沿用 tx 的 `dirtyTTL`，当前为 720 小时。自首次应回写时间起满一个周期，且主文档、所有固定子键及修订号均已消失，[Save 消费者](../storage/fusion/handler.go)才记录 `fusion dirty record expired before save` 并尝试回收。日志表示发现缺失，不能据此认定回收或落盘成功。
- [过期与补漏回归](../tests/fusion_indexed_test.go)先复现整组消失后 Dirty 成员残留。用本机真实 Redis 将首次排期调至保留期之前一小时，再删除对应热键模拟过期，未实际等待 30 天。验证冷读不能自行清脏，原排期变化、失锁或删除标记出现均阻止回收。补漏后只清理该成员及对应 Save 任务，日志可定位具体记录，后续读回 Mongo 原快照。残缺子键保留退避，修复后仍写入最新正文。
- 本机隔离的数据 Redis、Save Redis 和 MongoDB 上，普通与 `-race` 各通过 tx `./storage/...` 74 项、`./tests` 和 `./internal/framework` 定向 258 项、txgame Redis 装配及背包提交 4 项、txgen 生成 Procedure 1 项。三主 Redis 分槽各通过 11 项，含单机跳过的 `TestFusionCommitClusterSlots`，其余 10 项与单机重复。按工程、包及顶层用例去重后每种模式 338 项。未启动游戏集群、验证腾讯云代理或压测。

<a id="st10-a"></a>
### ST10-A Save 分段轮询与有界消费（2026-12-15）

- [调度用例](../tests/fusion_scheduler_test.go)复现旧行为。三条同时到期，首条阻塞，第二个消费者可领取 0 条。改造后默认串行只占用一份租约，其他消费者仍可领 2 条。开启两个执行位时，先完成的一条可立即补位，取消后不再领取，已启动的工作退出前排水不能返回。部分领取成功时先结算返回的健康任务，再报告领取错误。
- [分桶用例](../tests/task_backend_redis_test.go)用脚本替身核对 64 个空桶每轮由 64 次领取变为 1 次游标操作和 8 次领取。游标失败后重新取得区段，不从第 0 桶误扫旧区段。本机单机和三主分槽用 17 桶验证多消费者分段、热桶让出、末段及绕回。游标只负责发现，不改变租约归属。
- [txgame 三套配置](../../txgame/README.md)每进程并发 4，单桶累计上限 100，空闲或领取出错后等待 1 秒。单实例在全空时轮转 64 桶约需 8 秒加 I/O。该值不保证有积压时的发现期限，调用次数不能推导为吞吐增幅。
- 本机隔离数据 Redis、Save Redis 和 MongoDB 上，普通和 `-race` 各通过 tx `./storage/...` 74 项、`./tests`、`./internal/framework` 与 `./server` 定向 273 项、txgame 8 项及 txgen 生成 Procedure 入口 1 项。三主 Redis 各通过 12 项，含单机跳过的 `TestFusionCommitClusterSlots`，其余 11 项与单机重复。按工程、包及顶层测试去重后每种模式 357 项。未启动游戏集群、验证腾讯云代理或压测。

<a id="st10-b"></a>
### ST10-B Save 载荷仅保留原始到期时间（2026-12-15）

**初版时间文本的构建记录**

- [任务用例](../tests/task_backend_redis_test.go)先在旧实现复现完整 JSON 写入。切换后，同一角色的任务标识、64 桶下的桶号 17 及 Dirty 原文均不变，载荷由 127 B 降至 35 B。核对全部内建整数类型、极值、空路由键、多字节字符串、后缀及同页错误隔离。原始文本核算和[切换边界](adr/0001-fusion-storage.md#save-cutover)见 ADR 0001。
- 单机和三主分槽均用已退避的旧 JSON 样本验证切换、再次重试及回退，复原原始 JSON 后保留新排期与尝试次数。[补漏用例](../tests/fusion_indexed_test.go)直接检查 Hash 值，验证补漏不覆盖租约期间的新登记。[启动回滚](../internal/framework/cmod_storage_lifecycle_test.go)使用新的领取响应，仍验证回写者退出前保留存储连接。
- 本机隔离 Redis 和 MongoDB 上，普通与 `-race` 各通过 tx `./storage/...` 74 项、`./tests`、`./internal/framework` 与 `./server` 定向 277 项、txgame 8 项及 txgen 1 项。三主 Redis 各通过 14 项，含单机跳过的 `TestFusionCommitClusterSlots`，每种模式去重后通过 361 项。未迁移线上存量、验证腾讯云代理、启动游戏集群或压测。

**当前 Unix 毫秒格式**

- [登记](../storage/task/redis/scripts/enqueue.lua)只接收一个时间参数，样本载荷由 35 B 降为 13 B。原始时间与首次排期同值，后续调度不会改写原始时间。回退旧 JSON 保留任务身份、同一毫秒、当前排期和尝试次数，不恢复原时区偏移或亚毫秒部分。
- [跨时区用例](../tests/fusion_indexed_test.go)先在旧实现读到带偏移的时间文本。改造后分别以柏林和伦敦为进程时区，在本机单机及三主 Redis 上验证柏林夏令时跳时、伦敦领取、UTC 租约到期以及跨区重试。三次均提前 1 ms 无法领取，到期时成功，原始到期时刻不变。未模拟节点时钟偏差，部署要求见[节点时间约定](design.md#node-time)。
- 本机隔离 Redis 和 MongoDB 上，普通与 `-race` 各通过 tx 存储 74 项、框架与集成定向 278 项、txgame 8 项及 txgen 1 项。三主 Redis 各通过 15 项，含单机跳过的 `TestFusionCommitClusterSlots`，每种模式去重后通过 362 项。未启动游戏集群、访问云服务、迁移生产数据或压测。

<a id="st10-c"></a>
### ST10-C Save 逻辑桶均匀分槽（2026-12-15）

- 旧布局下 0 号桶实际落在槽 13907，release 仍装配 64 桶。提取[共用槽位算法](../internal/redisslot/slot.go)后，[Dirty v1](../storage/redis/dirty_test.go) 全部 16,384 个槽及原标签样本通过。[Save 用例](../storage/task/redis/backend_test.go)逐桶核对 17、64 和 512 桶的六键同槽和目标位置，也验证同槽不同桶的键独立。
- [发布配置](../../txgame/server/assets/release/runtime.yml)使用 512 桶，debug、test 及框架默认仍为 64 桶。每段 8 桶，空闲间隔 1 秒、并发 4 和 30 秒租约保持不变。单进程空闲轮转周期由约 8 秒增至 64 秒，另加 I/O。新旧版本均须[排空再切换](adr/0001-fusion-storage.md#save-cutover)，不按旧桶号查找新任务。
- [Redis 实例回归](../tests/task_backend_redis_test.go)用共享游标衔接 511 和 0 号桶，核对登记分值、领取身份及结算清理。三主 Redis 的 `CLUSTER KEYSLOT` 返回首尾槽 0 和 16352，角色示例在 64 与 512 桶时分别为槽 4352 和 6688，原 Dirty 示例仍为槽 15391。
- 普通和 `-race` 每种模式均通过 tx 存储、框架与集成定向 275 项、三主 Redis 19 项、txgame 8 项。按包和顶层用例名去重各 284 项。覆盖分段让出、失租、补漏、配置装配和正式关闭排水。未压测、迁移线上存量或验证腾讯云代理，物理分片负载仍需结合实际拓扑与访问分布判断。

<a id="st10-d"></a>
### ST10-D Save 与 Dirty 低频观测（2026-12-15）

- [Prometheus 抓取](../metrics/fusion_test.go)验证已接入时 16 个指标族、25 条序列，未接入只输出来源状态。按[组件真实选择](../internal/framework/cmod_storage_lifecycle_test.go)覆盖无索引和索引两种装配，启动失败回滚等待在途工作时仍可观测，后台任务退出后注销。
- [索引式回写](../tests/fusion_indexed_test.go)覆盖满额和停收、断供排水、缺载荷与健康任务同页、修订变化、失锁、迟到空任务、失租完成及重试、超期回收、异常退出后的 Dirty 恢复。补漏区分补排期、仅补载荷、未变与失败，保留原租约、后续登记及退避。
- 角色 1001 异常退出后补漏、回写并抓取一次。按接口计，数据侧 35 次脚本调用（1 次游标、32 页、读脏和确认），Save 4 次（空领取、补漏、领取、完成），Mongo 读版本与条件写各 1 次。计数范围不含记录锁、驱动脚本装载、重定向与测试读回。[分配对照](../storage/fusion/stats_test.go)中首次加重复登记两次 Publish 合计 7 次分配，接入前后相同。
- 普通和 `-race` 每种模式均通过 tx 指标 10 项、存储与框架定向 277 项、三主 Redis 19 项、txgame 配置与存储 7 项，按包和顶层用例名去重各 295 项。仅验证本机隔离依赖，未跑完整业务集群、压测或云代理。全局队列采集和 Grafana 面板后置，M5-C 其他范围仍暂缓。

<a id="st10-e"></a>
### ST10-E Save 队列排查（2026-12-15）

- E1 核对 [Redis Exporter](https://github.com/oliver006/redis_exporter#command-line-flags) 的集合长度和 Lua 扩展能力。自定义排期口径仍需要识别 Save 桶。E2 由 [tx](../storage/task/redis/inspect.go) 复用桶布局，交付 [txgame 独立命令](../../txgame/monitoring/README.md#fusion-save)。不在 Game 注册新的指标，不改变发布、领取和回写。
- 本机单机与三主分槽 Redis 的[只读用例](../tests/task_backend_redis_test.go)普通和 race 均通过。覆盖 17 桶首尾、到期边界、租约期间登记、重试退避、游标不推进、尾桶出错丢弃结果。同批复验共享游标和 512 桶首尾轮转。
- 独立二进制在无源码目录读取隔离 Redis 的 64 桶。两条排期中一条到期，定位到 17 号桶。连续 HTTP 抓取前后 Redis EVAL 计数均为 790。临时 Prometheus 按目标文件发现工具并读到到期量 1。将专用 0 号桶改为错误类型后单次查询非零退出，常驻采集撤下队列读数，保留成功时间。清理测试键后下一轮三项均为 0。
- 切换到测试用的非默认路由、独立前缀和 512 桶后，命令定位到 511 号桶的唯一排期，其他 Redis 路由无需在线。Prometheus 离线核对覆盖可选目标空列表、原 59 条面板查询和原有规则。
- 未实测云代理、吞吐、生产数据量或业务集群。本批未包含 Grafana 面板和告警，接入结果见 [ST10-F](#st10-f)。全局 Dirty 扫描、剩余 TTL 和 M5-C 的其他范围未启用。

<a id="st10-f"></a>
### ST10-F Fusion 仪表盘与告警（2026-12-15）

- [应用仪表盘](../../txgame/monitoring/docker/grafana/application.json)新增 14 个面板、18 条查询，覆盖发布、消费与共享排期、回写、Dirty 滞留和数据安全。按进程选 Game，按环境和集群选可选的共享排期工具。沿用现有指标，未新增业务链路计时或 Redis、Mongo 请求。
- [查询](../../txgame/monitoring/tests/verify.py)和[告警](../../txgame/monitoring/tests/alerts.test.yml)离线回归通过。覆盖 77 条查询、8 条原规则、7 条 Fusion 规则和 3 条可选示例。检查未启用、抓取失败、120 秒快照有效期、真实零、执行位忙、持续积压、计数重置及超期发现。阈值供研发排查使用。
- [临时 Compose](../../txgame/monitoring/tests/verify_compose.py)使用两个模拟端点。通过 Grafana 数据源选定一台 Game，读到本地待发 3，共享等待 7、到期 2、最老超时 95 秒。重建后 Grafana 数据卷标记与 Prometheus 历史样本可读。未连接业务集群、实测告警通知、验证云端或压测。

<a id="st11-a1"></a>
### ST11-A1 字符串 map 与数组识别（2026-12-15）

- 真实单机 Redis 8.8.0 上，[生成 Store](../../txgame/server/tests/integration/change_storage_test.go) 写入 `LabelsStore().Set("__arr", 1)` 后保存成功，读回却报数组无法解码为 map。[Fusion](../tests/fusion_commit_integration_test.go) 只更新 `rankInfo.level` 也会把相邻的含 `__arr` 对象写成 `[]`。
- [共享补丁](../storage/redis/scripts/document_patch.lua) 去掉按 `__arr` 判断数组的分支。原键名、文档格式和 Redis 请求次数不变。已被旧脚本覆盖的值无法从空数组推回。
- 本机单机 Redis、MongoDB 定向普通及 `-race` 最终各通过 90 个顶层用例（tx 79、txgame 3、txgen 8）。覆盖字符串键、数组元素子字段、Clear、空对象与空数组、null、深层变更及安全整数上界 `9007199254740991`。未跑集群或压测。
- [txgen 生成 Procedure 用例](../../txgen/tests/testdata/fusion/procedure_test.go) 首次普通回归在 Clear 之后误把 `dirty:v1:cursor` 计入索引。现场核对为一个字符串游标和一个含两个成员的 ZSET。原用例复跑通过，后续修正见 [ST11-A2](#st11-a2)。

<a id="st11-a2"></a>
### ST11-A2 变更源校验与验收观察边界（2026-12-15）

- 普通 Adapter、路由 Stores、Fusion 提交与[公开补丁入口](../storage/redis/document.go)各自在首次访问变更源前校验一次，复用校验后的内部路径。保留 nil 与带类型空值拒绝、空变更跳过、路径检查及失败不清脏。[任务登记](../storage/task/redis/scripts/enqueue.lua)移除未使用的 stale 常量，完成与退避仍校验租约。
- [合服观察器](../../txgame/docs/runtime.md)改用生成字段投影。原接线和终态用例先复现未限定字段，再分别验证角色 ID 和角色 ID、出生服、战斗信息。Mongo 账号投影、最终角色与合服目录断言保留。固定子键完整性由 [Fusion 专项](../tests/fusion_indexed_test.go)承担。
- [txgen 双宿主 Procedure](../../txgen/tests/testdata/fusion/procedure_test.go)预置共享游标，复现旧扫描多计一键。限定 `dirty:v1:{*}` 后核对同索引两成员、删除一根不影响另一根以及最后清理。
- 本机隔离单机 Redis、MongoDB 定向普通和 `-race` 各通过 175 个顶层用例（tx 166、txgame 8、txgen 1）。双宿主为进程内存储夹具。未运行集群或压测，未重新交付制品。本批未覆盖跨 Game 回写及监控联动，另见 [ST11-B/C](#st11-b)。

<a id="st11-b"></a>
### ST11-B 普通制品跨 Game 自然回写（2026-12-15）

[同一普通 test 包](../../txe2e/manifests/st11-base-darwin-amd64.json)由两台 Game 先后运行。[验收入口](../../txe2e/tests/test_combined_services.py)沿用 ST6 主动交接顺序，保留首次变脏的 600 秒排期，核对热记录、Mongo、Dirty、Save 和退出。test 使用单 Redis 的 64 桶。槽位映射按键名校验，不代表实际物理分片验证。

- 同一角色经两台 Gate 登录。第一台 Game 领奖、升至 1 级后正常退出，Mongo 仍为 0 级、空背包。第二台恢复背包并升至 2 级，修订加一。Dirty 成员、Save 第 3 号桶的任务标识与毫秒排期均未变化。
- 从首次变脏计时，600 秒到期前 7.345 秒仍为建角基线，到期后 12.639 秒已读到 2 级及道具。主用例从交接后开始轮询 557.22 秒，距首次变脏 613.315 秒读回最终值。读回时刻不能精确到 Mongo 写入瞬间。
- 主文档、固定子键和修订号三键同刻过期，清脏后保留期从 720 小时收敛至 24 小时。修订不再增加，Dirty 与对应桶六键消失。停机前后 Mongo 一致。5 实例共 6 次启动均正常退出，4 个业务依赖已回收。

<a id="st11-c"></a>
### ST11-C 真实 Fusion 监控联验（2026-12-15）

[txgame 环境工具](../../txgame/cmd/README.md#启停用于调试或验收的本机拓扑)仅按需分配 Game 指标端口。[txe2e](../../txe2e/README.md#st11)持有独立采集器和监控项目，复用 ST11-B 的配置与数据。保留 15 秒抓取和 60 秒队列快照，不依赖瞬时捕获在途值。领取、确认、结算分别查计数，Mongo 最终状态独立读回。

- [实测归档](../../txe2e/evidence/st11-fusion-handoff-darwin-amd64.json)保留首轮按实例名归集查询结果时的脚本失败。修正后沿用同一制品，JUnit 684.804 秒通过。Game A 停止后 `up=0`，Game B 领取、确认与完成各一次，重试、失租均为零。独立采集器在有效快照中待办从 1 变为 0。回收 Redis 后采集器仍在线，撤下三项队列值并保留最后成功时间。
- 实际采样未捕获短暂到期积压，不由此推断任务从未等待。未触发真实补漏或告警。离线通过 txgame 16 项、txe2e 132 项和 19 个子用例、77 条面板查询及规则检查。业务容器与两次临时监控项目已清理。未跑其余 26 项系统用例、云代理、在线迁槽或压测。

<a id="st11-d"></a>
### ST11-D 最终收口审查（2026-12-15，已完成）

**架构保留，审查时发现的三项风险见下文，后续处置见 [ST11-E](#st11-e)。** 本轮对照 [ADR 0001](adr/0001-fusion-storage.md)、[写回与回收](engineering-conventions.md#ec-07)、[排水与退出](engineering-conventions.md#ec-08)和[验收证据](engineering-conventions.md#ec-10)，只读核对 tx、txgen、txgame、txe2e、txclient 的当前变更。未发现已发生的 GD 覆盖。以下风险来自调用链和时序分析，未重跑验收或压测。

- **P1 失租后续排。** [ST8-C2](#st8-c2) 已阻止索引模式在重试失租后补登记。另一路径中，[Handler](../storage/fusion/handler.go) 在 Mongo 写入后发现修订已变，释放记录锁后直接调用 [普通入队](../storage/task/redis/scripts/enqueue.lua)。若 A 在解锁后暂停，B 已接管并完成或进入退避，A 恢复后仍可重建任务或覆盖排期。[Scheduler](../storage/fusion/scheduler.go) 随后才调用带令牌校验的 Complete，无法撤销前面的入队。
- **P1 普通回写期限。** [物理删除](../storage/fusion/delete.go) 使用记录锁剩余期限。普通回写的 Mongo 版本读取和条件写沿用调度上下文，未落实 ADR 的单次操作预算。慢调用可能占满默认 4 个执行位，阻塞后续领取。记录锁和 Save 任务租约各自到期。
- **持续发布失败漏告（原审查列为 P1，后转入[应用观测](#fusion-publish-alert)）。** [发布器](../storage/fusion/dispatcher.go) 在审查时最大退避 60 秒，叠加请求耗时后，连续失败间隔可能超过 [TxgameFusionPublishFailing](../../txgame/monitoring/docker/prometheus/alerts.yml) 的 1 分钟观察窗口。窗口内无增量会打断连续 5 分钟的告警计时。

**保留边界。** Game 继续按 Procedure 同步提交数据 Redis 与 Dirty Index，Redis Save 负责正常排期，Dirty 负责补缺。保留显式独占的 EntityCache/WriteBack、无索引模式的失租补登记、单轮领取与后台分段轮询。未发现需要恢复的旧载荷兼容层或命令级 ACL 预检。两处退避计算重复，列为低优先级清理。

**证据边界。** ST6 的 7 份制品摘要一致，后续验收脚本已有变更。ST11 的 8 份制品、包内服务二进制、两轮 JUnit、4 份原始记录和监控配置副本均与归档相符。保留 [ST11-B](#st11-b) 和 [ST11-C](#st11-c) 的原构建结论及[首轮失败记录](../../txe2e/evidence/st11-fusion-handoff-darwin-amd64.json)。主动交接时没有失租，未触发真实补漏或持续失败告警。原记录不能代替 ST11-E 的故障验证。

<a id="st11-e"></a>
### ST11-E 最终修正（2026-12-15，已收口）

保留原编号。第 1、2、4、5 项已完成，第 3 项移出存储验收。

| 顺序与工程 | 改动 | 通过条件 |
| --- | --- | --- |
| 1 · tx，已通过 | 将索引式修订变化的续排意图交由 [Complete Lua](../storage/task/redis/scripts/complete.lua) 在令牌校验后原子结算，优先保留已有 `pending`。保持先释放记录锁再访问 Save，不增加锁或令牌预查 | 组合 [TestIndexedSchedulerLostLease](../storage/runtime/indexed_test.go) 与 [TestIndexedWriteDuringSave](../tests/fusion_indexed_test.go)，用真实 Redis 推进租约。旧持有者不得重建已完成任务、覆盖新 `pending` 或退避，合法持有者只续排一次 |
| 2 · tx，已通过 | 以调用方期限和固定记录锁剩余时间约束普通回写的版本读取、条件写及确认。预算不足时停止发起新操作，为解锁和任务结算保留清理机会，不加自动续租 | 可控慢读、慢写超时后保留未确认的 Dirty，拒绝迟到清脏。核对实际返回、执行位释放及关闭排水，不能由超时推断 Mongo 未写入 |
| 3 · 已转出 | [Fusion 发布失败告警](#fusion-publish-alert) | 由部署侧评估规则，不阻塞存储收口 |
| 4 · tx，已通过 | 收敛发布器与调度器相同的退避计算，保留各自唤醒、计数与租约逻辑。后续补充[索引提示短时重投](#fusion-dispatcher-window)。修正 [持久化入口注释](../runtime/persist.go)，区分默认 Fusion 与独占 WriteBack | 核对退避上限和抖动边界，保留有界发布与排水断言，同步活动文档 |
| 5 · txe2e，[已通过](#st11-e-offline) | 自动断言到期前 Mongo 基线、连续采集失败时的最后成功时间和正常场景的发布超窗数 | 离线验证临近到期的查询完整落在到期前且仍为基线。Redis 停止后采集器在线、队列值撤下、最后成功时间不变。正常交接两端发布超窗均为零 |

#### 第 1 项 · 修订变化与 Save 租约换代（2026-12-15）

- [组合回归](../tests/fusion_indexed_test.go)在真实 Mongo 条件写后提交新修订，确认记录锁释放后、旧处理者首次访问 Save 前推进 Redis 领取时间。修正前可复现已完成任务被重建、新持有者的待续排期和失败退避被提前。当前令牌仍有效时，普通入队同样会覆盖已有 `pending`。
- [处理器](../storage/fusion/handler.go)保留 Dirty，[调度器](../storage/fusion/scheduler.go)在解锁后把续排交给同一次 [Complete](../storage/task/redis/scripts/complete.lua)。旧令牌只记失租。有效令牌优先接续已有登记，否则以新时间更新载荷和排期，尝试次数重新起算。单桶测试中原处理者访问 Save 从领取、入队、结算三次降到领取和结算两次。另模拟脚本成功后应答丢失，确认错误可识别、排期仍在且未追加重试。
- 本机 Redis、独立 Save Redis 与 Mongo 定向普通及 `-race` 各通过 113 个顶层用例（tests 105、storage/runtime 6、storage/task/redis 2），无用例跳过。组合回归六个子场景均通过，另覆盖索引失败失租、无索引补登记、共享与独立端点健康判定及断供恢复。换代通过推进领取时间触发，未等待实际租约时长。未重跑 ST11-B/C 或压测，第 2～5 项未实施。

#### 第 2 项 · 普通回写期限与实际排水（2026-12-15）

- [修正前复现](../tests/fusion_save_deadline_test.go)。无调用方期限时，慢版本读取在锁期将尽时仍占着唯一执行位。真实 Mongo 首次插入后延迟成功应答，原处理器直到调用方期限耗尽仍尝试确认。
- [回写处理器](../storage/fusion/handler.go)从取锁前按调用方剩余时间和固定锁期的较短值分配一次预算，留一成给解锁和 Save 结算。索引和无索引共用截止时间。超时后不再发起下一步普通回写，不改变任务租约、续排和失败退避协议。详见 [ADR 0001](adr/0001-fusion-storage.md)。
- 虚拟时间验证慢读退出后退避、补位，慢写收到超时后仍占用执行位，关闭等待到期不提前解锁，实际返回后不清脏且排水完成。无索引路径累计耗尽预算后未发起条件写。真实 Redis 与 Mongo 验证已落盘的迟到结果保留 Dirty、记录锁释放，下一轮重读基线并清脏。
- 首轮 `-race` 发现测试读取锁替身字段与下一次取锁写入竞争。改用固定锁期推进虚拟时间，两项虚拟时间测试 `-race -count=10` 通过。最终定向普通和 `-race` 各通过 116 个顶层用例（tests 108、storage/runtime 6、storage/task/redis 2），无用例跳过。另跑[真实 Mongo 传输探针](../storage/mongo/mongodriver/late_write_integration_test.go)的 4 个 Fusion 子场景，两种模式均通过。未重跑 600 秒联验或压测。

#### 第 4 项 · 共用退避计算与持久化入口说明（2026-12-15）

- [发布器](../storage/fusion/dispatcher.go)与[调度器](../storage/fusion/scheduler.go)分别持有[退避参数](../storage/fusion/backoff.go)，共用参数归一化和延迟计算。发布器按本地连续失败轮数等待，索引模式的新提示不能打断退避。调度器按租约尝试次数安排重试，保留原有失租处理。两者的计数、唤醒和排水逻辑未合并。
- [边界测试](../storage/fusion/backoff_test.go)先复现两处实现在极大时长下叠加正抖动会溢出并退回 1 纳秒。现先比较上限余量再相加。默认 60 秒上限不受该溢出影响。同步[持久化入口](../runtime/persist.go)与 [API 说明](api-reference.md#fusion-流程)，区分事务私有根同步提交 Fusion、独占宿主显式缓存后登记 WriteBack 和独立对象直接保存。
- 本机数据 Redis、独立 Save Redis 与 Mongo 定向普通和 `-race` 各通过 132 个顶层用例（tests 114、storage/runtime 8、internal/framework 5、storage/fusion 3、storage/task/redis 2），无用例跳过。退避边界、[索引发布唤醒](../tests/fusion_delay_dispatcher_test.go)、有界发布、调度补位和排水等 6 项另以 `-race -count=10` 通过。未重跑 600 秒联验或压测。

<a id="fusion-dispatcher-window"></a>
#### 第 4 项补充 · 索引式发布器短时重投（2026-12-15）

- [已确认方案](fusion-dispatcher-retry-plan.md)允许窗口外的遗漏晚些回写。索引发布器负责短暂断连，长期补漏交给现有 Recovery。健康排队不计时，每条提示从首次经历失败轮次起最多再等 30 秒。单次请求期限上限 3 秒，退避间隔上限 8 秒，真正失败的代次仅在原到期前重投。保留无索引完整发布和消费者退避。新增[超窗计数](api-reference.md#fusion-save-metrics)，不改告警规则或 Mongo 领取速率。
- [虚拟时间复现](../tests/fusion_delay_dispatcher_test.go)中，改造前第 31 秒请求数从 5 增至 6。改造后单条快速失败最后一次发生在第 23 秒，再推进 3 小时无新增请求。第 5 秒恢复时第 7 秒登记，原 600 秒排期不变。另覆盖受阻批次、在途重入、截止时间、正常排队和排水。
- [真实 Redis 与 Mongo](../tests/fusion_indexed_test.go)验证首投未送达后短时重投保留 `busy → pending`，应答丢失后排水不覆盖消费者的退避。独立 Save 断供时，提示到期退出后 Dirty 仍在。宽限期前 1 毫秒没有候选，推进测试记录时间和游标后由另一运行时补登、回写 Mongo 并清脏。
- 普通及 `-race` 各通过 186 个顶层用例（tests 167、storage/runtime 8、internal/framework 5、storage/fusion 3、storage/task/redis 2、metrics 1）。限定单机 Redis、独立 Save 和 Mongo，显式排除原生分槽专项 `TestFusionCommitClusterSlots`，选中范围内无跳过。8 个发布、代次和排水用例另以 `-race -count=10` 通过。未运行 600 秒集群联验、扩容实测或压测，不据此推断恢复峰值。

<a id="st11-e-offline"></a>
#### 第 5 项 · txe2e 验收断言（2026-12-15，离线通过）

- [跨 Game 用例](../../txe2e/tests/test_combined_services.py)按原始排期检查每次到期前完成的 Mongo 读数，至少一次查询完整落在到期前最后 10 秒内且等于交接基线。跨过到期点的查询不参与前后判定，到期后重新查询终态。[两个 Game 的直接取证](../../txe2e/tools/fusion.py)均要求发布超窗计数为零。
- [监控编排](../../txe2e/tools/fusion_monitor.py)按真实抓取时间复原快照。两台 Game 停机后，验证采集器在线、队列三项读数撤下，连续至少 90 秒内最后成功时间与撤下前最后一份完整快照相同。允许结算与 Redis 退出之间仍有成功采集。
- [离线反例](../../txe2e/tests/test_fusion_monitor.py)先复现 5 项断言缺口。修正后定向 14 项通过，全量离线 144 项及 19 个子测试通过。27 项系统用例只检查收集。未重跑集群或压测，未修改 ST11-B/C 的制品与证据。新增断言的实机验证需使用包含超窗指标的新普通制品。

**收口结论。** tx 已通过针对性普通及 `-race` 回归，txe2e 已通过验收脚本离线验证。第 5 项未改变运行时回写时序。腾讯云代理、存量对账、在线迁槽与物理分片负载另列待验。回到[可观测性主线](#observability)，M5-C 继续暂缓。

### 验收分层

- **框架与生成器**先做目标包普通及 `-race` 回归，复用[多锁和回滚](procedure-locks.md)、[实体访问](entity-access-acceptance.md)、[缓存管理](entity-cache-management-acceptance.md)的有效断言。新增行为先写失败用例。用调用计数核对普通命中不取记录锁、同域多根一次脚本提交，另计读取、脚本装载与重定向。
- **存储集成**复用[回写时序](../tests/fusion_task_handler_test.go)、[外部存储专项](../tests/storage_backend_integration_test.go)与 [Mongo 迟到写入探针](../storage/mongo/mongodriver/late_write_integration_test.go)。单机 Redis 验证脚本和任务，实际分槽环境验证路由、迁移与跨槽拒绝，Mongo 读回验证持久化。正常退出、异常终止、请求迟到、应答丢失分别取证。
- **应用交付**由 txgame 提供普通包，txe2e 复用[现有制品用例](txe2e-plan.md#系统编排迁移验收表)。按工程提交、包摘要、拓扑、依赖及故障点记录结果。原构建的正常重启、600 秒回写或 Go 专项不能代替新构建的故障验证。未跑项单列，不据此推算吞吐或生产容灾能力。

<a id="observability"></a>
## 生产可观测性 M0～M6

2026-12-15 · **M0 静态评审及 [M1 邮箱](#m1-mailbox)、[M2 Mesh 一元 RPC](#m2-mesh)、[M3 Actor 分派](#m3-actor)、[M4 Trace](#m4-trace)、[M5-A 指标收敛](#m5-a) 本地回归完成，[M5-B 看板与告警](#m5-b) 离线验证与本机真实业务联调完成，[M6 本机开销对照](#m6)收口。** 评审基线为 tx `3af8ce3`、txgen `a32aa62`、txgame `6e6a252` 和 Due v2.6.8 集成分支 `a55dceb0`。[Fusion 复核](#m5-b-fusion)与 [M5-D 评估](#m5-d)已有记录，尚未接入云端。

先按接口找出长尾，再定位慢请求的时间花在 RPC 等待、Actor 调度还是业务执行。应用负责生产与暴露标准数据，业务 Handler 无需感知监控。生产环境优先托管采集、存储、分析、看板和告警，由运维配置目标发现、网络权限、保留期、费用和告警规则。

<a id="fusion-publish-alert"></a>
**Fusion 发布失败告警（原 ST11-E 第 3 项，[应用侧已复核](#m5-b-fusion)）。** tx 记录自身的发布结果、待发布数量、回写和 Dirty 补漏状态，保留结构化错误日志。发布失败只能说明该实例向 Save 登记任务的调用返回错误。外部服务存活检查、告警阈值、通知与值班升级由部署侧负责。集群启动、发布退避、补漏和排水不依赖监控平台或通知结果。

[txgame 研发规则](../../txgame/monitoring/README.md#告警边界)保留每 30 秒评估、回看 1 分钟、持续 5 分钟的条件。只有同实例连续观测到发布失败增量才告警。[短时重投](#fusion-dispatcher-window)结束后没有新工作时，即使 Save 仍不可用，错误计数也会停止增长。排查时对照待发、失败、拒收、超窗与 Dirty 补漏。无需为延续告警而延长重试。

**运行环境与观测配置独立。** 同一服务程序可在 `debug`、`test`、`release` 不配置观测后端时启动。三套 YAML 都不要求云地址或密钥，不增加环境模式开关。按[进程启动方式](../../txgame/docs/design.md#observability)分别启用指标和 Trace。跨环境保留同一业务入口、协议和关闭语义。

| 批次 | 工作 | 通过条件 |
| --- | --- | --- |
| M0 | [现状与 RPC 选型](#m0-rpc)、[三条投递路径](#m0-actor)、[生成职责](#m0-codegen) | 明确观测起止点、失败语义、所有者和限制。每项说明本地可验证内容及外部依赖 |
| M1 | [Prometheus 邮箱快照和计时开关](#m1-mailbox) | [M7-C4](#m7-c4) 后抓取只读目录长度和启用的预算，来源缺失可辨认，关闭时跳过观测计时。txe2e 直读 Gate 本轮端口，保留 SID 证据 |
| M2 | [共享 Due Mesh 一元 RPC](#m2-mesh) | 可单独停用。两端在本地按接口查看次数、状态与耗时分布，验证方法名、异常和合进程注册，记录依赖、制品与分配增量 |
| M3 | [Actor 生命周期、协议调用与长尾](#m3-actor) | 三条路径区分投递等待、Handler 执行和响应提交。可独立关闭，保留直接取证。业务签名、线上协议、取消与排水语义不变 |
| M4 | [入口抽样与 OTLP 异步导出](#m4-trace) | 无接收地址时关闭。用本机接收端核对 HTTP、Mesh、Actor 传播与断点。有界队列满载或导出超时允许丢弃，不阻塞业务排水 |
| M5 | [按消费需求收敛指标与抽样归因](#m5) | 先核对常驻成本，再按看板、告警缺口补齐。云端能力独立验证 |
| [M6](#m6) | 同构建、同拓扑、同负载对照最小取证、指标开启、指标加抽样 | [九轮实测](observability-overhead-plan.md#m6b-formal)、[分配归因](observability-overhead-plan.md#m6c)、[接入评估](observability-overhead-plan.md#m6d)、[前置抽样隔离对照](observability-overhead-plan.md#m6e1)、[链路契约验证](observability-overhead-plan.md#m6e2)、[真实业务隔离对照](observability-overhead-plan.md#m6e3)、[房间查询分配归因](observability-overhead-plan.md#m6e4)、[Gate 抽样评估](observability-overhead-plan.md#m6e5)和[正式接入](observability-overhead-plan.md#m6e6)完成。[新制品九轮复验](observability-overhead-plan.md#m6f)分配达标。[稳定性分析](observability-overhead-plan.md#m6g)完成，本机收口。[CPU 与 P99 转云端容量测试](observability-overhead-plan.md#m6-close) |

```text
指标    应用 /metrics ← IDE 手动抓取、txe2e 直读或 Prometheus 采集
链路    应用抽样 → 有界批量导出 OTLP → 本地接收端或托管 APM
云平台  主机 CPU、内存、磁盘、带宽、包量、传输层连接 → 基础监控
```

以 [CVM 自定义采集](https://cloud.tencent.com/document/product/1416/111630)和 [Go APM 接入](https://cloud.tencent.com/document/product/248/87124)为部署参考。通用 TCP、WS、KCP 流量统计后置，主机连接数不能代替已认证玩家数、SID 恢复或对局 RTT。OBI、Collector、Alloy 按需评估，避免重复采集。[Due PR #89](https://github.com/dobyte/due/pull/89)只参考模块开关和周期读取思路，不合入、不扩展 fork。

[clusterctl](../../txgame/cmd/clusterctl/clusterctl.py) 启动、重启、检查候选 Game 及 [txe2e 跨机监管](../../txe2e/bench/worker.py)启动子进程时，均隔离宿主的 `TX_METRICS_*`、`OTEL_*`。托管环境显式分配回环端口，按[邮箱与预算来源](../../txe2e/tools/lobby.py)判定取证是否有效。IDE 和 external 目标继续由进程持有者决定开关。

2026-12-13 隔离回归通过。[本机服务环境](../../txgame/cmd/test_cluster_evidence.py)随 txgame 命令测试通过 24 项，[跨机子进程](../../txe2e/tests/test_bench_remote.py)随 txe2e 离线回归通过 130 项及 19 个子测试，未选取 26 项系统验收。Go 普通与 `-race` 均覆盖三套配置构建、启动开关、本机指标和 OTLP 接收。临时 zipapp 使用打包后的 test 资产和进程替身核对 Gate 重启地址、Login 及候选 Game 的环境。用实际 Go 指标处理器和模拟邮箱来源验证 txe2e 可区分积压、清零和来源注销。未启动真实集群、接入云端或压测。

<a id="m0-rpc"></a>
### M0 · 现状与 RPC 选型

| 当前入口 | 现状和消费方 | 约束与后续验证 |
| --- | --- | --- |
| [tx/metrics](../metrics/metrics.go) 与 [服务入口](../../txgame/server/cmd/server/main.go) | 独立注册表提供 Go、进程、SID 及可选 Mesh 和 Actor 指标。`TX_METRICS_LISTEN` 控制专用端口，嵌入方也可挂载 `Handler()` | 区分记录和暴露。不能仅凭端口为空关闭所有记录 |
| [单会话发布](../modules/msgq/mailbox.go)、[角色广播](../modules/msgq/role_mailbox.go) | 预绑定固定标签。成功计数按实际入队条数，耗时按发布调用，可在读钟前关闭 | 保留部分成功与错误并存、回收独立计数，开关不影响容量、过期或 Ack |
| [邮箱来源](../modules/msgq/service/service.go) 与 [采集器](../metrics/metrics.go) | 同一代登记分别读取 `SessionCount` 和启用的 `ReplayBudgetUsed` | 回调缺失时来源标记和值均为零。`BacklogSnapshot` 仅供显式取证 |
| [直接取证](../../txe2e/tools/lobby.py)与[逐 Gate 窗口](../../txe2e/bench/coordinator.py) | txe2e 校验稳定期 SID 规模、计费、发布、错误与回收，缺项或重复须失败 | 新制品验证来源有效后再认零。周期抓取不能证明最终 Ack 或实际裁剪。external 不接管宿主，保留原构建证据 |
| [本机 pprof](../../txgame/server/cmd/server/profile_txbench.go)与[额外下行](../../txgame/server/services/game/handler/role_system_ping_txbench.go) | 诊断构建按需开启，普通制品不启用这两个诊断入口 | [旁路压测](txe2e-plan.md#bench)仍由 txe2e 编排，txbench 发流与汇总，专属逻辑不进入 tx 或 Due |

**M2 采用 Prometheus Provider。** 复用现有注册表和生成接口的方法名。两种候选均为 Apache-2.0，下表记录选型依据。

| 候选 | 适配性 | 待验证项 |
| --- | --- | --- |
| [go-grpc-middleware/providers/prometheus](https://pkg.go.dev/github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus) v1.1.1 | [模块](https://raw.githubusercontent.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus/v1.1.1/providers/prometheus/go.mod)声明 Go 1.23，引入 middleware/v2，复用现有 client_golang。直接按服务与方法统计，显式开启两端直方图 | [Reporter](https://raw.githubusercontent.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus/v1.1.1/providers/prometheus/reporter.go) 逐次查标签向量，有读锁与分配风险。比较未挂载、仅计数、开启直方图的成本，不套用到 Actor 热路径 |
| [grpc-go 原生 OTel Metrics](https://grpc.io/docs/guides/opentelemetry-metrics/) | 随现有 grpc-go v1.83.1 提供，区分逻辑调用与传输尝试。需要 MeterProvider 和读取或导出链路 | [客户端](https://github.com/grpc/grpc-go/blob/v1.83.1/stats/opentelemetry/client_metrics.go)缺少 `grpc.StaticMethod()` 时记录 `other`。[现有生成调用](../../txgen/gen/templates/protocol.go.tmpl)未传该选项，且 `grpc.target` 含动态目标。切换前须验证方法标记和目标维度过滤 |

1. 在 [共享 Mesh](../modules/cluster/resources.go) 通过 [Due 公开选项](../../due-for-tx/transport/grpc/options.go) `WithServerOptions`、`WithClientDialOptions` 统一装配。每进程一组采集器供组合服务复用，由 tx 提供受控注册入口。停用时省略拦截器，不改默认全局注册表。若引入争用或成本超预算，暂停推广，对照 OTel 后择一。M4 不重复上报 RPC 指标。
2. 只统计经过该 Transporter 的一元 Mesh Call。客户端从进入拦截器到调用返回，不含前置定位、获取客户端及业务请求 BON 编码。服务端从进入拦截器到服务方法返回，含 Prepare 和等待 Actor 结果。两端时间重叠。[Node Linker 与 Mesh 分开启动](../../due-for-tx/cluster/node/node.go)，Gate 转发、普通 Tell、KCP 和独立控制 RPC 不自动纳入。
3. 用 `/game.Role/Ping` 与 `/pvp.Fightroom/Enter` 验证方法名。完成计数按 gRPC 状态分组，耗时直方图汇总各状态。业务拒绝由应用按明确错误契约判定。[Due 先登记恢复拦截器](../../due-for-tx/transport/grpc/internal/server/server.go)，直接追加链式统计可能漏记 panic。服务端用唯一的 `grpc.UnaryInterceptor` 在恢复链外记录返回的 Internal。该恢复链不跨越 Actor 协程。

<a id="m0-actor"></a>
### M0 · Actor 三条投递路径

以下记录 M0 当时的投递与计时路径。旧调度器可在 `due-for-tx` 历史版本 `22848dc2` 的 `cluster/node/scheduler.go` 中查阅。调度与调用关联的演进见 [Actor 重构记录](adr/0003-actor-runtime.md#removal)，现行链路见[投递与调用](design.md#actor-delivery)。

```text
大厅 WS    Gate → Node 路由 → Context.Next → 调度与绑定查找 → Actor.Next
内部 Call  Mesh → 生成 Service → Prepare → Calls.Do → Actor.Deliver → Actor.Next
战斗 KCP   Pvp 预检与 Prepare → 生成分派 → Calls.Do → Actor.Deliver → Actor.Next

目标 Actor 原生邮箱 → 大厅直接进入 invoke，另两条经 Calls.Handle 关联后进入 invoke
                    → 来源检查 → 解码 → Handler → 按需编码 → 各自响应出口
```

| 用例 | 投递等待起止点 | 完成边界 |
| --- | --- | --- |
| [大厅 Bag_Claim](../../txgame/server/gen/cmd/role_handler.go) | 可信来源建立后、`c.Next()` 前 → Actor 开始本次分派。随原生 Context 传递本机时间，包含当时的调度与绑定查找 | Next 成功只说明投递成功。处理结果与 `c.Response` 或失败通知分开，不能推断玩家收到或 Ack |
| [内部 Fightroom.Enter](../../txgame/server/gen/cmd/fightroom_handler.go) | Prepare 后，`Calls.Do` 发起投递前 → `Calls.Handle` 匹配有效等待并准备执行。复用 pending，不建第二份关联表 | 包含 `Actor.Deliver` 的本地封装与投递，排除定位、网络和 Prepare。调用方取消与已开始 Handler 的完成分别记账，不重投 |
| [直连 PVP_Input / PVP_Probe](../../txgame/server/services/pvp/battle.go) | 房间预检和 Prepare 后，复用 Do → Handle 边界。保留 `client` 来源、凭据及代次校验 | Input 成功无逐条响应，封帧另有时序。Probe 沿原 Peer 和网络 Seq 返回，保留[校时起点](../../txgame/server/services/pvp/handler/battle.go)，不经过 Gate 或 SID |

统一称为**投递至执行等待**，无法精确分离原生邮箱驻留时间。使用同进程单调时钟。投递失败或取消后未开始不产生执行样本，不用零耗时填补。已开始的 Handler 按实际返回计一次，迟到或重复回包不追加样本、不改写调用方超时。内部 Tell 走 Node 路由与 `Entities.Dispatch`，local Post 只投当前激活。两者保留单向语义，无可靠起点时只统计实际执行，不增加等待、确认或重投。

**协议长尾单独计时。** 大厅从目标 Node 收到已登记路由到本次生成调用返回，KCP 从 `receiveBattle` 进入到 `dispatchBattle` 返回。两者均把响应提交单列，按通道分组，不能当作客户端 RTT。只在能观察到起止点时记录一次，KCP 预检失败与已进入 Actor 的结果分开。大厅成功投递后不能在 `Next` 返回处结束计时，也不为未执行的消息建立等待表。

<a id="m0-codegen"></a>
### M0 · 生成职责与首批验收

```text
txgen/
  gen/templates/protocol.go.tmpl       生成静态身份和投递、执行边界
tx/
  metrics/                             管理注册、开关及固定维度的记录逻辑
  modules/actor/call/                  复用来源、等待关联和取消语义
  modules/actor/lifecycle/             统计通信 Actor 激活与移除
txgame/
  server/internal/cluster/             装配共享 RPC 组件
  server/services/pvp/                 记录 KCP 接入与原连接响应边界
  server/gen/cmd/                      由模板再生成，业务 Handler 无需埋点
```

- [模板](../../txgen/gen/templates/protocol.go.tmpl)复用接口、方法、协议声明与[可信来源](../modules/actor/call/source.go)。同一方法有多个入口时，只在共用的 `invoke` 内对 `handler.Method(...)` 的实际返回计数一次。同步执行看抽样子 Span，Tell 和 local 使用执行直方图。来源与通道分开，WS 和 KCP 均为 `client`，由可信接入区分通道。沿用 Gate 选择范围与直连私有路由，不新增注解、线上字段、反射扫描或客户端依赖，生成代码不管理 SDK。
- 按静态声明预绑定并复用指标，禁止按每个 Actor 实例注册。来源拒绝、解码失败不计 Handler 执行，编码或发送失败不回写 Handler 结果。Handler 本体含同步等待下游的时间，不推断异步任务、落库或客户端消费完成。
- [通信生命周期](../modules/actor/lifecycle/entities.go)只在成功绑定并登记激活、实际移除该代激活时计数，不能据此推断业务房间数量。进程身份由采集目标提供，合进程按逻辑服务和 Actor 类型区分。禁止 UID、SID、CID、RoomID、动态 NID、请求 ID、错误文本和未知路由原值进入指标标签。
- 次数与失败分类用 Counter，当前量用 Gauge，耗时用固定桶 Histogram。先核对每方法的序列预算和桶精度，再按相同边界合并桶计算 P50/P90/P95/P99，保留样本数。禁止跨实例平均分位数或相减推导分段耗时。单次请求归因使用抽样 Trace。热路径不新增全局串行点、争用锁、逐消息编码、同步日志或网络 I/O。

<a id="m1-mailbox"></a>
### M1 · SID 邮箱采集与直接取证

以下为 M1 原构建记录。当前常规采集和跨仓验收以 [M7-C4 方案 D](#m7-c4) 为准。

- [指标契约](api-reference.md#消息链路指标)保留独立注册表、原 Gauge、计数器、直方图桶和固定标签。单次 HTTP 抓取的快照回调从 3 次降为 1 次。库默认计时，txgame 默认随监听启用并允许单独关闭。关闭时跳过耗时观测，业务时钟与计数不变。
- [采集器](../metrics/metrics_test.go)、[邮箱服务](../modules/msgq/service/service_test.go)和[启动参数](../../txgame/server/cmd/server/options_test.go)通过针对性普通与 race 回归。覆盖并发抓取换代、空邮箱与注销、部分成功、计时开关和 Ack 裁剪。未配置真实 Redis，4 项外部依赖测试跳过。
- [txe2e](../../txe2e/tests/test_bench.py) 普通取证与托管取证要求两项来源有效，[txclient 单次诊断](../../txclient/src/cli/due-smoke.ts)只校验所读取的邮箱来源。离线回归和 TS 类型检查通过。用内存存储和真实 Go 邮箱将 Handler 输出交给 Python 解析，确认保留 1 个 SID 时 2 条消息、5 字节正文、133 计费字节在确认后清零，注销后拒绝取证。
- 以上为本地功能验证。新一轮直接取证需重新交付带来源标记的服务包，原构建记录保留。本轮未启动集群、未压测，回调次数不折算为 CPU 或长尾收益。

<a id="m2-mesh"></a>
### M2 · 共享 Due Mesh 一元 RPC（历史阶段）

- [注册入口](../metrics/unary.go)按进程复用客户端、服务端采集器。[txgame 装配](../../txgame/docs/design.md#unary-metrics)默认随 `TX_METRICS_LISTEN` 启用，当前使用 `--metrics-unary=false` 省略拦截器，见 [GD5-E](#gd5-e)。沿用[现有采集端口和接口标签](api-reference.md#unary-rpc)，不改 Due、生成协议或业务 Handler。
- [注册与计数](../metrics/unary_test.go)和[正式业务调用](../../txgame/server/services/tests/gamecluster/internal_rpc_business_test.go)验证组合装配，Ping、Enter 在两端各增加一次发起、OK 完成和耗时样本。[异常路径](../../txgame/server/services/tests/gamecluster/unary_metrics_test.go)验证拒绝、超时和恢复后的 Internal。已过期请求在定位前返回时两端均无增量，直接进入 Mesh 时只增加客户端统计。排队取消仍不执行被取消的 Handler，停用时原调用成功且指标不增长。
- 2026-12-13 本地普通和 race 各通过 64 项，无跳过。范围为 tx 的 `./metrics`、txgame/server 的 `./cmd/server ./internal/config ./internal/cluster ./internal/app` 及 [duegame 六项定向回归](../../txgame/server/services/tests/gamecluster/README.md#unary-metrics)。复用本机隔离依赖，未重跑制品验收。
- 新增 `providers/prometheus v1.1.1` 和间接依赖 `go-grpc-middleware/v2 v2.3.3`，保持原 grpc-go 和 client_golang 版本。Darwin/amd64 本地 `go build -trimpath -buildvcs=false ./cmd/server` 对比 M1，文件从 66,413,368 增至 66,633,056 字节，增加 219,688 字节（约 0.33%）。
- 临时内存夹具对同一成功方法预热后执行 `testing.AllocsPerRun(20, ...)`，空调用、仅计数、计数加直方图分别为每次客户端 0、2、2 次分配，服务端 0、2、2 次。仅计数只用于对照。该结果不含网络、业务和抓取，未验证并发锁竞争、CPU、吞吐或 P99 影响，保留 M6 对照。

<a id="m3-actor"></a>
### M3 · Actor 三路分派与生命周期

以下保留 M3 原构建的序列和分配基线。当前分布与计数见 [M5-A](#m5-a) 和[指标契约](api-reference.md#actor-metrics)。

- [静态方法身份](../../txgen/gen/templates/protocol.go.tmpl)按实际使用通道首次绑定，当时四类直方图与失败计数复用进程注册表。每个方法与通道组合使用 22 个有限桶，含 `+Inf`、总和和计数时每个直方图 25 条序列。加上 7 个失败阶段，外部通道共 107 条，Mesh 82 条，Tell 和 local 各 32 条。每个服务与 Actor 类型另有 3 条生命周期序列。以上按经典直方图推算，不含采集端附加序列。
- [生成分派夹具](../../txgen/tests/testdata/native/client_dispatch.go.txt)用阻塞的 Play 和后到的 Hidden 分别核对执行和等待时间，覆盖解码拒绝、排队取消和单向调用。[取消与迟到结果](../modules/actor/call/call_test.go)、[原响应错误](../modules/actor/call/source_test.go)和[三路正式入口](../../txgame/server/services/tests/gamecluster/README.md#actor-metrics)核对原路提交、不重投、旧代次隔离及关闭排水。
- 2026-12-13 本机普通和 `-race` 各通过 85 个顶层用例。tx 14 个，覆盖 metrics、actor/call 与 TestServiceNodesFormalRPC。txgen 37 个，覆盖协议生成、来源和原生分派。txgame 34 个，覆盖服务开关、routing、duegame 和 pvp。两轮生成对照 txgen 夹具、txgame 服务端、txclient 和 txbot 共 272 个文件，路径及 SHA-256 一致，两个客户端协议目录无变更。
- [预热后的四段记录](../metrics/actor_test.go)每次 0 次分配。临时内存夹具用 `testing.AllocsPerRun(20, ...)` 对照关闭与开启观测，大厅来源、分派及单向返回从 1 增至 2 次分配，新增一次时间值装箱。使用原 pending 的 Mesh 和 KCP 投递夹具均为 6 → 6 次，pending 仍新增时间和句柄字段。该对照不含网络、业务或抓取，不代表每次分配的字节数。并发争用、CPU、吞吐和分位数影响留待 M6，未执行压测或整套集群验收。

<a id="m4-trace"></a>
### M4 · 入口抽样与 OTLP 异步导出

- [txgame 进程装配](../../txgame/docs/design.md#trace)持有 OpenTelemetry SDK、`otelhttp`、`otelgrpc` 和 OTLP/HTTP 导出器。仅在配置 `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` 时启用，根默认抽样 1%。公网忽略外部采样决定，内部 Mesh 传递 W3C Trace Context。沿用 M2、M3 的 Prometheus 统计。
- [tx](api-reference.md#trace) 只接入 Trace API。[生成分派](../../txgen/gen/templates/protocol.go.tmpl)在鉴权及解码通过后传递父上下文，已采样请求记录 Handler 调用。未采样决定继续传播，保留原响应、取消和排水语义。
- [正式入口与同步夹具](../../txgame/server/services/tests/gamecluster/README.md#trace)分别核对目标 Node 收到 Gate 上行 → Role actor → Mesh 两端 → Room actor、KCP → Room actor，以及同次 HTTP → Mesh → Actor。实际 Login 签票与随后新建的 WS 无共同载体。普通 Tell、local Post、SID 回放、Ack 与后续封帧广播不跨投递拼接。Trace 只解释被采样且成功送达的请求。
- [本机导出回归](../../txgame/server/internal/telemetry/trace_test.go)解码 OTLP Protobuf，核对根采样 0 和 1、属性过滤、满队列丢弃和接收端超时。每进程队列 2048，单批最多 256，导出超时 2 秒。业务排水后独立等待最多 1 秒，允许丢失尾部 Span。满队列用单条队列和受控阻塞导出器复现。
- 2026-12-13 本机普通与 `-race` 各通过 138 个顶层用例（tx 14、txgen 38、txgame 86）。两轮均跳过需显式启用的 Mongo 并发发号专项 `TestMongoBusinessSegmentsAcrossAllocators`。两次生成对照 272 个文件的路径和 SHA-256，客户端协议目录无变更。未接入云端，未验证负载下的开销或采样完整率。

<a id="m5"></a>
### M5 · 按看板需求分配观测成本

遵循[监控分工与新增原则](design.md#日志指标与诊断)，各批单独验收。

| 批次 | 范围 | 验收边界 |
| --- | --- | --- |
| M5-A | 外部协议按方法保留长尾，投递等待按 Actor 类型与通道、响应提交按外部通道汇总。Mesh 复用 M2，Tell 和 local 保留执行分布。细分时间复用 M4 抽样链 | 核对真实暴露序列、预热后分配、有效计数与失败阶段、激活和移除、生成一致性、Trace 单独启用与导出过滤、取消排水。普通及 race 回归 |
| M5-B | [看板与告警查询](#m5-b) | 集群健康、RPC 和 Gate/KCP 慢接口 Top 10、Actor 和 SID。区分零值、来源缺失和抓取失败。Docker 监控环境独立交付，离线装配与真实业务联调分别取证 |
| M5-C | 其他范围暂缓。Fusion 进程内统计、共享队列与仪表盘见 [ST10-D](#st10-d)、[ST10-E](#st10-e)、[ST10-F](#st10-f) | 当前不加 Procedure 埋点。复评时先核对已有 Save 和 Dirty 指标，再按实际需求评估显式缓存和可靠任务的观测缺口 |
| [M5-D](#m5-d) | 独立验证外部能力，方案已评估，云端待验 | 核对腾讯云托管采集、查询、链路与展示，另验 OBI 和 Native Histogram 兼容性。保留本地经典直方图和直接取证 |

<a id="m5-a"></a>
### M5-A · Actor 常驻指标与抽样明细

- 保留按协议和通道的外部耗时，Mesh 接口长尾复用 M2。按方法保留 Handler 实际返回、响应提交和七阶段失败次数。Tell 和 local 没有可靠的跨投递父链，沿用方法执行分布及其 `_count`。激活、移除和当前存活值继续独立统计。
- [生成分派](../../txgen/docs/design.md#服务端-actor-分派观测)复用 Handler 子 Span。[可信入口](../modules/actor/call/observe.go)只对抽样请求附加投递等待及外部提交耗时。[Mesh 结果交接](../modules/actor/call/call.go)在接收方记录本机发送到唤醒接收的时间，避免 RPC 已返回后再写 Span。字段和查询见[指标与 Trace 契约](api-reference.md#actor-metrics)。
- 2026-12-13 本机用同一临时夹具读取 [Game](../../txgame/server/services/game/binding.go)、[Pvp](../../txgame/server/services/pvp/binding.go) 的开放路由与[生成声明](../../txgame/server/gen/cmd)，在一个进程绑定所有 52 个方法与通道组合（Gate 19、KCP 8、Mesh 24、Tell 1）和 7 类生命周期。改前、改后分别抓取 `metrics.Handler()`，只计 `tx_actor_*` 样本行。每个经典直方图含 22 个有限桶、`+Inf`、总和及计数。实际部署按进程及已用通道暴露，未计实例副本或采集器附加序列。

| 暴露项 | M4 组数 → M5-A 组数 | M4 序列 → M5-A 序列 |
| --- | --- | --- |
| 外部协议分布 | 27 → 27 | 675 → 675 |
| 投递等待分布 | 51 → 10 | 1,275 → 250 |
| Handler 执行分布 | 52 → 1 | 1,300 → 25 |
| 本地提交分布 | 51 → 3 | 1,275 → 75 |
| 同步返回、提交独立计数 | 0 → 各 51 | 0 → 102 |
| 失败及生命周期 | 52 × 7 及 7 × 3，不变 | 385 → 385 |
| 合计 | 181 → 41 个直方图 | **4,910 → 1,512，减少 69.2%** |

**热路径分配。** Darwin/amd64，Go 1.27.0。使用本轮修改前的源码快照与当前代码分别执行临时内存夹具，预热后用 `testing.AllocsPerRun(20, ...)` 对照。[六通道记录专项](../metrics/actor_test.go)验证预绑定后仅记录指标均为 0 次分配。下表按每次调用计，各组夹具覆盖范围不同，只在同一夹具、同一通道内比较改前和改后。

| 夹具 | Gate | Mesh | KCP |
| --- | --- | --- | --- |
| 未启用 Trace 的来源与交接，指标关闭 / 开启 | 单向 1 / 2，带响应 2 / 3 | 6 / 6 | 6 / 6 |
| 启用指标与 SDK，未抽中，改前 → 改后 | 11 → 11 | 12 → 12 | 12 → 12 |
| 启用指标与 SDK，抽中，改前 → 改后 | 14 → 18 | 15 → 19 | 15 → 19 |

首行改前改后一致。后两行包含入口和 Handler 子 Span 接线，使用 SDK 的 NeverSample 与 AlwaysSample，不接导出器。抽中的双阶段样本新增 4 次分配。以上均未包含真实网络、业务、抓取或云端导出，不能推算负载下的 CPU、锁竞争或 P99，保留 M6 对照。

**本地回归。** 普通与 `-race` 各通过 139 个顶层用例（tx 15、txgen 38、txgame 86），两轮各跳过需显式启用的 Mongo 并发发号专项。覆盖[生成夹具](../../txgen/tests/testdata/native/client_dispatch.go.txt)的同邮箱阻塞、来源和解码拒绝，[正式三路入口](../../txgame/server/services/tests/gamecluster/README.md#actor-metrics)的按方法计数、失败归类、取消、关闭排水、激活与移除，以及[抽样链与本机 OTLP 解码](../../txgame/server/services/tests/gamecluster/README.md#trace)。两次生成核对 272 个文件的路径与 SHA-256 一致。相对本轮前仅更新 3 个 txgen 夹具和 7 个 txgame 服务端 Handler，txclient 与 txbot 生成目录不变。未进行云端接入、整套制品验收或压测。

<a id="m5-b"></a>
### M5-B · 应用看板与告警

- txgame 交付[仪表盘、查询和规则](../../txgame/monitoring/README.md)。仅使用现有指标和采集目标标签。RPC 两端、Gate 和 KCP 分别按 5m 样本 ≥ 1000 筛选后取即时 P99 Top 10。按 1m 查速率，按 30m 查低频协议与超桶次数。Actor 聚合和抽样 Trace 承接归因，SID 读数独立核对邮箱与预算来源。
- 2026-12-13 在 txgame 执行 [`python3 monitoring/tests/verify.py --docker`](../../txgame/monitoring/tests/verify.py)。断网的 promtool 3.5.0 通过采集配置、8 条基础规则、3 条部署策略示例及 59 条面板查询的离线验证。覆盖低样本不占榜、分位门槛、跨实例聚合、告警持续时间、有效零值及来源失效。策略示例仅用于验证阈值契约，投产前按实际预算校准。
- 临时 Grafana 11.6.0 断网导入 [application.json](../../txgame/monitoring/docker/grafana/application.json)，按 UID 回读 47 个数据面板和 9 个变量，定义一致。浏览器预览使用模拟样本，预览容器、网络、数据卷和临时文件均已回收。
- 同日交付 [Docker Compose 监控目录](../../txgame/monitoring/docker/compose.yml)。[装配回归](../../txgame/monitoring/tests/verify_compose.py)只复制该目录，在 Mac 上用回环地址的固定指标验证宿主机抓取、Grafana 自动装配和基础规则加载。执行 `down` 后重建容器，Grafana 数据目录标记仍在，按重建前时间戳查回 Prometheus 历史样本。测试项目和卷已回收。
- 同日完成[本机真实业务联调](../../txgame/monitoring/README.md#local-live)。使用上述基线及工作区改动编译 debug 单进程 Login、Gate、Game、Pvp，普通 txbot（`c3078e4`）执行大厅、战斗和短断恢复。Grafana 读到 RPC 两侧各 7 个方法、Gate 8 个协议、KCP 7 个协议及 Actor 生命周期指标。低样本未入 P99 榜。停服、同址重启、再登录时，逻辑 SID 依次为无读数、0、1。
- RPC 两端与 Gate/KCP 分别按行并排展示榜单与样本数。保留数据卷重建监控容器，回查同一业务时点的 59 条查询，结果与布局调整前一致。压测、云端接入与通知送达均不在本轮证据范围。

<a id="m5-b-fusion"></a>
#### M1～M5-B 复核与 Fusion 发布观测（2026-12-15）

- 沿[邮箱来源](../modules/msgq/service/service.go)、[Mesh 拦截器](../modules/cluster/resources.go)、[Actor 指标](../metrics/actor.go)和 [OTLP 导出](../../txgame/server/internal/telemetry/trace.go)核对当前接线。保留 M5-A 的协议分布和按类型、通道汇总的阶段耗时。未新增业务埋点。
- [Fusion 进程指标](../metrics/fusion.go)共 17 个指标族，已登记时 26 条序列。原「发布异常」缺少超窗，新增样本在旧看板提取不到 `82C`。补齐后[面板](../../txgame/monitoring/README.md#fusion-dashboard)直接引用 15 个指标族。`save_claimed_total` 和 `dirty_slots_completed_total` 保留按需查询及 [txe2e 直读](../../txe2e/tools/fusion.py)。独立工具的 4 项共享队列读数另计。
- [promtool 离线验证](../../txgame/monitoring/tests/verify.py)通过 78 条面板查询、15 条默认规则及 3 条策略示例。[告警样本](../../txgame/monitoring/tests/alerts.test.yml)覆盖短暂失败、超窗后无新工作、稀疏失败、指标中断、持续失败和停止增长后的解除。临时 Compose 用模拟端点核对 Grafana 导入、规则加载和持久化，已回收临时项目与卷。
- 定向普通与 `-race` 各通过 32 个顶层用例（tx 20、txgame 12），无跳过。含本机 Redis 重投、etcd 与 Redis 支持的 Mesh、Gate 和 KCP 入口、本机 OTLP 接收端及独立队列采集器。[txe2e Fusion 离线专项](../../txe2e/tests/test_fusion_monitor.py)通过 14 项。未复跑普通制品 600 秒联验、压测或云端告警，既有记录仍对应原构建。

<a id="m5-d"></a>
### M5-D · 腾讯云接入评估（2026-12-15，云端待验）

- [接入方案与分步验收](../../txgame/monitoring/tencent-cloud.md)由 txgame 维护。tx 继续提供标准指标和 Trace API。部署侧管理采集、凭据、开销和告警，业务就绪及排水不等待平台确认。
- **TMP 先行。** 沿用 15 秒抓取、30 秒规则评估与经典直方图。本机 promtool 对照发现，改成每 60 秒抓取会使 1 分钟速率查询缺样，持续发布失败也可能不触发告警。目标实例须核对实际间隔及角色标签。
- **APM 单独验证。** 本机普通与 `-race` 验证当前 Go SDK 能通过 OTLP/HTTP Protobuf 发送模拟 Token、实例名及服务名。直连前核实目标地域的完整 HTTP 地址和鉴权。仅有 gRPC 接入点时评估部署侧 Collector。未修改运行时和业务配置。
- **待验。** 确认隔离资源、网络、权限、费用和回收安排后，再按路径实测。OBI 和原生直方图兼容性尚无实测结论。

<a id="m6"></a>
### M6 · 可观测性开销对照（2026-12-15，本机阶段收口）

- [三组方案与建议预算](observability-overhead-plan.md)复用[大厅托管取证](txe2e-plan.md#bench)。Gate、Game 三组保留相同的资源快照及必要的 SID 取证。基线显式关闭发布计时、Mesh 和 Actor 指标，不开 Trace。指标组增加三项记录与 15 秒抓取。抽样组再增加 1% Trace 和独立回环接收端。
- **M6-A 已完成。** [本机 managed](../../txe2e/bench/README.md#observation)支持显式分组、首尾与周期抓取、诊断回环锁等待、OTLP 父子链清点及九轮离线比较。开销证据单列，保留原有 SID、Ack、供给和回收判定。txgame 命令 25 项通过，诊断入口与遥测包普通及 race 通过。txe2e 离线 162 项与 19 个子测试通过，排除 27 个系统用例。实际 Go 导出器与回环接收端通过单条合成链核对。
- **M6-B 有限接线通过。** [同批诊断制品三轮实测](observability-overhead-plan.md#m6b-wiring)每轮 12,000 次上行、12,000 条下行全部窗内完成。逐轮 SID、Ack、计时开关、资源取证和退出检查通过。C 实收 123 条完整窗内 Ping 父子链。保留[证据摘要](../../txe2e/evidence/m6b-wiring-darwin-amd64.json)。
- **M6-B 正式九轮完成。** 同机同包 100 会话、20/20、120 秒，按 ABC、BCA、CAB 配对。九轮窗内完成上下行各 216 万，C 共收到 7,179 条完整窗内 Ping 链。[正式数据与判定](observability-overhead-plan.md#m6b-formal)按区组计算，未混入接线短轮。B、C 相对 A 的单位分配字节增幅中位数为 3.62%、24.22%。B 在 5% 内，C 三次均超过 10%。CPU 和响应 P99 的 A 极差超过两档容差，均待复核。[九轮证据](../../txe2e/evidence/m6b-formal-darwin-amd64.json)保留所有原值、分母和配对。
- **M6-C 已完成。** [四组基准与两项批量复核](../../txgame/server/services/tests/gamecluster/README.md#ping-trace-alloc)复用生成 Ping 分派及真实 Handler。未抽中比关闭增加 400 B/请求，入口建根 320 B、Handler 恢复上下文 80 B。整批全采样独立接收 81,920 条完整链。分配栈和逃逸分析见[归因结论](observability-overhead-plan.md#m6c)与[证据](../../txgame/docs/acceptance/evidence/m6c-game-ping-darwin-amd64.json)。定向普通、race、无诊断标签测试及 go vet 通过。未重跑集群。
- **M6-D 评估完成。** [接入方案与预算复算](observability-overhead-plan.md#m6d)建议保留 SDK 采样及 Handler 在最新上下文上恢复根 Span 的做法。入口直接复用 SDK 返回值会丢失本次可信来源。即使每请求省去三处合计 224 B 的分配，C 相对 A 仍预计增加 14.06%～14.51%。本次只核对已有证据和调用链。
- **M6-E1 隔离验证完成。** [临时测试接线](../../txgame/server/services/tests/gamecluster/README.md#m6e1)在 Gate 可信入口独立抽样，业务首次取上下文时才创建未采样身份。D 使用 SDK，E 使用轻量非记录 Span。1% 回环导出时，不读取上下文两者均为 1,069 B/请求，读取一次后 D 为 1,274 B、E 为 1,163 B，现状均为 1,418 B。[实测与取舍](observability-overhead-plan.md#m6e1)及[逐轮证据](../../txgame/docs/acceptance/evidence/m6e1-game-ping-darwin-amd64.json)保留适用边界。普通、race 及 go vet 通过。未重跑集群。
- **M6-E2 隔离验证通过。** [复现方法](../../txgame/server/services/tests/gamecluster/README.md#m6e2)沿用 E1 候选，优先验证 E，D 作对照。两者均通过真实业务入房、跨邮箱和回环 gRPC 传播、失败回调及取消后排水。未抽中时核对接收端实际收到的 `traceparent`，用替换父链的[反例](observability-overhead-plan.md#m6e2)验证断链可检出。普通与 race 各三轮、go vet 及无 overlay 定向对照通过。[证据摘要](../../txgame/docs/acceptance/evidence/m6e2-gate-mesh-darwin-amd64.json)保留范围与版本。
- **M6-E3 隔离对照完成。** [真实背包与房间查询](../../txgame/server/services/tests/gamecluster/README.md#m6e3)共 96,000 次，开启组窗内实收 693 条完整链。[四区组配对结果](observability-overhead-plan.md#m6e3)显示 E 相对 D 的分配降幅中位数为 1.57% 和 0.68%，GC 周期数相同，CPU 基线波动。基于 SDK 兼容与维护成本，D 为优先候选，E 保留作隔离对照。普通、race 全采样短轮和 go vet 通过。[逐轮证据](../../txgame/docs/acceptance/evidence/m6e3-business-darwin-amd64.json)保留原始窗口。
- **M6-E4 隔离归因完成。** [房间查询](../../txgame/server/services/tests/gamecluster/README.md#m6e4)固定 D，常规三组共 27,000 次，0% 和 1% 相对关闭分别增加 7,206 和 7,515 B/请求，1% 窗内实收 91 条完整链。另取三组各 1,536 次[分配剖面](../../txgame/docs/acceptance/evidence/m6e4-room-darwin-amd64.json)，0% 增量的 89.5% 落在 gRPC 和 otelgrpc 相关栈。该占比只表示[分配来源](observability-overhead-plan.md#m6e4)。普通、race 短轮及前序契约回归、go vet 通过。
- **M6-E5 接入评估完成。** [分派、抽样与预算复算](observability-overhead-plan.md#m6e5)确认 Ping 未命中时不读取延迟上下文。临时探针在原生邮箱实测 8 次 Ping 创建 0 个身份，随后一次背包查询创建 1 个。固定 TraceID 对照验证 D 与按 ID 抽样可得相反决定，父链继承有效。普通和 race 通过。按 E1 的 349 B/请求节省量回算三组，预计增幅中位数 8.68%，未重跑正式九轮。
- **M6-E6 已正式接入 D。** [Gate 入口](../modules/actor/call/source.go)核验身份后独立随机抽样，未命中时业务首次取上下文才由 [SDK 发号](../../txgame/server/internal/telemetry/sampling.go)。其他根按 ID，Mesh 继承父决定。覆盖指标关闭、并发读取、身份、失败回调、排水与重新装配，普通、race 和 go vet 通过。[同机对照](observability-overhead-plan.md#m6e6)的 1% 实际导出组不读上下文每次节省 349～352 B，读取一次节省 141～144 B。[逐窗证据](../../txgame/docs/acceptance/evidence/m6e6-gate-ping-darwin-amd64.json)和[复现步骤](../../txgame/server/services/tests/gamecluster/README.md#m6e6)保留计量边界。
- **M6-F 新制品九轮复验完成。** [同条件复验](observability-overhead-plan.md#m6f)窗内完成上下行各 216 万，C 实收 7,188 条完整窗内 Ping 链。B、C 相对 A 的单位分配字节增幅中位数为 3.60%、8.71%，三次均在各自 5%、10% 预算内。Trace 相对指标组的额外分配中位数由 M6-B 的 462.82 降至 115.20 B/请求。[九轮证据](../../txe2e/evidence/m6f-formal-darwin-amd64.json)与旧制品分开归档。单位 CPU 和实发响应 P99 的 A 极差均超过两档容差。
- **M6-G 已完成离线分析。** [两批 18 轮复算](observability-overhead-plan.md#m6g)中，六组同配置单位 CPU 极差为各自中位数的 10.06%～44.01%。两轮高响应 P99 的 P50 均超过其他各轮的 P95。响应从客户端提交开始计时，含本地排队。发生器与服务端 CPU 有同向变化，当前证据不足以归因。[诊断数据](../../txe2e/evidence/m6g-stability-darwin-amd64.json)单列，沿用原预算，未增加轮次。
- **收口决定。** 取消 M6-H 三轮 A 本机复验，不再缩量或追加本机对照。保留 M6-F 分配结论与两批原始数据。单位 CPU 与客户端响应 P99 的增量预算均未判定，移交[云端容量测试](observability-overhead-plan.md#m6-close)。本机托管通过和 M5-D 平台接入均不能替代该项验证。

<a id="observability-review"></a>
### 可观测性整体架构及交付审查（2026-12-15）

两项 P1 已按顺序处理。跨仓交付已做只读复核，保留 M6 原构建的证据边界。观测数据的后续工作见 [M7](#m7)。

1. **P1-1 · Handler panic 的 Trace 收尾（已完成）。** [生成分派](../../txgen/gen/templates/protocol.go.tmpl)负责 Handler 子段。[HandleGate](../modules/actor/call/observe.go) 取代原先分派返回后才调用的 `ReplyGate`，独立负责根段。正常返回时子段在编码前结束，根段覆盖原响应提交。panic 时仅标错并结束各自持有的段，不写入异常详情，不补发响应或重投，原 panic 继续交给 Due。见 [Trace 契约](api-reference.md#trace)。
2. **P1-2 · Fusion 首次抓取前的过期告警（本机已完成）。** [Save 消费](../storage/fusion/handler.go)在清理前补记最近发现时间，连同原计数和损失日志提供取证。[部署规则](../../txgame/monitoring/docker/prometheus/alerts.yml)按实例合并 5 分钟内的计数增量和近期发现。tx 无告警窗口和通知依赖，回写、重试和回收语义不变。见[指标契约](api-reference.md#fusion-save-metrics)和[独立日志告警](../../txgame/monitoring/README.md#fusion-dirty-expired)。

**P1-1 复现与回归。** [真实生成路由与进程内 SDK 记录器](../../txgame/server/services/tests/gamecluster/README.md#handler-panic)复现 Gate 命中时开始 2 段、结束 0 段，内部 Call 的子段也未结束。第一次将根段收尾依附于子段后，SDK `RecordOnly` 仍开始 1 段、结束 0 段。分开持有后分别结束 2 段、1 个子段和 1 个根段。内部父段仍在录制，调用方取消等待。未命中且业务不读上下文时没有创建身份。

tx 的 Actor Call 与指标、txgen 的协议及原生分派、txgame 的 Ping 分派与采样专项均通过普通、race 及相关包 vet。同步生成 3 份生成器夹具与 7 份应用 Handler。Go 1.27.0 本机编译对照中，应用 48 个分派点与 Gate 收尾的新增 defer 均为 `open-coded defer`，相关代码未见新增堆逃逸项。该检查不重新判定 M6 分配或延迟预算，本次未做集群或云端复验。

**P1-2 复现与回归。** [promtool 用例](../../txgame/monitoring/tests/alerts.test.yml)复现首次抓取计数为 1 且保持不变时，原规则在 30 秒、1 分钟均无告警。仅依据进程启动时间仍无法区分第 600 秒首次抓取前的新旧事件。新增 `tx_fusion_dirty_last_expired_timestamp_seconds`，每个已登记进程增加一条固定序列，共 18 个指标族、27 条序列。首次采样、延迟抓取、历史值、窗口内增长、重启、窗口解除与无效时间均通过离线规则验证。

- [真实过期专项](../tests/fusion_indexed_test.go)使用本机 Redis 和 MongoDB 验证发现时间、错误日志、清理与原 Mongo 版本。该专项、指标、Fusion 和 JSON 日志测试普通及 race 通过，相关包 vet 通过。
- 断网 promtool 3.5.0 通过 15 条默认规则、3 条策略示例和 78 条面板查询。通过临时 Go overlay 截取过期专项首次登记后的两条指标，在隔离 Compose 模拟端点回放。计数始终为 1，规则进入 critical。冷启动时首次仅等待 `ALERTS` 序列 45 秒超时，后续对照确认规则接口先于该序列显示 firing。临时项目与卷已回收。未进行云端日志采集、通知送达、整集群或压测验收。

<a id="m7"></a>
### M7 · 面向故障定位的观测数据交付（2026-12-16）

一期交付支持研发自测、端到端压测和生产初判的观测基座。故障发生后的前五分钟，能判断影响范围、优先排查的服务或阶段，并知道下一步去哪里取证。tx 提供框架事实，txgame 补充接入语义。告警策略、通知、值班与外部组件可用性由运维负责。本阶段不接入通知系统，不恢复 M6-H 本机复验。

**停止条件。** 在尽量少侵入 tx、降低运行成本、保持架构简单的前提下，已有证据能支持上述判断即可收口。后续按 [EC-11](engineering-conventions.md#ec-11) 从实际诊断需求出发，先复用现有数据和临时诊断手段。新增与删减均要说明能改变的判断和成本，不能单凭有盲区就补点，也不能单凭数量多就删除。

后续容量验证按可比的实际供给和并发规模观察稳态、延迟长尾、停流后积压消化和多轮重连退出后的资源基线。精确边界由专项测试核对，保留供给、完成、失败、回收和数据正确性证据。CPU 和 P99 仍留给云端容量验证。

| 顺序 | 工作范围 | 验收依据 |
| --- | --- | --- |
| M7-A · 已完成 | 明确[观测数据契约](design.md#observability-contract)，按[日志结构](api-reference.md#log-fields)隔离框架和调用方字段 | 升级提交后榜单上传失败时，日志级别与角色等级各自唯一，提交及补榜语义不变 |
| M7-B · 已完成 | 在 txgame 补齐 [Login HTTP 与 Gate 接入观测](../../txgame/docs/design.md#access-metrics) | 区分鉴权、选角或恢复、角色 Prepare、Ready 本地提交的结果与耗时，明确各阶段分母和有限标签，不能推断客户端收到 Ready |
| [M7-C · 已完成](#m7-c) | 日志出口、故障取证和 Trace 关联 | 按 C1～C6 验证正常流量、持续故障与真实损失的记录边界，以及指标、日志和 Trace 的服务与实例身份 |
| [M7-D](#m7-d) · 已完成 | 明确并验证业务在 Handler 内续接 Trace 的方式 | 默认只自动包围 Handler，按需继承采样和父链，核对跨服务 Call、未采样、取消、panic 与属性边界 |
| [M7-E](#m7-e) · 已完成 | 评估存储和公共依赖的观测边界 | 复用客户端与平台能力，保留现有准入状态和故障日志，不新增准入拒绝计数 |
| [M7-F](#m7-f) · 审查已完成 | 一期基座的侵入性、成本、架构和可用性 | [R5 联合验收](#delivery)后置，保留分批证据 |

<a id="m7-c"></a>
#### M7-C · 日志与故障取证

| 顺序 | 工作范围 | 验收依据 |
| --- | --- | --- |
| M7-C1 · 已完成 | 明确[日志输出契约](api-reference.md#log-fields)，统一 tx 与 Due 日志出口 | debug 可详细调试，test、release 默认 Info。验证同一输出目标、级别、格式、来源、堆栈与关闭职责，复用 Due 接口 |
| M7-C2 · 已完成 | 上下行、接入、Actor 分派及协议错误响应 | 先补齐进入 Handler 前的拒绝和错误回包提交结果。默认环境正常消息与反复投递失败均无逐条日志，阶段计数准确，不改变投递语义 |
| M7-C3 · 已完成 | Fusion、存储健康、服务发现及独立 Save 采集工具 | 区分共享后端、独立 Save、单条坏数据与真实过期。验证故障、持续、恢复、再次故障，保留损失证据及原有租约、退避、补漏语义 |
| [M7-C3 补充](#m7-c3-supplement) · 已完成 | 先补观测缺口，再删除不必要的日志状态 | 验证指标生命周期、低频失败原因变化、共享故障下的输出上界和真实损失证据 |
| [M7-C3 日志完整性](#m7-c3-integrity) · 已完成 | 取消正式日志采样，按事件的独立处置价值选择日志或计数 | 验证首次插入、坏记录、失租、共享故障与连续失败的证据完整性 |
| [M7-C4 · 方案 D 完成](#m7-c4) | 物理连接、逻辑 SID 估算与回放计费 | 单邮箱锁不阻塞抓取。验证预登记、预算关闭、短断回放、Ack、超限和水位回收 |
| [M7-C5](#m7-c5) · 已完成 | EntityCache、Procedure、WriteBack 与 TaskQueue 的框架故障取证 | 重试按次统计。保留独立坏记录、异步最终失败、排水失败与 panic。业务域只审查边界 |
| [M7-C6](#m7-c6) · 已完成 | 完成日志与 Trace 关联，核对三类观测数据的身份 | 按环境、服务、实例定位，复用已有链路上下文，不为日志强制发号，不将请求或玩家身份放进指标标签 |

按批次先复现，再做定向普通与 race 回归。暂停前的局部改动按各批验收，不能仅凭代码已存在判定完成。故障通知、采集策略与值班调度仍归运维。

**M7-C1 · 2026-12-16。** [共同出口测试](https://github.com/ngnl47/tx/blob/9cdae07910e4c3138182b7977cfd0ed917bb2b2f/internal/framework/logging_due_test.go)修复前预期 6 条、仅收到 tx 的 2 条，Due 另写原生终端。[任务消费失败](../internal/taskqueue/prepared_test.go)单独复现进程目标为空。[启动装配](../internal/framework/logging.go)现在给 tx 和 [Due 的单个 Syncer](https://github.com/ngnl47/tx/blob/9cdae07910e4c3138182b7977cfd0ed917bb2b2f/internal/framework/logging_due.go) 绑定同一 Handler，TaskQueue 和指标监听异常改走 tx/log。Due 的 gRPC 恢复器用 Error 上报 panic，保留原生堆栈，不改 fork。装配前输出、Due 信息框和第三方 SDK 见[出口边界](api-reference.md#log-fields)。

本机 tx 的 internal/framework、internal/taskqueue、metrics、server、tests 及 txgame 的 internal/config、internal/app、cmd/server、services/game/modules 通过定向普通与 race 回归。覆盖[三套环境模板](../../txgame/server/internal/config/framework_test.go)、混合并发写入、调用位置、堆栈、Fatal 子进程退出及 Container 收尾。沙箱内回环端口绑定受限，指标监听和 Login 启动在本机重跑通过。本批未执行集群、云端采集、压测或高频日志降量验收。

**M7-C2 · 2026-12-16。** [生成 Ping 回归](../../txgame/server/services/tests/gamecluster/gate_reply_test.go)先复现投递或解码失败后的错误回包失败被记为成功，以及两次提交都失败时只记一次。按确认的[显式错误返回契约](../../txgen/docs/due-native-declarations.md)同步 tx、txgen、生成产物和调用方。普通响应与 `System_Error` 分开统计，错误回包保留原连接、原 Seq，不递归补发。一次协议处理只记一次，Trace 保留首次提交耗时。内部 Tell 只统计实际到达的阶段。见[提交口径](api-reference.md#actor-metrics)。

[真实 WebSocket](../../txgame/server/services/gate/message_failure_test.go)同一连接发送五个未知路由后再发正常请求。接线前五条 Warn、计数增量为零，接线后增量为五、无逐条投递日志，正常请求收到响应。[Due Gate](../../due-for-tx/cluster/gate/message_failure_test.go) 和 [Node](../../due-for-tx/cluster/node/message_failure_test.go) 仅增加可选本地失败通知，保留未注册路由的丢弃、队列返回、缓冲释放和重试语义。原生和委托同时部分失败时，由两条 Warn 改为每批一次计数。`Next` 拒绝只在调用方记分派失败。txgame 在现有单播委托记录本地拒绝，取消内部消息、错误响应和 KCP 离房提交失败的重复 Warn。Due 原生 Error 堆栈策略不变。

[MsgQ](../modules/msgq/mailbox_test.go) 在 Info 下不逐条输出发布、Ack 和过期连接拒绝，Debug 保留序号与连接关联。[已装配记录器的级别检查](../tests/log_test.go)实测每次分配由 1 降至 0，仅指该检查。未找到用户位置时原生 Linker 返回 nil，Gate 无法据此判定丢弃。样本边界见[本地失败契约](../../txgame/docs/design.md#message-failures)及[排查示例](../../txgame/monitoring/README.md#message-failures)。

本机定向普通及 race 通过。覆盖 tx 的 Actor、MsgQ、指标及日志，Due Gate / Node，txgen 原生路由、来源和生成代码执行，以及 txgame 的接入、SID 回放、Actor、Trace、错误响应、正式 KCP 和关闭。沙箱限制回环监听及本机 Redis 访问，相关用例在本机以已有测试服务重跑，显式指定 etcd 和 Redis 打开 KCP 集成用例。四仓相关包 vet、Due cluster 构建、tx / txgen / txgame-server 全包测试编译通过。两次生成比较 249 个文件哈希一致。未运行集群长验收、压测、云端采集或告警验证。C3～C6 按表继续。

**M7-C3 初版 · 2026-12-16。** 日志策略以[日志完整性](#m7-c3-integrity)为准。[持续故障测试](../tests/fusion_failure_log_test.go)先复现同一轮发布故障输出 6 条、两条坏记录处理三轮输出 6 条 Error。[服务发现](../modules/discovery/runtime_test.go)连续三次重建失败输出 3 条。[独立 Save 工具](../../txgame/server/tools/monitoring/fusion-save/main_test.go)每轮采集异常均写日志且没有恢复记录。

按[故障取证契约](api-reference.md#fusion-failure-logs)，同一发布故障只记 1 条，两个坏记录各保留首次任务身份。后台轮询、各类租约结算、Dirty 读页和补登记独立判定。空页、提示超窗和迟到的旧成功不能解除其他阶段的故障。[共享 Mongo](../storage/runtime/failure_test.go)由健康闸门记录，单独装配调度器仍能看到首错。Watch 发布新快照、独立工具重新采齐全部桶后各记一次恢复，再次失败重新记录。未改探测范围、重试、租约、补漏或运维通知策略。

本机独占两份单机 Redis、MongoDB 和 etcd，tx 的 storage/fusion、storage/runtime、storage/task/redis、modules/discovery、metrics 和 tests 定向普通及 race 各通过 237 个顶层用例。覆盖独立 Save 不可用后恢复、失租、退避、补漏、etcd 压缩重建。[真实过期测试](../tests/fusion_indexed_test.go)先以热键残缺触发退避，第二次领取确认整组丢失，核对清理前的损失日志、计数、发现时间、同索引其他成员和 Mongo 基线。新增测试的并发取证问题修正后，故障周期用例另过 10 轮 race。txgame 独立工具普通及 race 通过，两仓相关包 vet 通过。原生 Redis Cluster 槽位测试跳过，未做 600 秒集群验收、压测或云端采集验证。

<a id="m7-c3-supplement"></a>
#### M7-C3 补充收口

本节记录上一阶段的取样方案，当前日志语义见[日志完整性](#m7-c3-integrity)。

先核对操作本身的频率上界、现有指标及云端日志能力。tx 记录本地事实，检索、趋势、告警频率、恢复通知交给部署侧。默认环境正常高频路径不逐条记日志。按请求或任务放大的共享故障在源头控制，天然低频的失败可以保留每次诊断证据，批量异常优先按批处理。真实损失、最终失败和 panic 保留必要证据。暂不建设独立观测事件子系统，也不引入通用错误分类、日志退避或过期计时器。

1. 先验证现有指标缺口。按装配能力暴露 Redis、Mongo 当前准入阻断状态、有效发现快照和 Watch 异常次数。单独统计实际回写处理失败，区分修订续排、取消和后续退避结算。
2. 逐项复核发布、领取、读页、补登记、Watch 和独立采集的执行频率与成功含义。验证错误原因变化仍可见，保护高频路径，保持数据过期、失租、退避、补漏及排水语义。
3. 定向普通及 race 回归，核对缺失来源、启动回滚、重新装配、并发读数、真实依赖和文档口径。原 M7-C3 的日志条数为当时验收记录。

**2026-12-16 验收。** 先以抓取和生命周期测试复现四项指标缺失，再接入[准入与服务发现](api-reference.md#runtime-health-metrics)及 [Save 处理失败](api-reference.md#fusion-save-metrics)。验证 Redis 与 Mongo 独立阻断、旧探测不能解除新故障、旧实例注销不覆盖新登记、启动回滚撤下读数。处理失败在退避登记前计数，修订续排与随外层取消退出不计。增加 1 条 Fusion 序列，按装配另增最多 4 条健康与发现序列。

[取证测试](../tests/fusion_failure_log_test.go)复现低频故障从连接失败变为权限错误时漏掉新原因、多任务首次失败逐条输出、被限量的任务在重试阶段失去取证机会。按当时的方案，发布、轮询、补漏、探测、Watch 与独立 Save 采集复用原有执行节奏。无索引发布保留连续退避首批，业务请求复用准入状态。移除仅为日志维护的跨轮状态和并发结算代次。调度器模拟两轮各 100 个任务，每轮 50 次处理失败和 50 次完成失败均保留原结算结果，各阶段每秒分别记录前 4 条。局部坏页与同页补登记错误独立报告，真实过期仍逐条记录。

两份独立单机 Redis、MongoDB 和 etcd 下，tx 的 internal/framework、storage/fusion、storage/runtime、storage/task/redis、modules/discovery、metrics 和 tests 定向普通与 race 各通过 247 个顶层用例。覆盖独立 Save 断供恢复、真实过期、失租、修订变化、补漏和 etcd 压缩重建。故障取证、健康来源与 Watch 用例另过 10 轮 race。txgame 独立工具普通与 race、两仓相关包 vet 通过。Redis Cluster 槽位用例跳过，未重复 600 秒集群验收，未执行压测或云端验证。

<a id="m7-c3-integrity"></a>
#### M7-C3 日志完整性

正式日志过多时，先判断每次发生是否具有独立的排障或处置价值。重复操作优先用指标计数。应记录的事件逐次保留，精简字段，不静默抽样。由业务状态的所有者记录实际变化，不为日志新建状态机。Trace 采样独立。

1. 先复现首次 Mongo 插入异常与确认失败的取证缺口，覆盖共享故障和退避登记失败。
2. 核对处理和结算指标，再删除 Scheduler 日志限量状态。保留真实过期、坏记录和独立失败的必要信息，不改变租约、重试或存储语义。
3. 验证普通与 race 回归，同步契约和排查手册。上一阶段的取样条数仅作历史记录。

**2026-12-16 验收。** [同秒故障测试](../tests/fusion_failure_log_test.go)先复现索引模式下共享故障和限量导致 7 条首次插入异常分别只留下 1 条、5 条日志，均含一次退避登记错误。复核时在无索引模式复现首次插入报错仅留下退避登记错误。修复后三个场景各保留 7 条独立核查记录和 1 条退避错误。50 条热记录残缺与 50 次共享后端完成失败交错时，前者逐条输出，后者仅计数。相同后端的重复错误不会掩盖[合并的坏记录](../storage/runtime/failure_test.go)。同页不同的补登记异常分别保留身份。

取消调度器的四组日志计数和互斥锁。[冲突与结算阶段](api-reference.md#fusion-save-metrics)增加 2 个指标族、5 条固定序列，保留原后端结算统计，不按记录身份或错误原文扩展标签。[首次 Mongo 插入](api-reference.md#fusion-failure-logs)在退避登记前取证，业务闸门仍按原规则判定，未调整 Lua、租约、退避和清理语义。

本机隔离两份单机 Redis、MongoDB 和 etcd，tx 的 internal/framework、storage/fusion、storage/runtime、storage/redis、storage/task/redis、modules/discovery、metrics 与 tests 定向普通、race 各通过 263 个顶层用例。覆盖[真实迟到插入及确认失锁](../tests/fusion_delete_indexed_test.go)、锁竞争、真实过期、独立 Save 恢复与修订变化。故障与指标专项另过 10 轮 race，相关包 vet 通过。原生 Redis Cluster 槽位用例跳过。未重复 600 秒集群验收，未压测或验证云端采集。

<a id="m7-c4"></a>
#### M7-C4 方案 D · 常规采集与专项取证分开

[指标口径和精度](api-reference.md#sid-metrics)按 Gate 给出。物理连接精确读取 Due 已接纳连接数，包含尚未选角或恢复的连接。`SessionCount()` 用一次本地短读锁获取目录长度，包含预登记和短断保留，近似反映存活 SID。`ReplayBudgetUsed()` 原子读取实例已计费字节，每条编码载荷额外计 64 B，可能有瞬时预扣。三项均为 O(1)，不要求同时采样。面板不以差值推断断线人数，也不从计费反推条数或正文大小。

[服务接线](../modules/msgq/service/service.go)只登记目录和可选预算回调，关闭实例预算时不登记预算来源，单独关闭主动回收不影响计费。[常规采集](../metrics/metrics.go)移除 `tx_msgq_backlog_messages` 和 `tx_msgq_backlog_bytes`，取消具名遍历快照和单独登记快照的接口。自定义接线迁移到 `RegisterMailboxMetrics(sessions func() int, charge func() int64)`，自定义查询同步迁移。[BacklogSnapshot](../modules/msgq/mailbox.go)保留给专项测试，业务的超时清理、水位回收、入队与 Ack 路径未变。

[普通制品](../../txe2e/tools/lobby.py)和 [txclient](../../txclient/src/cli/due-smoke.ts)校验两项来源、稳定阶段 SID 规模和实收帧对应的计费，确认后在线核对计费归零。离线未回放阶段只能据投递内容判断下界或非空。条数和编码载荷的直接断言保留在 [Go 邮箱测试](../modules/msgq/mailbox_test.go)和 [Gate 容量测试](../../txgame/server/services/gate/native_mailbox_capacity_test.go)。[托管结算](../../txe2e/bench/coordinator.py)继续核对各 Gate 发布增量、实收、在线和错误，回收或提前退出均不能替代 Ack。

**2026-12-16 本轮验收。** [服务测试](../modules/msgq/service/service_test.go)先复现新 SID 持锁等待 Create 时阻塞抓取。改后在初始化期间读到 1，取消后预登记撤销。预算关闭时来源为 0，只关闭主动回收时为 1。测试覆盖来源换代、注销、部分成功与预算归还。[断网 promtool](../../txgame/monitoring/tests/verify.py)通过 77 条面板查询、15 条默认规则和 3 条策略示例。

本轮新构建普通 test 制品在本机 Docker 通过双 Gate 回放、单 SID 容量、实例回收、登录替换与 Gate 重启、退房回放、PVP 先启动的合进程共 6 项。回放三帧计费 300 B，确认后归零。实例水位用例计费 3182 B，主动回收一个 SID 后为 1748 B，健康会话确认后归零。Game 先启动的合进程顺序误入 600 秒自然回写等待，已中断，未计通过。核对该轮 4 个服务进程均正常退出，4 个依赖容器均已停止。

本机 Redis、etcd 定向普通与 race 各通过 tx 104 项、txgame Gate 13 项，按顶层用例计。持锁抓取、真实短断回放和水位回收另各通过 5 轮 race。相关包 build 和 vet 通过。txe2e 离线 163 项及 19 个子测试通过，托管压测只验结算逻辑。txclient 105 项通过，跳过原有 BON 基线测量，构建通过。未跑发生器、整套监控、云端或长期稳态验证。

**同日较早的物理连接接线验收（原遍历口径）。** [真实 WebSocket](../../txgame/server/services/gate/native_login_lifecycle_test.go)先复现 Gate 运行时缺少连接数零值。接线后，按物理连接、SID、未确认条数记录，选角前为 `1/0/0`，短断并追加下行为 `0/1/3`，重连尚未恢复为 `1/1/3`，恢复携带 Ack 后为 `1/1/2`，累计确认后为 `1/1/0`，退出后为 `0/0/0`。Gate 关闭后连接序列消失。[邮箱服务](../modules/msgq/service/service_test.go)单独验证快照抓取、迟到关闭和注销。

本机使用 Redis 和 etcd，普通和 race 各通过 tx 定向 103 项、Due Gate 包 137 项、txgame Gate 定向 13 项，按顶层用例计。短断回放与[水位回收](../../txgame/server/services/gate/native_mailbox_capacity_test.go)另各通过 5 轮 race。相关包 vet 通过。断网 promtool 验证 79 条[面板查询](../../txgame/monitoring/tests/verify.py)、15 条默认规则和 3 条策略示例，覆盖来源独立缺失、抓取失败和有效零值。未做整套监控、集群制品、云端或容量验收。

**同日早期验证记录。** 首版统计有接入的 SID，曾通过 tx 103 项、txgame 10 项普通和 race、关键路径 5 轮 race 及 80 条查询。水位测试发现在线消息与第三条积压同时计费可提前触发回收，已调整发送和确认顺序。接入统计和查询数以方案 D 为准。

<a id="m7-derived"></a>
#### M7 派生指标复核

同一作用域、同一生命周期且可从已有读数推导的值放到查询侧。按[观测契约](design.md#observability-contract)核对易混淆的读数。

- [SID 与物理连接](#m7-c4)各有独立生命周期，恢复前后连接数和 SID 总数可以都为 1。首期只需判断趋势，省去精确配对。按回放预算判断压力。预算关闭时不显示计费，不能据此判断没有积压。
- [Actor 生命周期](api-reference.md#actor-metrics)仅保留累计激活和累计移除，删除重复的存活数 Gauge，每个实例的每组服务和类型减少一条序列。M5-A 的实测数字保留原构建口径。自定义面板须同步迁移。处理返回与协议耗时样本的统计阶段不同，响应提交和提交耗时的维度也不同。

**2026-12-16 定向复验。** [暴露序列测试](../metrics/actor_test.go)先确认多出一条存活数，旧面板只提供两个计数时无读数。调整后 tx 13 项、txgame 5 项普通和 race 各通过，覆盖[原生 Actor 激活和关闭](../../txgame/server/services/tests/gamecluster/native_command_test.go)、短断与回收。相关包 vet 通过。[离线面板测试](../../txgame/monitoring/tests/verify.py)将求值间隔对齐模拟采集的 15 秒，覆盖同址重启后首个样本、有效零值、缺项、负差及失败抓取。断网 promtool 通过 80 条查询、15 条默认规则、3 条策略示例。生产采集配置未变，未做云端、整集群及容量验证。

<a id="m7-c5"></a>
#### M7-C5 · 框架后台任务故障取证

按 [EC-11](engineering-conventions.md#ec-11) 限定框架职责。审查发现 PVP 广播和目录同步、Rank 展示资料和补榜、合服目录及 Sched 作业的结果均需业务语义解释。业务侧保持原接线与日志，框架不增加对应指标。M7-B 的协议接入阶段维持原口径。

[框架指标](api-reference.md#background-metrics)按进程累计 5 个指标族、6 条固定序列。底层只在实际事件发生时递增，不引入 Prometheus 客户端依赖或额外调度。回收失败、死锁重试、变更收敛、刷写失败、续期和消费错误均按原操作边界计数，不统计业务对象。沿用堆软限越界提示及 JetStream 拉取失败、过时通知、源消息缺失的具体日志。

**2026-12-16 定向验收。** 先复现[连续三次消费错误](../internal/taskqueue/prepared_test.go)逐次输出 Error、[周期刷写](../tests/writeback_shutdown_test.go)将共享故障和坏记录一并按根输出、[异步 panic](../modules/txn/submit_test.go)无法按结构化字段区分提交前后，以及对应指标缺失。

- 调整后消费回调连续报错三次只累加三次。两次续期失败后处理成功仍确认。死锁每次决定重试加一，第二次成为牺牲者直接返回时不多计。延迟回收一次错误后仍按原退避成功。
- 周期刷写三根分别遇到后端错误、准入拒绝和外层包装的混合错误，三根都保留 pending。仅混合错误留下键、类型和原因。[共享故障判断](../internal/storagefailure/shared.go)由 WriteBack 与 Fusion 复用。排水恢复无最终失败日志，三次失败耗尽后保留未确认根与错误。异步 panic 记录原堆栈和 `afterCommit`，Future 与回滚语义不变。

tx 的 metrics、modules/entitycache、modules/txn、modules/writeback、storage/runtime、internal/taskqueue 和 tests 定向普通与 race 各通过 202 个顶层用例。9 项故障专项另过 10 轮 race。包含本机真实 Redis、MongoDB 写回及回滚、独立 Save Redis 失租、JetStream 耗尽恢复、隔离 Broker 重启和同机 R3 主节点故障。相关包 vet、构建与 txgame 原有 WriteBack 装配构建通过。未做跨机容灾、600 秒集群复验、压测或云端采集验收。

<a id="m7-c6"></a>
#### M7-C6 · 日志关联与观测身份

- [框架](api-reference.md#observe-instance)在服务发现登记成功后、依赖组件启动前交付一次进程 ID 和选中服务名副本。无发现时不调用。tx 不增加发号或导出机制。Due 复用原生 Syncer 与 tx 日志的同一资源绑定，未改 fork。
- [txgame 入口](../../txgame/server/cmd/server/main.go)负责校验部署配置、在 Mesh 启动前装配和在排水或回滚后清理。[进程映射](../../txgame/monitoring/README.md#signal-identity)每个已绑定进程仅一条序列，按故障时刻把抓取目标关联到日志和 Trace。登记前、未抓取或已重启的窗口有取证边界。业务监控不进入框架。
- [上下文日志](api-reference.md#log-fields)只读已有的 SpanContext。回环 OTLP 核对采样时的日志与导出子段，未采样时的 ID 和采样标志，以及部署属性不会整份复制到日志或指标。关闭 Trace 仍可定位进程。

**本机验证 · 2026-12-16。** 先复现 [Due 四条日志缺少实例字段](https://github.com/ngnl47/tx/blob/9cdae07910e4c3138182b7977cfd0ed917bb2b2f/internal/framework/logging_due_test.go)、缺少进程映射及 Trace 资源身份。接线后又复现无效导出地址被后续装配错误掩盖，已恢复装配前校验。[真实 etcd](../internal/framework/discovery_test.go)核对双服务共享身份、回调失败回滚。[入口验证](../../txgame/server/cmd/server/identity_test.go)核对后续服务初始化失败也能收尾。tx 定向普通和 race 各通过 24 个顶层用例。txgame 入口、观测及应用装配各模式通过 32 个，Gate、Mesh、HTTP 和 Actor 关联专项另各 7 个。两仓定向 vet、服务构建及 M6-E3 测试 overlay 编译和 vet 通过。未运行独立 Redis 可用性专项、云端采集检索、容量测试或长周期存储验收。

<a id="m7-d"></a>
#### M7-D · Handler 内按需续接 Trace

- **边界。** 现有 `c.Context()` 已携带父段。[业务示例](../../txgame/docs/design.md#handler-trace)从父段的 Provider 获取独立业务 Tracer，只在命中采样时建段，用返回的 `ctx` 调用下游。复用 `tracing.End` 和 `tracing.Abort`。未增加框架 API、生成代码、常驻业务埋点或采样配置。
- **调用契约。** [Gate → Role → Mesh → Fightroom](../../txgame/server/services/tests/gamecluster/README.md#handler-child) 按相同请求比较默认和手动链路。命中时，两次串行 Call 的成功请求分别闭合 8、10 段，一次取消的请求分别闭合 5、6 段。未命中时均不录制，仍保留跨服务采样决定。无父链不在业务步骤建根。业务 panic 经过生成路由，三个已启动的段均标错并结束，原异常继续传播，无额外回包或重试。正式入房单次 Call 保持五段。
- **导出边界。** [回环 OTLP](../../txgame/server/internal/telemetry/trace_test.go) 先复现 Span 的属性过滤未覆盖 Scope 和 Link 附加属性。[宿主导出器](../../txgame/server/internal/telemetry/trace.go)在导出协程移除两类附加属性，保留来源、父链、关联 ID 和错误状态。段名与允许字段的内容由埋点方控制。

**本机验证 · 2026-12-16。** tx 的 Actor Call 和日志关联普通与 race 各通过 6 个顶层用例，txgame 的观测、登录和 Due 链路各模式通过 20 个。真实服务依赖使用本机隔离数据，跨服务验证使用同一测试进程内独立 Node 和真实 Mesh。OTLP 接收器单独核对导出数据。txgame 定向 vet、服务构建、M6-E3 测试 overlay 编译及 vet 通过。未做跨机、云端检索、压测或长周期存储验收。

<a id="m7-e"></a>
#### M7-E · 存储和公共依赖评估收口

沿用[准入和目录状态](api-reference.md#runtime-health-metrics)、故障与恢复日志、[后台任务](api-reference.md#background-metrics)以及 [Fusion 进度和积压](../../txgame/monitoring/README.md#fusion-save)。数据库服务端、etcd 和 JetStream 的外部状态优先查运维平台。客户端已有连接池统计或事件可用于专项排查，未确认生产采集覆盖。一期不接入逐命令监控或额外探测。

前期本机用单连接和只读 PING 对照等待后成功、池超时和调用取消。Redis 调用期限先到时，等待成功与池超时计数均可不增加。MongoDB 取连接失败还需按底层错误区分主动取消与超时。两轮 tx 故障均经历阻断和恢复，一轮无读取，另一轮三次读取被拒，现有闸门信号相同。它能说明后端准入状态，不能量化受影响的请求数。尚无需要靠该差异选择处置方式的场景，**不新增准入拒绝计数**。

<a id="m7-f"></a>
#### M7-F · 一期审查已完成，联合验收后置

同步日志与自主退出列入[生命周期专项](#node-lifecycle)，[日志器竞争](#delivery-r2)已修复。下表作为后续 [R5](#delivery) 的取证参考。

**2026-12-16 只读审查记录。** 按 [EC-08](engineering-conventions.md#ec-08) 和 [EC-11](engineering-conventions.md#ec-11) 发现一项存量 P1 风险。[身份丢失监听任务](../internal/framework/assembly.go)先[同步写日志](../log/log.go)，再调用 [reportFatal](../internal/framework/server.go)。若输出阻塞，启动取消或运行期异常关闭会被推迟。仅调换顺序仍可能卡在[等待托管任务退出](../internal/framework/shutdown.go)。[现有用例](../internal/framework/server_lifecycle_test.go)直接调用 reportFatal。建议先用阻塞输出复现，再评估复用进程入口的最终错误报告。尚未复现或修改。

- **侵入与复杂度。** [实例身份](#m7-c6)由发现就绪回调一次交付，SDK 与导出归宿主管理。[生成分派](../../txgen/gen/templates/protocol.go.tmpl)和 [Actor 上下文](../modules/actor/call/observe.go)是主要耦合点。保留未采样父链与响应提交语义，一期不增加分派阶段。[常规采集](#m7-c4)复用目录计数与预算，Fusion 进程读本地计数，共享队列由独立工具查询。
- **运行成本。** 未配置指标监听仍有 MsgQ 基础计数和 Login、Gate 接入统计。M7-B 的空 HTTP Handler 对照中，采集包装每请求增加 10 次分配，普通业务帧不走这层。[M6-F](observability-overhead-plan.md#m6f) 大厅 Ping 的指标组、指标加 1% Trace 组比最小取证组每请求分配字节中位增幅为 3.60%、8.71%。基线含常驻成本。Ping 未触发未采样身份创建，[入房](../../txgame/server/services/game/handler/role_fightroom.go)会[读取上下文](../../txgame/server/services/game/handler/operation.go)并发起[跨服务调用](../../txgame/server/services/game/modules/fightroom.go)。不能据此判定当前构建、入房或整服开销。按 [EC-10](engineering-conventions.md#ec-10) 保留云端 CPU、响应 P99 与容量验证，本轮未重测。

| 前五分钟的判断 | 可用证据与下一步 |
| --- | --- |
| 无法登录 | 先查目标抓取状态，再用[接入查询](../../txgame/monitoring/README.md#access-queries)区分 HTTP、签票、Gate 验证与 Ready 提交。M7-B 覆盖本机 HTTP、WS 与恢复，查询用合成样本验证。收包查客户端记录。 |
| 入房慢 | [协议耗时、Actor 等待](api-reference.md#actor-metrics)与 Mesh 两端指标可缩小范围。再查[采样链](#m7-d)或复现。各阶段分位数不能相减还原单次请求，进程内链路验证不代表跨机时延。 |
| 回写积压 | 对照本地待发、[共享 Save 逾期与领取进度](../../txgame/monitoring/README.md#fusion-save)、结算和补漏。实际落盘核对 Mongo 版本。[ST11-C](#st11-c) 仅证明原构建本机联动。 |

#### M7-A、M7-B 验收记录

**M7-A 字段隔离。** [角色升级测试](../../txgame/server/services/game/modules/role_level_test.go)最初复现同一行有 `"level":"WARN"` 和 `"level":13`。第一轮改用 `roleLevel`，应用普通及 10 轮 race 通过，临时 overlay 接入框架 JSON 输出验证了这次改名。随后用 `message` 和 `logger` 复现了同类覆盖。最终在[日志入口](../log/log.go)统一分组，调用方可以直接使用 `level`，输出路径为 `attrs.level`。[升级及补榜](../../txgame/docs/rank.md#升级与失败恢复)语义不变。

**开销对照。** Go 1.27.0、darwin/amd64、单核。临时 Go overlay 复用 `configureLogger`、`WarnContext`、调用位置和 JSON 编码，输出到 `io.Discard`。预备角色 ID、等级、error 三对参数，排除参数构造与外部 I/O。下表为四个测试二进制轮换顺序、每轮 100ms 的四轮中位数。

| JSON 普通记录器 | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| 原扁平输出 | 3624 | 408 | 8 |
| 每条 `slog.Group` | 4251.5 | 696 | 11 |
| 直接预绑定 `WithGroup` | 3652.5 | 408 | 8 |
| 正式实现 | 3537 | 408 | 8 |

另用 120ms × 5 轮覆盖 JSON 和控制台。关闭级别均为零分配。普通 JSON 输出 0、1、3、8 个属性的正式分配次数分别为 8、8、8、11，与扁平输出相同。控制台三字段从 1136 B、27 次变为 1432 B、25 次。本机耗时有波动，选型依据为分配和字段正确性，不推断整服 CPU 或 P99。

直接预绑定会把命名记录器的分类也放到组内。正式实现为普通记录器预绑定 `WithGroup`，命名记录器从根写入 `logger`，用 `slog.Group` 隔离本次属性。未注入时跟随标准库当前默认记录器。空组省略，不扫描或双写属性。

**回归范围。** tx 的日志门面、框架输出、邮箱、Fusion 调度与发布，以及 txgame 角色升级通过定向普通、race 和相关包 vet。启动和双 Gate 取证先复现误匹配 `attrs.message`，再改按顶层正文筛选。[双 Gate 验收](../../txe2e/tests/test_dual_gate.py)从 `attrs` 读取限额与淘汰原因，保留完整事件。Python 回归仅离线执行。[CLS 检索](../../txgame/monitoring/tencent-cloud.md#cls-attrs)只核对官方文档，未验证云端、真实存储或整集群。

**M7-B 接入观测。** tx 仅开放 [`metrics.MustRegister`](../metrics/metrics.go)，txgame 在[接入指标包](../../txgame/server/services/internal/accessmetrics/metrics.go)定义 HTTP 与 13 组流程阶段。沿用现有端点，无新增监听和通知依赖。选角在账号错误转换为响应前分类，首登和恢复分别记录邮箱准入、异步 Prepare、Ready 本地提交。普通业务帧和 Ack 不增加计时。

- 先在 [Login](../../txgame/server/services/login/session_test.go)、[选角](../../txgame/server/services/gate/handler/ticket_resolver_test.go)和 [HTTP → WS → 恢复](../../txgame/server/services/gate/native_login_http_test.go) 复现指标缺失。另复现并修复 gRPC 和 [Due 队满超时](../../txgame/server/services/gate/native_queue_wait_test.go)误归普通错误、首次异常前无基线，以及编码斜杠导致 404 误归登录接口。建基线不能恢复进程首次抓取之前的事件时刻。
- Go 1.27.0 本机临时 overlay 抓取。仅选择 Game 到装配准备阶段时无接入序列。Login 基线 151 条，追加 Gate 250 条，合计 401 条，含直方图桶、和与计数。预热后 `testing.AllocsPerRun(200)` 单次成功阶段记录为 0 次分配，固定 200 空 Handler 为 0 次，带 HTTP 采集包装为 10 次。复用既有 `httpsnoop`，保留 ResponseWriter 能力，未自研包装器。该结果不代表完整登录或整服性能。
- 本机普通和 race 覆盖 tx 指标包、txgame Login、Gate、Trace 及服务入口，相关包 vet 通过。使用本机 Redis、etcd、MongoDB 及回环 HTTP/WS，含 Mongo 发号专项。断网 promtool 3.5.0 用合成样本验证[三条排查查询](../../txgame/monitoring/README.md#access-queries)。未进行线上采集、生产告警、整集群或容量验收。

## BON 优化与后续主线

当前按[统一实施计划](client-protocol-txbot-plan.md)记录BON、txbot与Due基座验收。BON与有限链路已收口，发生器及跨机阶段容量已有实测证据。2026-12-03用户确认实例欠费待回收，云端测试已结束；保留[压测报告](../../txbot/docs/acceptance/cloud-final-report-20261202.md)的原始通过/失败边界。前30秒细分复验仅完成本地准备、未云端发流，不计作实测。本地观测隔离、工具退役与文档收口已完成，不自动恢复压测或租机。旧 `feature/protobuf-client` 保留历史进度，后续接入见[跨语言通信协议与序列化](#protocol-serialization)。

本地观测隔离范围：tx 不承载压测存储 I/O 计时或专属查询；txgame 保留离线快照差分与有效断言，txbot 负责旁路发生器和客户端汇总，txe2e 负责外层编排和取证。验证状态见[观测隔离收口](client-protocol-txbot-plan.md#压测观测隔离收口2026-12-03)与[在线指标收口](client-protocol-txbot-plan.md#在线指标与验收导航收口2026-12-03)。在线指标保留 SID 邮箱及 Go/进程观测，压测分片汇总由 txbot 承接。[CLI 断言与共享工具收尾](client-protocol-txbot-plan.md#离线汇总与断言归属2026-12-03)已完成本地回归和命令包测试编译；正式打包继续复用 `build.sh`，功能验收及纯统计断言保留。已有云端报告保持原构建边界，不因本地清理补记性能结果。

## T2 常驻客户端与 KCP 交付

T2-A～E 已按[统一计划](client-protocol-txbot-plan.md#t2-常驻客户端与-kcp-接入)完成实现及分批本地验证。KCP 直连已合回主线。tx、txgen、txclient、txbot、txconfig 和 due-for-tx 使用 `main`，txgame 使用 `master`。Pvp node 示例验证安全 KCP 直连和乐观帧同步。开放房间与房主开战用于构造测试对局，容量预估、宿主预占及建房调度优化均在示例范围之外。 当前追帧契约与正式补验见[重连专项](client-protocol-txbot-plan.md#kcp-live-recovery)。T2-A～E 原构建见[原交付核对](acceptance/t2-delivery-20261203.md)，F1～F6 六工程清单见[F 阶段原构建交付](acceptance/t2-f-delivery-20261204.md)；提交和推送由用户操作。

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

<a id="node-lifecycle"></a>
## 节点生命周期与故障隔离 L1～L5（暂停）

下文保留原阶段依赖、设计和当时的结果。L2-A～C 的源码、测试名称与命令均以[拆分前快照](#delivery-r1)为准，在其 `l2/` 下按对应仓库复验。当前候选的定位和本地激活语义见[实体归属](actor-placement.md)与[服务生命周期](service-actor-lifecycle.md)。

**目标。** 进程运行期间由运维决定何时退出，宿主统一发起优雅关闭。组件报告故障、隔离失去安全前提的能力，保留可安全继续的存量业务。启动失败回滚、未恢复的程序异常和外部强制终止单独界定。失联不授权接管，排水超时不证明任务退出，未确认的写回不记成功。

**原计划顺序（恢复前复核）** 先 L1 → L2-A～F → L4 → L2-G / L5-A，再 L3 → L5-B。依赖稳定是一期验证前提。保留真实故障验收，不能用计划发布证据替代。L4 提前到联合验收前，避免在两套退出语义上重复取证。

| 阶段 | 范围 | 验收依据 |
| --- | --- | --- |
| [L1](#l1-review) · 已审查 | 追踪 tx、txgame、Due 的退出入口 | 保留发现和原构建边界，调整方向见 [ADR 0002](adr/0002-service-lifecycle.md) |
| [L2](#l2) · 已定目标 | 新业务分配、存量服务、Game 透明恢复和摘流控制 | 按下表逐步复现和修正，普通访问不增加远程查询。优先复用 Due，不预设扩大 fork |
| L4 · 待实施 | 统一宿主控制下的进程关闭，组件运行期错误不直接触发退出 | 核对启动回滚、并发收尾、实际排空、写回与失败返回、正常退出确认。传输重拨的实际退出仍需核对，日志器竞争已前移至[交付 R2](#delivery-r2)。保留安全限制，身份恢复策略交 L3 |
| L5-A · 待验收 | 与 L2-G 共用一轮普通制品、多进程计划发布证据 | Game 原连接换宿主，玩法摘流后原 KCP 输入和回包持续、对局正常结束，运维指令后才关闭。分别核对宿主、业务读回及进程退出 |
| L3 · 后置 | 一期架构验收后再区分目录中断、续租不确定、确实失租及恢复后的身份有效性 | 分别核对发号、实体归属、已绑定连接和持久化。身份不明时拒绝依赖该身份的新增归属，恢复前核验身份 |
| L5-B · 后置 | 子进程及真实 etcd 故障隔离验收 | 覆盖单机隔离、共享失联、身份恢复、存量对局和运维关闭。区分主动关闭、故障影响与验收工具清理 |

<a id="l2"></a>
### L2 · 服务分配、摘流与 Game 透明切换

设计依据见 [ADR 0002](adr/0002-service-lifecycle.md)。按静态稳定性原则，已有归属不随成员或灰度权重变化重新散列。Fleet 是服务内分配组，与版本独立。保留 `(Service, UID) → NID`，暂不建独立 Alias、Fleet 控制器、容量中心或 Kubernetes 适配。

| 阶段 | 交付及验收边界 |
| --- | --- |
| [L2-A](#l2-a) · 已验证基线 | 用现有原生接入与定位夹具分开复现原连接、旧快照、Busy、已绑定未激活、后台先获胜、未完成退出及会话换代。只取基线，不切正式路径 |
| [L2-B](#l2-b) · 已验证并拆出 | 确认服务准入与 Due Work 的启动顺序。区分存量与新候选，默认组及两个具名 Fleet 复用 Due 元数据，保留服务名与生成协议 |
| [L2-C](#l2-c) · 已验证目标契约，暂停正式接线 | 采用 B，[按类型装配独立准备](#l2-c-wiring)。目标服务尚未开放或已关闭新增准入时，旧快照不能新绑。先接纳则等待绑定和必要准备。覆盖竞争获胜者、迟到解绑、准备中断、指定宿主与所有可写入口 |
| L2-D | Gate 按需确认新 Role 可执行。对比有界同步和异步恢复。原 WS/CID/SID、订阅、下行 Ack 保留，无额外 Ready 或 Reconnect，不重投。覆盖并发恢复、旧结果与顶号、登出、关闭交错 |
| L2-E | Login、Gate、Game、玩法和后台任务分别控制新增和存量，容量和对局结束由应用决定。旧票、新 SID、原 SID 恢复、已有房间加入及 KCP 存量输入分别验证 |
| L2-F | 控制入口增加服务摘流、状态与关闭条件，复用进程 Drain / WaitDrained。整组停止分配并逐实例确认，组合部署汇总条件。验证未就绪替代节点不能推进发布 |
| L2-G | L4 后与 L5-A 联合取证。覆盖两组分配、同组滚动、兼容性限制、无候选、原连接恢复，核对跨仓生成和部署契约。版本、归属和提交数据按同轮证据关联 |

<a id="l2-a"></a>
#### L2-A · 隔离验证（2026-12-17）

以[原 SID 断线恢复](../../txgame/server/services/gate/native_login_retirement_test.go)为对照。原用例在客户端 Restore 时触发重新准备，包含收到及漏收位置通知两种情况。快照中的 `native_game_rollout_test.go` 将原连接与断线恢复分开。临时构建标签 `tx_l2a` 只启用测试，允许明确断言当前缺口。L2-B～D 逐项改为目标契约并转入普通回归，删除过渡断言和标签。

| 场景 | 观测结果 | 后续约束 |
| --- | --- | --- |
| 原连接，A 正常退出且 Gate 已消费注销 | 第 1 次 Ping 在 A 执行。第 2、3 次上行后原 SID 的 Ack 生效，Gate 的 `endpoint` 失败增量为 2，Redis 仍指向 A，接入准备仍只有登录时的 1 次 | L2-D 需要在线触发恢复。只改退出确认或让新 Game 冷创建都不够 |
| 后台先绑定 B，Role 未激活 | 通过 [PrepareGame](../../txgame/server/internal/routing/resolve.go) 选出 B，等 Gate 消费绑定通知。第 4 次 Ping 通过[生成路由](../../txgame/server/gen/cmd/role_handler.go)进入 [ForwardGate](../modules/actor/call/observe.go)，原连接收到 `System_Error`。此时 B 上尚无任何 Role，原生分派返回 `ErrUnregisterRoute`，B 的 Ping 执行数为 0 | 权威归属、路由缓存和 Role 就绪分别判断。错误码仅对应此夹具中的冷节点 |
| 后台在 B 激活 Role | [Entities.Deliver](../modules/actor/lifecycle/entities.go) 投递内部消息并确认 Handler 进入。第 5 次 Ping 在 B 回包，原 WS、CID、SID 保持，下行序号 1、2、3 连续且 Ack 裁剪成功。A、B 各执行一次 Ping，无 Restore 或二次登录 | 已有分派可复用。不能把后台恰好先激活视为 Gate 自主恢复 |
| Gate 已消费 A 的 Busy | 原连接仍可访问已激活 Role。对相同 UID，[Authority](../modules/actor/location/location.go) 下的 Existing 和 PrepareGame 都返回 `ErrNotFoundEndpoint` | L2-B 分开已有归属的服务资格与新分配资格，区分冷准备与已有激活 |
| 读到 Work，绑定前切为 Busy | 真实 Redis 原子绑定仍写入 A，随后 A 冷准备返回 `ErrNodeShutdown` | L2-C 在目标端裁决在途分配。仅从候选剔除 Busy 仍有竞争窗口 |
| 阻塞 A 的 Handler，B 已可选 | Hang 时 Close 未完成。释放后完成 Close 并注销，仍因没有退出确认而拒绝接管。两次均保留 A 的归属，补入退出确认后才选到 B | 保留完整关闭和正常退出确认，不能靠成员缺席接管 |
| 现有 Restore 已准备成功，延迟交付成功结果 | 分别在再次断线并恢复、顶号、凭据登出后释放旧结果。前两者当前连接仍可执行与 Ack，登出后未恢复会话 | 可复用现有会话校验。L2-D 仍需验证在线恢复自身的取消与换代 |

**本轮取证范围。** 本机 Go 1.27.0，单测试进程内的原生 Gate、Game Node、回环 WebSocket 和 gRPC，连接真实 Redis（DB 13）及 etcd，使用每轮随机前缀。使用夹具的登录准备 RPC、JSON 请求和生成的 Role.Ping 路由与响应，后台直接驱动分配和实体投递。未运行正式制品、真实任务消费、Procedure 写回、跨版本发布、Fleet 分流或依赖故障验收。

**定向回归。** txgame 下列带标签的普通测试连续 3 轮通过，`-race -count=1` 通过。去掉标签的原有普通对照用例另跑 1 轮通过。tx 的 `go test -count=1 ./modules/actor/location` 及其 race 回归通过。`modules/actor/lifecycle` 无独立测试文件，执行链由 txgame 的 routing 和 Gate 用例覆盖。

在快照的 `txgame/server` 下可复验。L2-B 中 Busy 用例改为普通回归，历史失败结果对应 L2-A 构建。

```sh
cases='^(TestNative(GameRollout.*|GateRetiredBinding|LoginDiscoveryReady|PrepareUnconfirmedExit|PrepareConditionalCleanup|LoginDisconnectBeforeReady|LoginReplacement|LoginCrossGateReplacement|LoginSubscriptionLifecycle)|TestEntities.*|TestActorResolverFirstBindingScope)$'
go test -tags=tx_l2a -count=3 -timeout=150s -run "$cases" ./services/gate ./internal/routing
go test -race -tags=tx_l2a -count=1 -timeout=150s -run "$cases" ./services/gate ./internal/routing
```

<a id="l2-b"></a>
#### L2-B · 服务就绪、Fleet 与存量访问（2026-12-17）

快照契约见其 `tx/docs/actor-placement.md`，目标流程见 [ADR 0002](adr/0002-service-lifecycle.md)。保留原生 Work、Busy、Hang、Shut，不另存就绪标志、成员表或分组目录。未修改 Due、协议、生成文件或默认部署配置。

| 验证项 | 本轮证据与处理 |
| --- | --- |
| 启动就绪 | L2 隔离验证时，Service.Start 内 Node 已登记 Work，`Admission.Enter` 仍返回 `ErrNotReady`。[SA4-A](#sa4-a) 已分开本地准备和对外公布。工作节点快照仍只用于提名候选 |
| 存量访问 | 修正前 Busy 宿主在 Existing 和 PrepareGame 均被拒绝。专项版本的 `Authority` 沿用同服务 Work / Busy 宿主。Hang、Shut 和服务名不匹配均拒绝且保留原归属。Due 本地视图仍只检查端点可达性 |
| 本地激活 | 快照中的 `TestEntitiesBusyKeepsOnlyActiveActors` 先复现无激活仍查询一次归属。专项版本在查询前和返回后用同一方法判断资格。Busy 可复用激活，冷准备直接拒绝。恢复 Work 后重新核对归属 |
| 分组与新增 | 修正前默认组为空也会选中灰度节点，建房路径同样发生一次越组绑定尝试。专项版本共用 `Fleet.Pick`。仅匹配同服务、指定 `tx.fleet` 和 Work，空组无候选时不降级。组别不参与归属键 |
| 联合验证 | 快照中的 `TestNativeGameRolloutFleet` 使用真实 etcd、Redis、原生 Gate 和三个 Game Node。默认组仅有 Busy 时拒绝新 UID，blue 和 green 新 UID 各自绑定正确。切换调用方选组后，已有 UID 仍指向原 Busy 节点，原连接可继续收发及 Ack |

**验证边界。** `txgame/server` 下 Gate、routing、Game 建房及 duegame 首次绑定竞争、生成命令和排队取消的定向普通回归连续 3 轮通过。带 `tx_l2a` 的定向普通与 race 各 1 轮通过，包含仍能复现的旧候选绑定窗口。tx 的 location、服务就绪及启动回滚用例普通和 race 通过。当前示例默认未分组，具名组由测试注入。未做多进程发布、故障注入或压测。

**另有未解决的 race。** tx 的多次启停用例普通通过，扩大 race 组合失败。复现证据与处理要求见[交付 R2](#delivery-r2)。

**L2-C 输入。** 服务就绪由现有 Admission 判断，摘流还需独立限制新增归属，不能直接关闭存量入口。当前调用方仍在目标接纳前写入 Locator。重点验证启动未开放、旧快照命中 Busy 时皆无新增绑定，并检查绑定获胜后尚未激活的处理。单纯允许 Busy 冷激活会放大旧快照竞争。

<a id="l2-c"></a>
#### L2-C · 目标节点准入与首次绑定竞争（2026-12-17，隔离）

**首次分配采用 B，复用生成业务调用及目标的 `Entities.Prepare`。** [正式登录](../../txgame/server/services/gate/registration.go)使用 [Role.Enter](../../txgame/server/gen/cmd/role_handler.go)。`prepare` 成功后会继续投递业务，实际 [Handler](../../txgame/server/services/game/handler/role.go) 还会执行角色进入和 `BindGate`。L2-A 的 `test.Prepare` 仅是接入夹具。线上换宿主需要能单独准备执行环境。

快照中的 `l2c_admission_test.go` 固定已提名的 NID，用同步点控制竞争顺序。快照中的 `l2c_target_test.go` 共用服务 Admission、独立的新增 Ingress、原生 Node、[Redis 首次绑定](../../due-for-tx/locate/redis/bind_node_if_absent.lua)及本地激活。表中为服务端观察到的 RPC 次数，不含发现与 Redis 访问。

| 场景 | A · 合入生成业务 RPC 的 prepare | B · 先定向准备再发业务 |
| --- | --- | --- |
| 单次首次分配成功 | 1 次业务 RPC。必须把新增意图送入方法共享的回调，普通定向调用仍只核验归属 | 1 次准备和 1 次业务 RPC。Role 可用现有 `WithResolver` 在发送前取得获胜者 |
| 同一 Role，登录 Enter 与后台 StorageProbe 各提名一个 Game | 仅获胜者激活，1 个业务执行，另一个在投递前返回冲突。两次业务 RPC 都已发出，按现契约不重投 | 仅获胜者激活，两个业务在获胜者各执行 1 次。未向落败方发送业务 |
| 同一 RoomID，指定不同宿主创建 | 只在获胜者执行 1 次，落败方在 prepare 拒绝 | 只在获胜者执行 1 次，指定宿主冲突在发送前拒绝，禁止改投 |
| 已激活的 Busy 存量 | 1 次业务 RPC，无新增绑定 | 同左，无准备 RPC |

**共同结果**

- Node 已公布 Work 但服务未开放、预期 NID 不符、已关闭新增但仍为 Work、旧快照命中 Busy，均在写入前拒绝。未授权的普通定向调用不会新绑。按落败 NID 迟到解绑不影响获胜者。
- 先接纳时，关闭新增 → 保持 Work → 等待绑定及最小激活完成 → 切 Busy。等候取消不清除在途计数。若提前切 Busy，两种方案均复现 Redis 已绑定、冷激活返回 `ErrNodeShutdown`。`WaitContext` 返回 nil 只证明在途结束，不能据此把准备失败记为成功。
- 在 Redis 已写入、尚未激活时取消请求，夹具仅让已开始的绑定和最小激活在独立期限内收尾。两种方案均保留归属并激活一次，原业务执行 0 次，后续 Busy 存量访问成功。该结论限定在投递前的受控窗口，超时或结果未知不授权重投、改派或解绑。
- 独立调用的落败方已经返回获胜 NID 时，获胜节点仍可处于 1 个在途、0 次激活。业务 Call 到达获胜者后仍经本地准备。L2-D 只恢复执行环境时，须由真实宿主确认指定 Role 可执行，不能凭返回地址更新 Gate 的准备记录。

**验证边界。** 单进程、回环 gRPC、真实 Redis DB 13 与 etcd，随机前缀。使用生成的业务 RPC 和取证 Handler，启动窗口由 Admission 夹具控制。当时的 `TestServiceNodeWorkBeforeAdmission` 普通与 race 单独通过。现行启动契约见 [TestServiceNodeWorkAfterAdmission](../server/node_test.go)。txgame 的 L2-C 普通 5 轮、race 3 轮和定向 vet 通过。与 L2-A、Gate、routing、建房及 duegame 关键用例联合普通及 race 各 1 轮通过，无标签普通对照通过。旧候选基线仍能复现。未切正式接线，未验证真实登录、任务消费、房间业务、跨进程发布或性能。

在快照的 `txgame/server` 下复验隔离对照。

```sh
go test -tags=tx_l2c -count=5 -timeout=75s -run '^TestL2C' ./services/tests/gamecluster
go test -race -tags=tx_l2c -count=3 -timeout=75s -run '^TestL2C' ./services/tests/gamecluster
go vet -tags=tx_l2c ./services/tests/gamecluster
```

<a id="l2-c-wiring"></a>
#### L2-C · 按 Actor 类型装配与首次绑定入口核对（2026-12-17）

目标契约见 [ADR 0002 第 4.1 节](adr/0002-service-lifecycle.md#allocation-contract)。保留生成的 [WithResolver](../../txgen/gen/templates/actors.go.tmpl) 和 [RPC 描述](../../txgen/gen/templates/protocol.go.tmpl)，不增加 Due 接口。下表是现有写入能力与迁移范围的静态核对，正式路径尚未切换。

| 现有入口 | 首次分配权限及目标接线 |
| --- | --- |
| [Gate](../../txgame/server/services/gate/registration.go) → [账号命令](../../txgame/server/services/gate/handler/ticket_resolver.go)与选角后准备 | 新建和选择角色使用 Account，登录及真实断线恢复使用 Role。分别交付两个引用工厂。恢复执行环境不重复登录 |
| [Game](../../txgame/server/services/game/resources.go) → [建角](../../txgame/server/services/game/handler/account.go)、[可靠任务](../../txgame/server/services/game/tasks.go) | CompleteCreation 和 StorageProbe 共用 Role 工厂。保留原任务确认及重试语义。Legion 没有首次分配入口，不能因已登记业务服务而自动开放 |
| [Sched 回调](../../txgame/server/services/sched/service.go) → Game | GlobalGameActor 和 ServerActor 各自装配，复用 [tasktarget](../../txgame/server/internal/tasktarget/identity.go) 校验。不能给整个 Game 服务开放创建权限 |
| [调度探针](../../txgame/server/tools/acceptance/sched-probe/main.go) → Sched | 非定向管理调用可首次绑定 GlobalSchedActor，只允许既定单例。直接 NID、回放、查归属和退出确认不新增绑定。同步 [Sched 集成](../../txgame/server/tests/integration/sched_test.go)、[邮箱测试](../../txgame/server/tests/integration/sched_mailbox_test.go)及 [内部 RPC 测试](../../txgame/server/services/tests/gamecluster/internal_rpc_business_test.go) |
| [Game 指定建房](../../txgame/server/services/game/modules/fightroom.go) | 新 RoomID 目前由 Game 直接 BindNode，应交给指定玩法节点原子认领。冲突不改投，原有房间查询、加入和操作继续仅定位 |
| [玩家进入已有房间](../../txgame/server/services/pvp/modules/room.go) | 使用玩家 UID 绑定已有房间的通信路径。沿用成员资格、BindActor、BindNode 及退出清理，不授予建房权限 |
| [Authority 与 Resources](../modules/actor/location/location.go) | 两个 `create=true` 分支都可在调用端直接写。当前实际首次分配使用 Authority，工作区未找到 Resources 的正式调用方。改造须同时封住两条写路径 |

**类型验证。** 快照中的 `l2c_target_test.go` 在准备 Account 时复现 `account=false role=true`。现用生成描述的完整 RPC 服务名选择本地准备方法，B 不借用元数据授予权限。快照中的 `l2c_contract_test.go` 在发送业务前检查激活，验证同一 UID 在 Work 复用同一归属和两个独立邮箱。另验证选角、角色进入、两种调度执行及调度单例访问。未开放的类型、服务不匹配和非法调度目标都在写入前拒绝。此处只验证接线，真实业务使用独立发号区间。

**指定建房的取舍。** 提前激活后，若调用方在发送 Create 前取消，生成引用返回 ResolveError，按指定 NID 解绑后空 Actor 仍驻留。[Create](../../txgame/server/services/pvp/handler/fightroom.go) 内的 ReleaseAbsent 没有执行机会。只绑定、延迟激活的对照在相同取消窗口无空 Actor，正常 Work 时 Create 激活并执行一次。但绑定后切 Busy 再调用，业务 RPC 到达，冷准备被拒绝，Handler 执行 0 次，归属仍在。现有[角色待确认占位](../../txgame/server/services/internal/fightroom/directory.go)有 5 秒期限，不能代替 Locator 清理。以上均为隔离对照，未将提前激活引入正式建房。

**原拟迁移顺序（暂停）**

1. tx 定位层保留单次成员快照，建议以显式的候选接纳回调替换 `Authority.Resolve` 的 `create bool`。没有回调时只定位，缺失且允许分配时调用一次，直接采用获胜 NID。保留正常退出核对和按旧 NID 解绑。Resources 保留本地读取语义，移除未接入的直接创建分支。同步调整公开接口调用方，不保留旧写入口作为兼容层。
2. tx 提供独立定向准备和服务级新增闸门，应用装配允许的类型及业务资格。先切换上表的驻留 Actor、探针及对应接入测试。核对 [Gate 夹具](../../txgame/server/services/gate/native_login_fixture_test.go)、[竞争夹具](../../txgame/server/internal/testsupport/placement/competition.go)与[应用装配测试](../../txgame/server/services/tests/gamecluster/formal_business_test.go)，区分故意预置归属的测试。旧快照断言改为写前拒绝，验证竞争、调用取消、未知结果、摘流与实际退出条件。
3. 指定玩法先验证仅绑定时能否在原有业务边界内收尾。按操作号处理未发送的占位，复核 Busy 拒绝、实际写入不明、同 NID 重复认领与迟到解绑，保持已存在房间及玩家接入不受影响。不能用超时推断未执行。闭环后移除临时对照与旧断言，再进入 L2-D。

**本轮复验。** tx 的 `modules/actor/location` 普通及 race 通过。txgame 的 `tx_l2c` 普通 5 轮、race 3 轮、vet 通过。带 `tx_l2a,tx_l2c` 的 Gate、Gate Handler、routing、Game 建房、Sched、任务目标和 duegame 七包定向普通及 race 各 1 轮通过，无标签普通对照通过。沿用本节单进程证据边界，未改正式 SPI、生成产物或 fork。

<a id="l4-logger"></a>
### 同进程重复启停的 Due 日志器竞争（由 L4 前移至交付 R2）

L2-B 在 tx 单独运行 `go test -race -count=1 -run '^TestServiceNodeRegistrationAndSelectionOrder$' ./server` 复现。[旧连接重拨](../../due-for-tx/internal/transporter/internal/drpc/client_conn.go)仍可能调用 [Warnf](../../due-for-tx/log/log.go)，当时与下一次启动时的全局记录器替换并发。[交付 R2](#delivery-r2) 已修复这条读写竞争。L4 再验证传输关闭后旧重拨任务的实际退出时点。

<a id="l1-review"></a>
### L1 · 退出入口与故障影响范围（2026-12-16，只读）

从 [txgame 正式入口](../../txgame/server/cmd/server/main.go)出发，以本机普通构建的 `go list -deps` 和三仓非测试源码交叉核对。实际依赖以 [go.mod](../../txgame/server/go.mod) 指向的 due-for-tx 为准。本机默认构建在三仓中涉及 178 个包。按 [EC-08](engineering-conventions.md#ec-08) 和 [EC-09](engineering-conventions.md#ec-09) 核对实际接线，区分可达路径和条件分支。未启动业务进程、注入故障或修改行为。

#### 审查发现

1. **P0 · Due 可以跳过进程收尾。** [Node 异步启动传输](../../due-for-tx/cluster/node/node.go)调用的 [gRPC Start](../../due-for-tx/transport/grpc/internal/server/server.go) 持续执行 Serve。运行中 Serve 返回非空错误也会走 [Fatalf → os.Exit(1)](../../due-for-tx/log/logger.go)，同进程服务没有机会排水或执行最终写回。另有条件路径，[tx 关闭组](https://github.com/ngnl47/tx/blob/9cdae07910e4c3138182b7977cfd0ed917bb2b2f/internal/framework/due_shutdown.go)调用 [Container.Serve(true)](../../due-for-tx/container.go) 跳过信号等待，但仍在 Close 之前写 PID。仅在配置了 `etc.pid` 且写失败时直接退出，当前模板未见启用。风险按可跳过已接纳工作的收尾分级，未观测到真实数据丢失。
2. **P1 · 局部失败升级为进程关闭。** [实例身份监听](../internal/framework/assembly.go)、[控制面 Serve](../modules/control/server.go)、[共享 RPC Serve](../modules/rpc/host.go) 和 [ReportFatal](../server/context.go) 汇入 [reportFatal](../internal/framework/server.go)。启动中取消并回滚，运行中首次报告异步调用 Stop，遇到延后关闭可再调用一次。[异常关闭分支](../internal/framework/shutdown.go)允许部分 Drain、Flush 和 CMod 排水错误累计后继续，跳过正常退出确认。三个内部故障入口均先同步写日志，共享 RPC 还持有 Host 互斥锁。日志阻塞可延迟报告或任务退出。
3. **P1 · 两套登记独立演进。** [tx 续租通道](../etcd/lease.go)意外结束即按失租处理，经[注册](../modules/discovery/etcd.go)和[运行身份](../modules/discovery/runtime.go)上报。目录 Watch 中断只使快照失效并重建。[txgame 装配的 Due 注册器](../modules/cluster/resources.go)另有[独立续租与重新注册](../../due-for-tx/registry/etcd/registrar.go)。若仅删除退出调用，恢复时可能按上次成功登记的 Work 状态重新发布。仅删除目录中的成员键也无法阻止本地接纳新业务。已结束的 tx 登记还会拒绝 MarkDraining，当前普通关闭可能在最终 Flush 前返回延后关闭。
4. **P1 · 现有排水会中断存量对局。** [控制面排水](../internal/framework/drain.go)调用 Server.Drain，触发 Node.Close（当时的 `server/cmod_node.go`） 和 [PVP 网络 Drain](../../txgame/server/services/pvp/network/server.go)。连接仍可发终局通知，后续输入已不再分发。仅保留套接字不能证明战斗继续。[现有 Actor](../modules/actor/lifecycle/entities.go)可在 Work、Busy 下本地复用，[新房间选择](../../txgame/server/services/game/modules/fightroom.go)只取 Work，但 [Due 通用路由](../../due-for-tx/internal/dispatcher/route.go)在没有 Work 时可回退 Busy。两者都不能单独作为通用摘流保证。

#### 入口与职责

| 入口或条件 | 当前作用域与边界 |
| --- | --- |
| 运维与宿主 | SIGINT、SIGTERM 或宿主取消 Run 上下文触发进程收尾。显式 [Stop](../server/server.go) 与 Run 复用同一轮关闭。控制面 Drain 和 WaitDrained 只发起、观察排水。直接调用 Stop 遇到延后关闭可保留资源供重试。正式入口收到 Run 最终错误会非零退出。 |
| 启动 | 参数、配置、监听、依赖装配失败可使启动终止。tx 在已装配阶段回滚。Due 的 [Gate](../../due-for-tx/cluster/gate/gate.go)、[Node](../../due-for-tx/cluster/node/node.go) 初始化、首次监听或注册、[Gate Linker](../../due-for-tx/internal/link/gate.go) 与 [Node Linker](../../due-for-tx/internal/link/node.go) 初建 Watch，以及[编解码](../../due-for-tx/encoding/codec.go)与[封包配置](../../due-for-tx/packet/packer.go)有 Fatal 分支。运行中 Watch.Next 出错则继续监听或结束该监听。 |
| 服务与后台任务 | txgame 正式业务未见直接调用 ReportFatal。[Login HTTP](../../txgame/server/services/login/service.go)、[Sched 管理入口](../../txgame/server/services/sched/service.go)、[指标监听](../metrics/listen.go)运行中异常主要记录本地失败。单连接关闭和 Actor 销毁只结束对应对象。 |
| 传输层 | [Due WS](../../due-for-tx/network/ws/server.go) 服务循环异常结束或 [KCP](../../due-for-tx/network/kcp/server.go) 接收循环遇到不可重试错误退出时，若仍持有当前监听，会关闭该监听及其连接。故障范围可达整个接入端口，无须整进程退出。etcd 失联本身不能证明 KCP 监听故障。 |
| 验收环境 | [clusterctl](../../txgame/cmd/clusterctl/clusterctl.py)发现子进程意外退出会离开托管作用域，触发其余进程清理。[停止程序](../../txgame/cmd/clusterctl/local_cluster.py)先发终止信号，等待 45 秒超时后强杀。仅 [txbench 诊断构建](../../txgame/server/cmd/server/profile_txbench.go)启用本机诊断后还可能因诊断监听错误触发 panic。L5 要区分首个故障、其他节点自行退出及工具清理。 |

#### 审查后分工

- L2 先确定本地拒绝新增归属的条件，核对旧路由和存量 KCP 输入。保留[失去身份即停止发号](../internal/framework/session_id.go)和[未确认退出不接管](../modules/actor/location/location.go)。已有对局能否继续由服务根据实际依赖判断，框架不识别具体玩法。恢复后的可选状态交 L3。
- L4 复用现有关闭所有权。运行期故障不得触发进程 Stop 或绕过收尾，启动失败仍能回滚。Due 将本地失败交给装配方，tx 和服务按职责限制受影响能力，宿主处理最终退出。优先移除可达的直接退出调用，不能仅替换日志输出端或吞掉 Fatal 后继续初始化。分开处理远端状态发布失败与本地排水、写回失败，不新增自动接管、重启或全局故障调度。
- 现行 [EC-08](engineering-conventions.md#ec-08)、[仓库约定](../AGENTS.md#排水故障与运维分工)和[生命周期测试](../internal/framework/server_lifecycle_test.go)仍保留失租自主退出语义。实施时同步迁移，保留启动回滚、并发收尾、[写回失败](../internal/framework/service_flush_test.go)与退出确认约束。L5-B 需用子进程和真实外部故障核实上述推导，不能只替换旧断言。

## 当前主线

[可观测性与存储重构](#delivery)和 [Actor 运行时 A4](#actor-runtime) 已按研发基线收口。[通信架构决策](#cluster-communication)、[单向基础设施选型](#communication-components)及 [Due 吸收](#da6)已交付。后续重构按 [U5 的依赖与交付边界](#cutover-order)分批验收。

- **当前接入。** tx 自主维护吸收后的运行时。接入与资源所有权见 [API 参考](api-reference.md#服务级-node-装配)和 [ADR 0005](adr/0005-due-absorption.md)。[Due 来源索引](due-fork-retention.md)、[N2 与 N3 历史计划](due-native-routing-plan.md)及 [N3 验收总表](../../txgame/docs/acceptance/n3-entry-map.md)仅用于追溯当时的职责和证据。
- **独立待办。** [跨语言通信协议与序列化](#protocol-serialization)优先接入 `pb-BD` 已验证的标准 Protobuf + D-K8s 方案，正式接入与 [Actor 自动回收与单节点容量](#actor-residency)均待排期。[生命周期专项](#node-lifecycle)保持暂停，后续复核 [L2-C 方案 B](#l2-c-wiring)、摘流、灰度与滚动发布设计。

文档只维护当前方案与仍有意义的证据，不保留退役原型和专属旧方案报告。新增 fork、协议或职责边界变更先评审。

<a id="actor-runtime"></a>
## Actor 运行时 A4 · 正式重构计划

**A4-A～F 已完成。** A1～A2 完成选型与边界研判，A3-A～D 完成隔离验证，A3-E 收口。目标见 [ADR 0003](adr/0003-actor-runtime.md)，[历史证据与限制](adr/0003-actor-runtime.md#evidence)不得代替正式回归。当前不调整线上协议、正式配置、生命周期专项或下方 RPC 研判排期。

| 顺序 | 主要仓库与工作 | 完成条件 |
| --- | --- | --- |
| A4-A | tx 文档。按 [EC-01](engineering-conventions.md#ec-01) 复核反例、[跨仓接口](adr/0003-actor-runtime.md#interfaces)与[删除清单](adr/0003-actor-runtime.md#removal) | 已区分框架保证、应用编排和试验前提。正式接线及运行验证留到对应批次 |
| [A4-B](#actor-a4-b) | due-for-tx。复现并修正 Node 过期零值与 Router 转交后访问原请求 | 已通过普通与 race 回归。两个正常退出入口与登记互斥复核，转交成功后旧栈不再访问原请求，失败仍能反馈并回收 |
| [A4-C](#actor-a4-c) | due-for-tx。静态 Kind、共享分派、单邮箱、只查与激活、实例停止及完成出口 | 已验证唯一实例、开工、满载、清队和换代。不引入首次空闲检查、业务接管回调或通用回收策略 |
| [A4-D](#actor-a4-d) | tx。接入唯一实例表、宿主核验、Call 完成和观测，收敛 lifecycle 与 call | 取消、迟到结果、panic、丢弃、Span、Procedure 排水和正常退出确认通过。复用 Node 计数，不另起等待体系 |
| [A4-E](#actor-a4-e) | txgen → txgame。核对方法权限、生成整包及应用装配，验证 Game / Pvp / Sched、Gate 登录恢复与 KCP | 七份 Handler 和支持文件可重复生成。先证明仅 Create 冷建及缺失语义，再删除分散清理。服务拆分与组合沿用原通信边界 |
| [A4-F](#actor-a4-f) | 四仓。依据替换证据移除残留旧路径，同步生命周期、路由、生成和接入文档。正式制品联合验收 | 同一组版本可构建，完成下表联合验收与差异复核。记录未验证边界，不把历史分批结果拼成当轮通过 |

A4-C～E 按依赖顺序连续适配，共同切换。中间批次按受影响模块验证并记录尚未适配的调用者，不交付半套接线，不为中间编译状态增加兼容层。

### A4-A · 2026-12-18 契约复核

- [房间入口](adr/0003-actor-runtime.md#admission)由业务装配决定。只有唯一建房方的 Create 可以激活房间 Actor，其他房间 Call、Tell、Gate 与 KCP 只取已有实例。Game、Sched 的授权激活不变。Pvp 对已确认缺失的查询、加入与离开保留各自结果，不能把网络错误当作业务拒绝。
- [创建与销毁](adr/0003-actor-runtime.md#retirement)由 Pvp 区分创建未完成与正常终局。非创建入口无权清理空实例。撤回两条未证明可由合法编排触发的房间 P1 推演。保留内核本代句柄、准入、实际退出和每次调用的结算保证。
- [A1、A3 反例复核](adr/0003-actor-runtime.md#counterexamples)区分合法交错、绕过托管入口、试验注入条件和业务约束。同步依赖由应用避免循环，发起方设有限期限。Gate 登录及恢复准备需补齐操作预算。保留隔离证据，不扩展为通用死锁检测或跨代补偿。

<a id="actor-a4-b"></a>
### A4-B · 2026-12-18 Due 正常退出与请求转交

- [Node 退出](../../due-for-tx/cluster/node/node.go)沿用原计数。旧 Kind 归零、新 Kind 已登记，以及 Close 读零后 Hang 期间成功提交 Proxy.Task，两种交错在修正前都能让 Close 带着计数 1 返回。现在 Close 与最后一次归还共用 `tryFinishClose`，在登记锁内复核零值并决定 Hang → Shut。锁不覆盖 Hook、任务和等待。Destroy 强制中断不提供正常排水证明。
- [请求转交](../../due-for-tx/cluster/node/context.go)改由串行分派方保存持有记录。原生池下曾复现 Router 读取与 Actor 登记 Defer 的竞争。强制同一地址复用时，旧栈曾提前执行新请求的 Defer 和 PostRoute，并把 UID/Seq 从 7/2 清成 0/0。当时的 `Actor.Next`（A4-C 已移至 [request.Next](../../due-for-tx/cluster/node/request.go)）写入前解除关联，失败时恢复，成功后由消费者切换 Actor、清空旧链。Task 保留原实现继承 Defer 的行为。事件广播仍投递副本。Handler 成功交付后停止使用原请求，业务自行决定拒绝后的反馈。
- 本轮先用临时编译探针固定上述两处退出交错，普通与 race 各三轮，修正前均提前退出，修正后均等待最后一项工作。[正式计数回归](../../due-for-tx/cluster/node/node_extra_lifecycle_test.go)、[请求回归](../../due-for-tx/cluster/node/request_ownership_test.go)和[事件回归](../../due-for-tx/cluster/node/node_extra_event_test.go)共七项，普通与 race 均以 `-cpu=1,4 -count=20` 通过。临时测试另核对同址复用两次、真实满邮箱超时和 Task 各一次，取出、清空和回池次数一致。控制复用只验证后果，不估算发生率。正式代码没有测试探针。
- 持有记录内嵌在各串行分派方，避免为每个 Actor 单独分配持有对象。现有 `BenchmarkActorQueueRoundTrip` 预热后对 request 和 event 各跑三轮，每轮 10,000 次，均为 0 B/op、0 allocs/op。该结果仅覆盖原生队列往返，不能外推到激活、业务 Handler 或整条链路。
- Due `./cluster/node` 构建、vet、全包普通与 race 通过。tx 的 Actor Call、Node 退出与 Procedure 排水顺序，txgame 的 Pvp 准备、Gate 错误反馈及 Trace 共 17 个顶层用例通过普通与 race。lifecycle 无独立测试，由 Pvp 接入覆盖。未变更协议、生成物、配置或业务编排。单邮箱停止、执行权换代和四仓制品联验仍按后续批次验收。

<a id="actor-a4-c"></a>
### A4-C · 2026-12-18 Due 静态装配与单邮箱

- [Kind](../../due-for-tx/cluster/node/actor_kind.go) 启动前按 Node 登记一次，方法默认仅本地可用，`Expose` 单独选择 Router 入口。共享 Handler 从 `ctx.Actor()` 取得实体身份，消息 UID 独立传递。直寻实体无需玩家索引，仅间接寻址显式绑定。入口负责验证来源，宿主和激活权限由接入层核验，房间编排留在应用。
- `Lookup` 只查，`Activate` 在同一实例表内返回本代与新建标记。Work 可新建，Busy 可复用，Hang 和 Shut 拒绝。删除 Processor、逐实例装配、独立函数队列、Actor.Invoke 和按 ID 销毁。Node 级 Proxy 任务和定时器保留。[单邮箱](../../due-for-tx/cluster/node/actor.go) 按入队顺序执行，普通请求满载即拒绝。独立调用只在已有期限内等空位，接纳后由消费者结算未开工、正常返回或 panic。旧句柄停止、投递、解绑与回复不会追随后继。
- **反例与修正**。原生旧句柄误停同 ID 后继，普通与 race 各三轮均复现。[换代与并发结算](../../due-for-tx/cluster/node/actor_runtime_test.go)逐条核对拒绝、执行和丢弃。[混合入口清队](../../due-for-tx/cluster/node/node_extra_scheduler_test.go)曾误将本地直投交给 Router 丢弃回调，改为仅共享 Handler，入口策略单独保存。自动停止最后一个空闲实例后，[Close Hook 的合法任务](../../due-for-tx/cluster/node/node_extra_lifecycle_test.go)曾被提前拒绝，普通与 race 各三轮复现。[Node](../../due-for-tx/cluster/node/node.go) 进入 Hang 时为关闭流程本身登记一次，Hook 返回后归还。所有正常退出统一通过最后一次归还复核。
- **本轮实测**。Due `./cluster/node ./errors` 构建与 vet 通过。普通与 race 各通过 119 + 7 个顶层用例。28 个重点用例分别以 `-cpu=1,4 -count=10` 通过普通与 race。其中六项装配、结算和关闭交错另以 `-cpu=1,4 -count=50` 通过普通与 race。预热后 request 和 event 各三轮 10,000 次 [邮箱往返](../../due-for-tx/cluster/node/actor_queue_regression_test.go)，均为 0 B/op、0 allocs/op。该口径不含激活、编解码、业务或网络。
- **切换边界**。tx 旧 `./modules/actor/call` 独立普通与 race 通过。实测 [lifecycle](../modules/actor/lifecycle/entities.go) 仍依赖 BaseProcessor、Spawn、BindActor、Next、Invoke 及动态注册，tx lifecycle / server 测试和 txgame 的 Game、Pvp、Sched 编译受阻。A4-D 迁移 tx 与 [server 测试](../server/node_test.go)。A4-E 迁移[模板](../../txgen/gen/templates/protocol.go.tmpl)、生成物、服务装配及相关夹具。未改业务、配置或协议，未运行四仓联合验收。

<a id="actor-a4-d"></a>
### A4-D · 2026-12-18 tx 宿主核验、调用完成与排水

- [lifecycle](../modules/actor/lifecycle/entities.go) 只保存 Kind 和宿主核验函数。复用 Due 唯一实例表，冷路径锁外核验后复查。只查不创建，只有 `Lookup` 返回 `(nil, nil)` 才表示确认缺失。实测 Busy 未命中曾继续查宿主并误报缺失，[Kind](../../due-for-tx/cluster/node/actor_kind.go) 统一准入后直接拒绝，热访问仍可复用。可选计数出口只在表内实际插入、移除时递增，[覆盖自停、换代和 Node 关闭](../../due-for-tx/cluster/node/actor_runtime_test.go)。移除 tx 实例表、逐实例装配和销毁等待逻辑。临时夹具抓取实际 `/metrics` 处理器，启动、创建并复用、自停、同 ID 重建、Node 关闭后的激活与移除累计值依次为 `0/0 → 1/0 → 1/1 → 2/1 → 2/2`，普通与 race 一致。
- **调用完成**。用临时 Go overlay 将旧 `Calls.Do/Handle` 接入真实 Due 邮箱。无期限等待遇 Handler panic 或开工前清队，实例退出后仍需额外取消才能返回，普通与 race 各三轮均复现。[call.Do](../modules/actor/call/call.go) 改用 `Actor.Submit` 和每次调用独立的单槽结果通道，删除 pending 表、本地 Seq、结果查找和调用方代结算。确认未开工才触发 `NotStarted`。取消只结束等待，提交后 panic 不回滚、不重投。[组合与拆分 RPC 夹具](../server/service_node_rpc_test.go) 直接交付解包后的请求。
- **观测与退出**。[Gate 入口](../modules/actor/call/call_test.go) 用真实 OTel SDK 核对拒绝、清队、成功和 panic 的根段结束。[真实 Node 回归](../server/actor_call_test.go) 核对宿主、排队取消、迟到结果、Handler 子段和 Mesh 等待、交接计时。关闸后拒绝新投递，已接纳根 Procedure 继续嵌套和提交后同步调用，复用 Node 等待及服务关闭流程，再 Flush、写回和确认退出。宿主目录与最终写回使用测试替身。
- **本轮实测**。tx 全模块构建通过。tx `./modules/actor/... ./server ./modules/txn ./metrics` 和 Due `./cluster/node ./errors` 构建、vet 及普通、race 通过，分别为 101、127 个顶层用例。tx 其中 9 项以 `-cpu=1,4 -count=10` 重复，普通与 race 各 180 次通过。相同 Due 邮箱下 [BenchmarkActorCall](../server/actor_call_test.go) 新旧各五轮 10,000 次，旧 `376 B/op、8 allocs/op`，新 `280 B/op、5 allocs/op`。仅测本地单次往返，关闭指标与 Trace，不含定位、编解码、网络和业务。
- **切换边界**。实测 txgame 的 Game、Pvp、Sched 构建仍受[旧装配](../../txgame/server/internal/routing/entities.go) 和[生成代码](../../txgame/server/gen/cmd/account_handler.go) 中 `lifecycle.Actor`、旧 `New`、`call.Calls` 阻塞。A4-E 迁移模板、生成物与应用入口，再验证实际权限、期限和房间收尾。本轮未变更 txgen、txgame、正式配置或网络协议，未执行 A4-F 联合验收。

<a id="actor-a4-e"></a>
### A4-E · 2026-12-18 静态方法装配与应用接入

- **生成边界**。切换前旧产物依赖 `call.Calls`、`lifecycle.Actor`，无法与 A4-D 编译。[模板](../../txgen/gen/templates/protocol.go.tmpl)按 Kind 一次登记共享方法，按实际来源区分 Gate、直连、内部 Tell 和本代 Post。Mesh 解包后将方法、目标和强类型请求一次交给应用。移除本地 Seq、私有直连编号和内部请求二次 BON 中转。线上 Route、Seq 和 DTO 保持原约定。
- **应用装配**。[Game](../../txgame/server/services/game/binding.go) 和[合法调度单例](../../txgame/server/services/sched/service.go)允许按需激活。Role 按 UID，房间大厅入口按本代玩家绑定。保留单实例邮箱容量 1024。[Gate](../../txgame/server/services/gate/control.go) 为登录和恢复的准备步骤设 10 秒期限，保留断连取消。Game 操作继承短父期限。
- **房间权限**。[内部 Create](../../txgame/server/services/pvp/binding.go)独占冷建权。只有核验宿主且复查确实缺失才执行[应用结算](../../txgame/server/services/pvp/handler/fightroom.go)。[实际目录](../../txgame/server/services/pvp/create_cleanup_integration_test.go)覆盖在途建房查询、匹配 pending 的拒绝、重复创建和原实例保持。[内部 Act](../../txgame/server/services/pvp/actor_integration_test.go)可先于大厅进入，迟到投递拒绝。用激活计数差值核对非创建入口零激活。
- **收尾**。[满载拒绝与排队取消](../../txgame/server/services/pvp/admission_actor_test.go)只停止本次新实例，等待方取消后仍须消费者确认未开工。已开工由首次创建入口判定执行器是否接管。用目录确认错误注入核对原实例仍可查询。回收后旧句柄不能停止后继或解除新绑定。[KCP](../../txgame/server/services/pvp/battle.go) 只查，不再从返回路径回收。正常收尾沿用业务 OnEnd，停服仍等 Node 和 Flush。
- **本轮验证**。txgen 含客户端投影的定向普通与 race 各通过 111 个顶层测试。两次生成逐文件 SHA-256 一致，覆盖 txgen 的 `tests/output` 55 文件和 txgame 的 `server/gen` 194 文件，后者只有七份 Handler 变化。txgame 服务端整包构建、测试编译及两仓定向 vet 通过。txgame 定向普通与 race 各通过 165 个顶层测试（按名称去重，不含隔离夹具），覆盖真实 Gate 登录恢复、Tell 入队后 Call 顺序、KCP、Trace、[多 Actor 退出和 Procedure 排水](../../txgame/server/services/tests/gamecluster/formal_shutdown_test.go)、[Sched 独启和两种组合装配](../../txgame/server/tests/integration/sched_mailbox_test.go)。崩溃子进程入口单独枚举时跳过，父用例实际启动并通过。未开工、目录确认、预检后结束与销毁等待四项另以 `-cpu=1,4 -count=5` 重复验证。旧 M6-E3 夹具改用窗口外的后继 Ping 确认顺序，仅跑关闭 Trace 的短轮。
- **证据边界**。使用本机依赖及 Go 测试进程，目录确认错误为定点注入。未进行正式制品跨进程联合验收、资源基准或容量测试。A4-F 单独确认，当前不得拆开发布依赖 A4-C～E 的仓库。

<a id="actor-a4-f"></a>
### A4-F · 2026-12-18 四仓联合验收

- **旧路径与接入**。按 [ADR 删除条件](adr/0003-actor-runtime.md#5-替换与删除条件)复核。Actor 不再持有 Task 队列、动态路由和本地 Seq 等待表。保留 Node 自身任务及退出计数。原归属恢复用例先因缺少实体激活标记失败，修复 [Due Debug 起止记录](../../due-for-tx/cluster/node/actor.go)后同包复验，未增加业务消息日志。
- **同版验证**。四仓定向普通和 race 各通过 513 个顶层测试，生成夹具 55 个文件和服务端 194 个文件无漂移。普通 test 包分批通过 12 个跨进程场景，含拆分、Pvp 与 Game 合启、归属恢复、房间终局、排水及补齐输入后复验的配置发布。项目级构建和定向静态检查通过。
- **存储与退出**。正式装配覆盖执行中 Procedure、失败重试和耗尽保留。跨 Game 读回奖励与等级，修订递增且原排期不变。600 秒自然到期后停服前已读到 MongoDB 新值，停服后复读一致，Dirty Index 归零。Debug 标记、drained 和等待超时均不能替代退出与落库证据。
- **成本与范围**。六轮交替对照，处理过一次 Ping 的 Role 驻留增量中位数下降 35.9%，每实例仍有一个 goroutine。Tell 分配基本不变，Mesh 服务端 Ping 每次减少约 920 B 和 12 次分配。详见[验收报告](acceptance/actor-runtime-a4-f-20261218.md)。本轮不调整容量、协议、部署配置，不启动通信收敛或生命周期专项。

<a id="actor-acceptance"></a>
### A4 验收矩阵

缺陷先在受支持的原路径确认触发条件，再验证修正。新契约按下表验证可观察结果。仅靠绕过入口或违反编排约定的反例，不列为框架阻塞项。核对实际终态，不以等待超时、跳过或测试进程结束作为退出证据。

| 批次 | 关键用例与判据 |
| --- | --- |
| B · 退出与请求所有权 | 跨 Kind 归零后新登记、Hang 合法 Task、原生池竞争和受控同指针复用。工作未结束时 Close 不得返回。新请求身份、Defer、PostRoute、缓冲和回池次数正确 |
| C · 内核 | 只查不创建，区分确实缺失与拒绝。并发激活唯一，能区分新建与复用。验证首包、Busy 热访问、Hang 拒绝、热点隔离、满载自停、重复停止、写者取消和同 ID 换代。旧句柄不能影响后继，逐条核对拒绝、执行或丢弃一次 |
| D · 调用与排水 | 无期限底层调用遇清队或 panic 也能返回。排队取消不执行，已开工可迟到提交，提交后 panic 不回滚或重投。节点等实际退出，已接纳 Procedure 内部嵌套和同步后续完成。入口失败、丢弃和成功均结束 Trace |
| E · 接入与期限 | 验证真实宿主核验、同 ID 异 Kind、首次进入大厅前的合法 Act 和迟到 Tell 拒绝。复核 [Tell → Call 顺序](../../txgame/server/services/tests/gamecluster/native_delivery_test.go)、Post 旧句柄、KCP 认证、Gate 登录恢复、Sched 单例。确认短父期限、等待取消与实际退出边界 |
| E · 房间入口 | 有效房间始终由原实例承接。缺失时非创建入口零激活。验证在途 Create 前 Membership 返回未找到且不撤销占位、[已知拒绝只释放匹配的 pending](../../txgame/server/services/internal/fightroom/directory_test.go)、重复 Leave 及[离开重绑](../../txgame/server/services/pvp/modules/room_binding_test.go)。错宿主、停止、满载、超时不得伪装为缺失 |
| E · 房间收尾 | 新建后投递拒绝、调用方先离开且消费者跳过、建房失败均不泄漏。已有实例上的重复创建失败、建房成功后目录确认失败不得误停。迁移 [KCP 预检后结束](../../txgame/server/services/pvp/admission_actor_test.go)用例，核对不再创建。正常终局等通知和连接回收，停服核对 [Flush 等待](../../txgame/server/services/pvp/service_test.go) |
| F · 联合验收 | 四仓定向普通、race 与生成一致性分列。真实定位、拆分与组合进程、登录恢复、建角、建房、上下行及正常退出。复核 [正式排水](../../txgame/server/services/tests/gamecluster/formal_shutdown_test.go)、同步 Fusion 提交、Redis 与 MongoDB 读回，未确认收尾不得宣告交接成功。同条件对比驻留、激活销毁、排队对象占用、常态消息与 RPC 分配，不外推云端容量 |

<a id="cluster-communication"></a>
## 集群内部通信 · C5-E 选型已收口

**2026-12-19 采用 [ADR 0004](adr/0004-cluster-communication.md) 的 GD 方案。** tx 和 Due 按同一团队的长期维护范围评估。普通投递使用 Go net，静态 Actor 路由在满足准入条件时直接尝试入邮箱。需要远端确认或业务结果的调用使用 grpc-go Unary，运维 Control 独立。只交付一种数据通道。SD 的适用条件及重评依据保留在 [ADR 证据与取舍](adr/0004-cluster-communication.md#evidence)。

**[通信头与业务正文解耦](adr/0004-cluster-communication.md#wire)。** 单向内核解析必要的二进制通信头，路由适配读取业务包头，正文由收发端按生成契约编解码。保留 BON 与客户端协议，暂缓 TTHeader。选型时未定的线格式和预算由 [GD1-D](#gd1) 给出验证候选，生产默认值仍待验证。现行 [EC-09](engineering-conventions.md#ec-09) 及 [tx 接入契约](api-reference.md#服务级-node-装配)在正式切换前继续适用。

| 选型时的正式路径 | 吸收后正式重构的目标 |
| --- | --- |
| Due DRPC 的 Gate 上下行、事件、Actor Tell 及确认命令 | 普通投递走有界单向通道，按 [操作完成条件](adr/0004-cluster-communication.md#completion)拆出确认命令 |
| Due Mesh Actor Call 与 tx Shared RPC Host 跨 Gate 会话控制 | 按服务实例寻址，业务 Unary 宿主的作用域按 [U4](domain-model.md#communication)更新。保留 Actor 和会话各自的授权、准入与结果语义。支持无需 Actor 的实例定向业务 RPC |
| tx Control RPC | 继续独立提供生命周期与运维控制。负载快照、预占及容量分配留给 [Fleet 与 Allocation](adr/0002-service-lifecycle.md) |

### 隔离证据与验收边界

**C3～C4-B。** C3-E3 的 A（精简 DRPC）与 B（单向投递加 Unary）对照了 Node → Gate 的普通投递和回执处理。C3-F2 只在发起端换用 Netpoll，未比较收发两端重新分工的方案。C4-B1～B3 的缓冲所有权、实例换代、局部顺序和慢目标隔离用例可用于其他候选。这些局部用例须在正式内核复验。

**C4-C～C5-C1。** 沿实际收发路径拆解成熟组件，对照异步 Unary、Stream 与网络基础库组合。C5-A 验证同宿主下分离数据与结果连接能隔离特定停写和流额度竞争。C5-B 在各 Gate、Node 各自的宿主上接入 Bind、Subscribe、确认 Push 和 Publish，验证了接纳、部分成功和回执中断的差别。以上均为隔离证据。C5-C1 将宿主所有权、协议和监听端口分开决策。通信按服务实例寻址，不持有长期 Actor 句柄，不代替 Fleet 或实体分配。独立运维 Control 保留。

**C5-C2 本机隔离证据（2026-12-19）。** 先复现旧接法重复注册同名服务、旧批次超出默认接收限制。SD 普通投递独立承载必要投递字段与现有业务包，去掉旧 DRPC 编解码。Gate、Game、房间 Node 共同登记在一个 Unary 宿主，SD 仅注册一次 Feed，建流时选择接收入口。64 条各 80 KiB 的受控队列拆为 51 和 13 条，回环 TCP 按序实收。另验分段缓冲、共享正文、满载与并发关闭。共享 Server 通过实验性 InTapHandle 结束空闲流，分离数据 Server 可独立停流并等待流处理退出，多一个监听端点。两者均可保留受控窗口中的在途 Unary 回执，强停仍会中断等待。

隔离目录 `tx-artifacts/c5-c2-20261219`，按 Go 1.27.0、grpc-go v1.83.1、GOMAXPROCS 1 和 4 执行 40 个测试进程，普通和 race 各 60 次顶层用例执行通过，包含预期失败现象的断言。使用回环 TCP、Redis、etcd 及登录夹具。批次和队列额度仅用于验证。未运行整进程持久化收尾、四仓全量或云端容量验收。未切换正式接线。

**C5-D 已完成。** 对照 SD 分离部署和 GD，统一正文尺寸、发送预算及实收口径。首条立即发送，只合并已有积压，不等时间或数量凑批。每组固定尺寸实收 645,120 条，混合完成 49,152 个 Ping 往返。64 B 和 1 KiB 定速样本每组各档均在窗口内收齐 16,000 条。两组满足这些本机样本，GD 在 12 对混合样本中新增堆分配均较少。隔离记录见工作区 `tx-artifacts/c5-d-20261219/`，含六轮交错、定速、普通及 race 回归和分配画像。尚未完成正式制品、完整退出持久化或[大厅集群容量](client-protocol-txbot-plan.md#lobby-capacity)验收。

**C5-E 已完成。** [单向内核](adr/0004-cluster-communication.md#kernel)、[迁移保留清单](adr/0004-cluster-communication.md#retain)和[替换删除条件](adr/0004-cluster-communication.md#remove)已确定。该次选型未移植原型、改变正式接线或配置，也未提前删除旧实现。

<a id="communication-components"></a>
## C6 · 单向通信基础设施已收口（2026-12-20）

**N1** 为 Go `net`、有界 channel、每条内部连接的常驻写协程与断开监视读协程。**N2** 为 CloudWeGo Netpoll 单分片 `ShardQueue` 与断开回调。选定 N1 承担 GD 的单向投递，N2 仅保留为实验对照。选择依据见 [ADR 0004](adr/0004-cluster-communication.md#component-evidence)。需要结果的操作仍按目标架构使用业务 Unary，运维 Control 保持独立。现行通信接线未切换。

<a id="c6-a"></a>
### C6-A · 职责拆解已完成（2026-12-19，只读）

标准库接管 TCP、拨号、读写期限、分段写和关闭。tx 定义[通信头](adr/0004-cluster-communication.md#wire)、寻址、局部顺序、有界准入、使用权和连接退役。普通投递只确认本地接纳，省去传输请求号、等待表、逐条超时、回执队列和跨代恢复。接收侧复用 [Actor 与 SID 准入](adr/0004-cluster-communication.md#completion)，读循环不执行业务 Handler。客户端请求序号、SID 回放和可靠任务独立。

**复用范围。** [现有封帧](../../due-for-tx/internal/transporter/internal/protocol/deliver.go)可在独占正文前预留空间，[多 Gate 广播](../../due-for-tx/internal/link/gate.go)可共用只读正文。[封包](../../due-for-tx/packet/packet.go)与 [WebSocket 写出](../../due-for-tx/network/ws/writer.go)也使用 Due 缓冲，替换通信时仍需保留相应能力。参考实例缓存的退役分工（现由[实例客户端](../modules/rpc/client.go)承接），在连接实际接纳处核验本代资格。

**实现参考。** 定宽字段、预读与短读可分别复用 `encoding/binary`、`bufio.Reader` 和 `io.ReadFull`。有界 channel 只限制排队条数，单独使用 [TryAcquire](https://pkg.go.dev/golang.org/x/sync/semaphore#Weighted.TryAcquire) 也不能替代本代准入与结算。[DialContext](https://pkg.go.dev/net#Dialer.DialContext) 成功后，取消拨号上下文不能中断已建立连接上的握手或慢写。

<a id="c6-b"></a>
### C6-B · 组件筛选已完成

[bufiox](https://pkg.go.dev/github.com/cloudwego/gopkg/bufiox) 等读写组件可管理分段与借用，无法独立结算多目标使用权。按地址清池也无法封闭已取走的旧句柄。C4-D2 的 Netpoll 接法在进入 Flush 时归还额度，tnet 接法在写返回后仍可能有库内积压。因此 C6 统一核算在途字节，保留能同时接管调度、合批与断开通知的 Netpoll 组合，对照标准库常驻与按需写者。按[成熟依赖替代评估](architecture_audit_standard.md#成熟依赖替代评估)比较实际适配与升级成本。

<a id="c6-c"></a>
### C6-C · 隔离验证已完成

2026-12-19，Go 1.27.0、darwin/amd64、回环 TCP。工作区仓库外 `tx-artifacts/` 下列各目录保存说明、原始记录与 `RESULTS.md`。各轮改变的变量不同，执行数按原始口径分别列出。

| 阶段及归档 | 选定契约与关键证据 |
| --- | --- |
| C6-C1 · `c6-c1-20261219` | [按来源管理缓冲](adr/0004-cluster-communication.md#buffer-ownership)。独立字节只读共享，池块单目标移交、多目标复用已有计数，借用期不足才复制。普通与 race 各 30 次顶层契约执行通过，覆盖拒绝及慢端归还 |
| C6-C2 · `c6-c2-20261219` | [单队列、单写者、即时批写](adr/0004-cluster-communication.md#send-scheduling)。不等待时间或数量凑批。按目标计入冷建连、排队及在途条数与字节。主对照普通与 race 各 162 次顶层契约执行通过，含原生反例。慢端占满试验额度后拒绝第 9 条，快端收齐 9 条 |
| C6-C3 · `c6-c3-20261219` | [握手、断开、退役与关闭](adr/0004-cluster-communication.md#connection-lifetime)。写者异步拨号，握手后一次阻塞读。目录确认摘除或换址先封旧句柄，再发布新视图，最终等所有代结清。主矩阵 N1 普通与 race 各 12/12 个进程通过，N2 普通 12/12、race 8/12 |

**N2 未通过项。** macOS、`GOMAXPROCS=1` 的 race 构建中有 4 个换代相关进程触发 Netpoll v0.7.2 的 `poll_default_bsd.go:105` panic。独立监听交替探针 3 次复现，简化同址重连探针通过。未报告数据竞争，未定根因，不外推 Linux。

**证据边界。** C6-C3 使用真实 [ServiceDirectory](../modules/discovery/directory.go) 和构造的快照，握手只核对试验服务端标识，未接入 etcd Watch。试验额度、批上限及连接数不进入默认配置。短读、部分写失败、最终帧及真实目录接线留给[正式重构](#communication-cutover)验收，容量按[大厅验收计划](client-protocol-txbot-plan.md#lobby-capacity)另证。

<a id="communication-review"></a>
## feature/cluster-communication · 选型收口审查（2026-12-20）

**选型与迁移设计可交付。** 对照各自本地主线，tx 的差异限于文档，txgen、txgame、due-for-tx 无配套代码差异。正式制品仍使用 DRPC、Mesh、跨 Gate 会话 RPC 和独立 Control。此次未切换运行时、生成协议或生产配置。

| 复核项 | 结论及证据边界 |
| --- | --- |
| 通信职责与组件 | [GD 与 SD 的同口径对照](adr/0004-cluster-communication.md#evidence)支持选择 GD。[N1 与 N2](adr/0004-cluster-communication.md#component-evidence)保留资源取舍及 N2 在 macOS 的未通过项。复核既有隔离记录，未重跑。定速投递实收、混合 Ping 往返和正式大厅 P99 分开判断 |
| 迁移前提 | [DA2～DA3](adr/0005-due-absorption.md)明确包依赖、资源所有者、跨仓切换与删除条件。下方六模块检查仍在旧工作副本存在时进行，不能替代 DA6 |
| 遗留风险 | [旧 DRPC 满载关闭与 UID 确认推送](adr/0004-cluster-communication.md#retain)保留反例，隔离修复未进正式路径。[L1 的退出风险](#l1-review)仍适用。按 [DA6 阻塞条件](#da6)复核迁移影响 |
| 尚待验证 | 最终帧、命令覆盖、真实成员变化与退出交付留到 [GD 正式验收](#communication-cutover)。[大厅容量目标](client-protocol-txbot-plan.md#lobby-capacity)是后续判定口径，现有发流工具与模板仍待适配 |

<a id="due-absorption"></a>
## Due 吸收 · DA6 独立验收已通过

**独立 `feature/due-absorption`。** 采用 [ADR 0005](adr/0005-due-absorption.md#decision) 的方案 B。DA2 确定[服务装配](adr/0005-due-absorption.md#assembly)及[资源作用域](adr/0005-due-absorption.md#ownership)，DA3 确定[包与公开接口](adr/0005-due-absorption.md#packages)及[迁移分类](adr/0005-due-absorption.md#scope)。保持现行通信、Actor、会话、存储和客户端协议，暂不切换 GD。

**2026-12-20 迁移前基线。** 切换后依赖见 [DA4-C](acceptance/due-absorption-da4-c-20261220.md#deps)，移除旧依赖见 [DA4-D](acceptance/due-absorption-da4-d-20261220.md#deps)，最终制品见 [DA6](#da6)。Go 1.27.0，darwin/amd64。在各模块执行 `GOWORK=off GOPROXY=off go list -mod=readonly -deps -test ./...`，按 Due 包导入路径去重，另查正式入口。共 85 个包，涉及根模块和 29 个嵌套模块中的 7 个。数量用于核对遗漏，不能直接决定保留哪些实现。

| 模块 | 含测试的 Due 包数 | 单独核对的入口与迁移注意事项 |
| --- | ---: | --- |
| tx | 69 | [Node 网络回归](../server/node_network_test.go)依赖 TCP。保留 Actor、定位及排水回归 |
| tx/prototypes/due-registry | 26 | [重连与注销回归](../internal/discovery/membership/registry_test.go)已迁入主模块。DA4-D 移除独立模块，保留[历史对照与复跑说明](../prototypes/due-registry/README.md) |
| txgen | 56 | 生成器入口本身不依赖 Due。[模板](../../txgen/gen/templates/actors.go.tmpl)、[受管输出](../../txgen/tests/output/cmd_shared/support_actor_refs.go)、[夹具](../../txgen/tests/testdata/native/selected_routes.go.txt)及[临时编译](../../txgen/tests/generated_compile_test.go)仍需切换 |
| txgame/gen | 0 | 通过 txgen 导出三端产物，生成器依赖图无法证明生成代码独立 |
| txgame/server | 85 | 普通及 `txbench` 标签 server、server-merge 各 83。保留工具和[测试专用 TCP](../../txgame/server/services/game/handler/native_notify_test.go) |
| txbot | 52 | txbot、txbench 各 52。覆盖 WS、KCP、[RSA 握手](../../txbot/modules/transport/kcp.go)及回放 |

迁移前生产入口涉及 `registry/etcd`、`locate/redis`、`transport/grpc`、`network/ws`、`network/kcp`、`crypto/rsa`，另有测试使用的 `network/tcp`。迁入 fork 自有回归时还要核对测试辅助包、构建标签和 [Lua 嵌入文件](../../due-for-tx/locate/redis/bind_node.go)。

<a id="da4"></a>
### DA4 · 核心迁入与跨仓切换

| 批次 | 工作及完成标准 |
| --- | --- |
| DA4-A 冻结基线，已完成 | [迁移前报告](acceptance/due-absorption-da4-a-20261220.md)固定来源与许可、模块和制品依赖、能力归属及用例。15 组构建通过，普通与 race 各通过 1,355 项。保留[空目录生成差异](acceptance/due-absorption-da4-a-20261220.md#4-生成与协议)、[排水与持久化判据](acceptance/due-absorption-da4-a-20261220.md#6-排水与持久化判据)及[存量风险](acceptance/due-absorption-da4-a-20261220.md#7-已知问题与未验项) |
| DA4-B1 基础类型、缓冲与协议，已完成 | [迁入报告](acceptance/due-absorption-da4-b1-20261220.md)记录内部可见性、客户端包头与 DRPC 命令字节对照、共享与释放语义。未切换正式收发 |
| DA4-B2 网络与登记定位，已完成 | [迁入报告](acceptance/due-absorption-da4-b2-20261220.md)记录 WS、KCP、回归所需 TCP、握手、端点、登记和定位。普通与 race 各 50 项通过，修正注销等待失租重建的问题。保留组装方的心跳、地址与共享资源关闭约束 |
| DA4-B3 传输，已完成 | [迁入报告](acceptance/due-absorption-da4-b3-20261220.md)记录两项旧版缺陷的复现和修复、DRPC 投递顺序与请求关联、回执接续和关闭、Mesh 定向解析与停服。普通与 race 各通过 Due 442、tx 65、应用 6 项，分仓统计 |
| DA4-B4a Link、成员分派和位置视图，已完成 | [迁入报告](acceptance/due-absorption-da4-b4a-20261220.md)记录首次绑定、摘除与退出确认、条件清理、UID 确认推送及连接所有权。tx 普通和 race 各 87 项通过。首次分配仍归 location，Link 只维护本地视图 |
| DA4-B4b Gate、Client 与会话委托，已完成 | [迁入报告](acceptance/due-absorption-da4-b4b-20261220.md)记录接入、拒绝、事件顺序、短断绑定、SID 邮箱委托、失败观测与关闭。tx 普通与 race 各 169 项通过。临时应用副本的 Gate 25 项、Pvp 网络 7 项单列 |
| DA4-B4c Node、Actor 与静态分派，已完成 | [迁入报告](acceptance/due-absorption-da4-b4c-20261220.md)记录单邮箱、准入和完成、实例隔离、绑定计数、挂起与退出等待、Mesh 和观测。tx 定向普通与 race 各 237 项通过，含新 Node 16 项。原宿主与临时适配单列 |
| DA4-B4d 内核联合验证，已完成 | [联合验证报告](acceptance/due-absorption-da4-b4d-20261220.md)记录真实 Client 往返、请求归还及宿主排水。普通与 race 各 261 项通过。失败时保留依赖，正常退出后独立领取原任务写入 MongoDB。正式接线已复验 [Hang 登记失败不阻断写回](acceptance/due-absorption-da4-b4d-20261220.md#handoff) |
| DA4-C 成套切换，已完成 | [切换报告](acceptance/due-absorption-da4-c-20261220.md)核对宿主与借用视图、登记错误与排水失败分流、旧 CID 释放及持久化顺序。tx 公开契约与 [txgen 模板](../../txgen/gen/templates/protocol.go.tmpl)、两套受管输出 `cmd` / `cmd_shared`、原生夹具及临时编译一起切换。通过[服务端与 TS 导出](../../txgame/gen/export-txgame.sh)和 [Go 客户端导出](../../txgame/gen/export-txbot.sh)重新生成，适配 txgame、txbot 和工具。保留跨仓执行断言，禁止手改生成物 |
| DA4-D 等价检查，已完成 | [验收记录](acceptance/due-absorption-da4-d-20261220.md)覆盖空目录导出与历史残留、命令与路由、五模块依赖和正式制品。宿主直接协调单次关闭和原 Hook 等待，保留写回与注销失败证据。移除 Due 日志桥，通信配置按本次启动读取，补齐 Gate 内部地址接线。普通与 race 各通过 1,153 项 |

DA4-B 各步将依赖[私有类型](adr/0005-due-absorption.md#packages)的构造与释放代码一并迁入，保持原创建次数与启停时机。禁止在一个正式进程装入两套内核。DA4-B 与 DA4-C 可分步开发，按同一组源码交付。依赖合并时单列 grpc-go、go-redis 等版本变化。不能将新生成物单独搭配旧内核。需要回退时恢复配套源码和制品，不能据此回退已确认数据。

<a id="da5"></a>
### DA5 · 装配与资源所有权收敛

| 批次 | 工作及删除条件 |
| --- | --- |
| DA5-A 资源接管，已完成 | [验收记录](acceptance/due-absorption-da5-a-20261220.md)覆盖 Login 单启、Gate 无隐藏 Node、组合部署共享 Cluster（当时的 `server/cmod_cluster.go`） 与独立 NID、定向探针及退出后归属。修复 Locator 停止后仍可能交付积压事件，验证 Watch、连接和借用资源的收尾顺序 |
| DA5-B 服务声明，已完成 | [验收记录](acceptance/due-absorption-da5-b-20261220.md)覆盖五种服务、直接依赖与越权拒绝、未选配置、回滚和重启。[清单](../../txgame/server/internal/app/registrations.go)直接组合服务，移除 Assembly、项目 Cluster Provider、NodeFactory、NodeSpec 及手工退出接线。区服目录按消费者打开，Gate 管理邮箱，Game 绑定任务处理器。 |
| DA5-C 全局状态与关闭，已完成 | [验收记录](acceptance/due-absorption-da5-c-20261220.md)覆盖 Packet、通信模式、动态端口、共享日志、Mesh panic、观测身份与[关闭契约](adr/0005-due-absorption.md#lifecycle)。启动时配置发布与 Stop 读取共用宿主锁，过早排水明确失败，启动成功后可重试。握手读帧额外 8 字节为存量差异，保留原协议行为 |

<a id="da6"></a>
### DA6 · 无旧仓独立验收已通过

在独立目录只放配套交付仓库，排除 `due-for-tx`、工作区替换和历史生成缓存。逐项记录版本、命令、结果及未覆盖项，普通、race、真实依赖与多进程证据分列。

| 检查 | 通过条件 |
| --- | --- |
| 依赖与生成 | 逐模块核对依赖图、生成输入、夹具、工具与构建脚本，无旧仓或远端 Due 回退。重跑 DA4-D。验证 macOS 开发入口、Linux amd64/arm64 目标构建、普通与 txbench 标签以及 server-merge、txbot、txbench。跨平台编译与运行结果分列 |
| 正式接入 | 以同版普通 test 制品验证五种服务拆分和组合、登录与恢复、旧 CID 隔离、SID/Ack 回放、订阅、WS 与 KCP 互通、Trace 与实例身份。验证 Actor 首次绑定、满载、换代、Tell/Call 及普通和确认投递的失败与部分成功 |
| 实际退出 | 复核[定位与收尾顺序](../server/node_location_shutdown_test.go)、[关闭失败](../server/service_node_shutdown_test.go)、[已开工 Actor](../../txgame/server/services/tests/gamecluster/formal_shutdown_test.go)及异步 Submit。核对资源释放、退出确认与注销结果。超时不重复排水，不提前释放依赖 |
| 持久化 | [受控失败](../../txgame/server/internal/writeback/process_shutdown_test.go)检查未确认项有限重试与耗尽失败。按 [A4-F](acceptance/actor-runtime-a4-f-20261218.md)完成一次跨 Game 读回，旧 Game 的 Redis 提交由新 Game 延续，保留原 Save 排期，核对到期写回、MongoDB、修订、Dirty Index 及停服后读回 |

**交付阻塞条件。** 新增或加重的数据安全、语义及资源回归，旧仓依赖、生成漂移或必需验收缺证均阻塞吸收交付。单独复核 [Due Fatalf 跳过收尾](#l1-review) 的 P0 路径。若已确认成功的关键数据仅驻内存且不可恢复，阻塞对应部署。接管日志或 Container 时须传回失败，禁止吞错继续启动。其他存量风险保留复现及责任阶段，不借此恢复整个生命周期专项。

**[DA6 验收记录](acceptance/due-absorption-da6-20261220.md)** 包含输入与制品摘要、回归清单、原 Fatalf 复核和未覆盖项。原仓只保留历史，[接入契约](api-reference.md#服务级-node-装配)与[来源索引](due-fork-retention.md)已更新。Linux 仅交叉构建，本次未验证云端容量。后续设计与计划见 [U1～U5](#ubiquitous-language)。

<a id="ubiquitous-language"></a>
## 限界上下文与统一语言研判 U1～U5 · 设计与分批计划已完成

**交付范围。** [框架术语表](domain-model.md)维护术语、对象关系与生命周期，[设计总览](design.md#model-evolution)按实际场景图解。当前分支不迁移组件、不做全库改名，不调整接口、配置、协议或生成物。正式接入仍以 [DA6 基线](#da6)为准。

| 阶段 | 交付物 |
| --- | --- |
| U1 现状盘点 | 沿声明、登记、接入、投递、执行与收尾核对[旧称对照](domain-model.md#names)及[历史来源](due-fork-retention.md) |
| U2 限界上下文 | 分清[进程、服务实例、端点与登记](domain-model.md#topology)，分别确定[通信与定位](domain-model.md#communication)、[本地执行](domain-model.md#execution)、[玩家接入](domain-model.md#access)的边界 |
| U3 职责复核 | 用[五种服务](design.md#instance-assembly)及[自定义 CMod](domain-model.md#assembly)复核装配、授权、资源作用域与[关闭依赖](design.md#instance-lifetime) |
| U4 统一语言 | 上述结论汇入一份术语表，按 [EC-01](engineering-conventions.md#ec-01)统一命名，按 [EC-02](engineering-conventions.md#ec-02)明确部署一致性。目标图和现行图分列，尚无运行时切换或验证结论 |
| U5 分批衔接 | 明确以下[重构顺序](#cutover-order)、跨仓切换点、每阶段可独立交付的结果与验收条件。未决的实现选择在对应阶段验证 |

<a id="cutover-order"></a>
### U5 · 依赖与交付边界

```text
SA 服务装配     实例拥有什么，宿主何时可以释放
  ↓ 交付实例装配、直接授权和统一收尾，沿用现行通信
GD 集群通信     如何找到目标，投递或调用在何处完成
  ↓ 交付实例寻址、两类通道与结果契约，沿用项目接入流程
GW 标准玩家接入 如何按项目策略建立、恢复和结束会话
  ↓ 交付可复用的接入流程，项目保留身份与业务决策
```

- **先确定资源归属。** 新的通信监听、连接和订阅需要实例身份、准入与关闭边界。先在旧通信下验证装配，能单独定位授权、资源泄漏和写回回归。新帧设计不依赖装配实现，正式接线使用 SA 的宿主。
- **对外身份切换。** SA 只拆本地资源，保留当时的对外登记。[GD2 第 2 项](#gd2-identity)切换运行时，GD5 迁移部署取证工具并验证成套切换。
- **接入逻辑可先验证。** [现有委托](../modules/gate/gate.go)和[准备回调](../../txgame/server/services/gate/native_login_fixture_test.go)已能替换项目策略。GW 正式迁移排在 GD 后，以便直接复用实例定向、绑定、推送及会话控制，避免让通用接入先依赖旧 Mesh 和 Link 再改一次。GD 无需等待通用 Gateway。

<a id="cutover-evidence"></a>
### 三阶段共用的交付判断

每阶段交付一套可独立构建、运行的配套版本。切换前明确可以退回的版本与数据条件，不预设新旧节点可以混跑。下列要求与各阶段验收条件合并检查，不另设一轮全量验收。

- **工程与证据。** 沿用 [DA6 的取证方法](acceptance/due-absorption-da6-20261220.md)，按影响路径做普通及 race 回归。用同版普通 test 制品复验相应组合和分进程场景，记录版本、有效用例与未覆盖项。历史通过数量不作门槛。改动生成契约时，从输入和模板开始，空目录全量导出、二次导出一致并编译消费方。同步实际受影响的配置、示例、工程约定和现状图。
- **关闭与数据。** 变动准入、等待或释放顺序时复核[统一收尾](design.md#instance-lifetime)和[失败注入](../../txgame/server/internal/writeback/process_shutdown_test.go)。超时不得提前释放依赖或重复启动排水。注销错误单独传回，不能阻断必要写回。排水、写回失败或启动回滚不得确认正常退出。SA 改变存储所有权，阶段验收复验一次[跨 Game 自然回写](acceptance/due-absorption-da6-20261220.md#4-跨-game-持久化)，核对原 600 秒排期、修订、Dirty Index 与 MongoDB 读回。后续只在再次影响这些保证时重跑长周期场景。
- **范围。** 按 [EC-10](engineering-conventions.md#ec-10)判断交付阻塞。[L2](#l2) 的新增分配、摘流与原连接透明切换及[生命周期专项](#node-lifecycle)的故障退出策略继续暂停。[Actor 回收](#actor-residency)、[业务序列化](#protocol-serialization)和[云端容量](client-protocol-txbot-plan.md#lobby-capacity)独立排期。

<a id="service-assembly"></a>
## SA · 服务装配重构

**交付边界。** 以[实例独立装配](design.md#instance-assembly)替换[吸收阶段的装配](adr/0005-due-absorption.md#assembly)。tx 管理生命周期，txgame 选择能力、传入项目策略。一个进程仍只有一套信号、Control RPC、观测出口和关闭协调，不能给每个子服务各跑一个完整 Server。

### SA1 首版实施与回归基线

首版采用 A + O。A 指实例内显式强类型构造，O 指冻结选择后按依赖在前的顺序登记所有者。保留 [Host](../component/host.go) 的有序执行、回滚及释放能力和已有回归用例。下列记录保留当时的回归证据。首版公开装配方式已由 [SA2-A](#sa-cutover) 替换，现行接口见[公开装配](api-reference.md#public-cmod)。

- [宿主回归](../component/host_test.go)覆盖启动前与回调期间取消、末项取消、回滚独立预算、逆序释放和超时续等。[公开接入](../server/cmod_owner_test.go)覆盖纯预检、仅实现 Start、部分取得资源后失败和未选中能力。[存储回归](../internal/framework/cmod_storage_lifecycle_test.go)要求工作实际退出后才能关闭连接。
- 首批普通与 race 各通过 202 个顶层测试，子用例另计且清单一致。tx 覆盖 `component`、`lifecycle`、`internal/framework`、`server/...`，txgame 覆盖服务配置选择、Gate 注销失败和[进程写回](../../txgame/server/internal/writeback/process_shutdown_test.go)。使用专用 etcd、Redis 和 NATS JetStream。仅供父测试启动的 `TestJetStreamConsumerProcess` 不单独计入。五个 Go 模块完成测试编译，未重跑 DA6 集群验收。
- [实例装配](../server/assembly.go)只构造选中的服务，选择能力同时取得强类型借用函数。项目资源在所属实例内按构造顺序登记，名称只用于判重和诊断。[宿主](../internal/framework/cmod_assembly.go)收齐选择后登记资源，移除 `Requires`、`After`、`component.Resolve` 和按名查找项目能力的入口。`ComponentSpec` 只描述所有者内部组件，不承担排序。
- [顺序与授权](../server/assembly_test.go)覆盖未选 RPC、登记实际监听地址、间接依赖及跨服务借权。[WriteBack](../internal/framework/procedure_access_test.go)只覆盖同一执行器使用者直接选择的存储，晚选的存储仍先启动。生成操作的存储模式到执行时才确定，[运行时](../internal/framework/runtime_access_dynamic_test.go)按实例核验授权与关闭状态。进程 Setup 仍有全局视图。
- [五服务接线](../../txgame/server/internal/app/registration_test.go)和 txgen 的宿主夹具已迁移。Gate 在自己的装配中转换邮箱配置，Login 和 Game 预检目录快照。复现并修复错误 TTL 被服务发现错误掩盖、缺少快照触发空指针的问题。
- 本批针对性普通与 race 各通过 357 个顶层测试、185 个子用例，清单一致。专用 etcd、Redis、MongoDB 与 NATS JetStream 覆盖可选 RPC、单启和组合顺序、任务确认、排水与生成包的双 Game 存储连续性。正式服务及集成夹具用临时 Go overlay 替换测试依赖地址和库号。子进程入口 `TestNetworkCrashChild`、`TestJetStreamConsumerProcess` 不单独计入。五个 Go 模块测试编译通过，未重跑 DA6 集群验收。

### SA1-A～F3 · 设计与隔离验证已完成

首版要求项目逐项构造、登记并转交依赖。经开发者写法复核，改用[服务声明与实例依赖图](adr/0006-service-assembly.md)。项目定义可用模组，服务声明所需能力，宿主负责装配。保留以下隔离证据，并在对应正式批次转为回归。

- **F1 声明与授权。** 外部工程验证强类型参数、依赖排序、同包私有视图、直接授权和实例隔离。存储与任务源使用探针。生成数据访问的动态授权归 SA1-G3、SA2，真实队列归 SA3。
- **F2 启动与收尾。** 复现了 Service 尚未开放时本地 Actor 已能执行，以及任务回调超时后 Handler 仍在工作的窗口。候选宿主在真实 Redis、etcd、MongoDB 和 Control RPC 下验证了交接后强制终止。仅写退出凭证时，接管仍要等旧登记的租约到期。仅撤销登记时，缺少退出凭证会阻止改派。Fusion 以推进逻辑时间验证补漏与回写。Gate 角色释放失败用受控存储验证。以上均未覆盖五服务正式制品。
- **F3 实施顺序。** 实例资源与原 SA4 的入口授权、全局回退和业务目录同批切换，避免资源已拆分却仍跨服务借权。SA4 集中验证启动、排水及交接。F3 评估时 [Control 的 Drained](../modules/control/lifecycle.go) 仅表示已接纳工作排空，后由 [SA4-C](#sa4-c) 扩展到业务交接完成。

<a id="sa1-g"></a>
### SA1-G · 声明式装配内核

| 批次 | 工作 | 通过条件 |
| --- | --- | --- |
| SA1-G1 公共契约与项目清单（已完成） | 在 [tx/cmod](../cmod/cmod.go) 定义内置与项目模组共用的公开契约。[server.Project.CMods](../server/builder.go) 保存可用定义，强类型 Options 直接交给 Factory | 项目可只用公开包定义、登记模组及绑定实例方法。清单可复用，登记不取得资源，不启动模组。保留现行服务启动路径 |
| SA1-G2 实例依赖图（内核已完成） | 以选中服务为根，按 `Requires` 展开依赖，再应用 `Before`、`After`。区分显式参数、实例 Defaults 和框架缺省 | 仅解析所选实例需要的配置。未登记、重复、循环及参数冲突在取得资源前定位。排序和默认参数不启用模组、不授予访问权。启动日志可读出有效顺序、依赖及参数来源，隐藏配置值 |
| SA1-G3 能力交付（内核已完成） | 同一份直接依赖生成 `CMods` 字段注入计划和 Provider 的动态权限，复用 Host 执行。只需启用模组时无需声明字段 | 字段必须有唯一、类型匹配且可用的导出。私有视图和关闭权不得泄露。移除 Game 对 Fusion 的直接授权后，即使 Procedure 间接启用 Fusion，生成代码也不能直接访问 Fusion |

**2026-12-21 · SA1-G1 验证。** Go 1.27.0 下，`cmod`、`internal/assembly`、`component`、`lifecycle` 与 `server`、`internal/framework` 相关用例普通和 race 各 33 个顶层用例（含一个可执行示例）、17 个子用例，清单相同。六包通过 `go vet`。[定义测试](../internal/assembly/definition_test.go)验证参数与回调、独立构造、错误保留、定义快照及导出类型。[项目清单测试](../server/project_test.go)验证清单冲突和现行服务启动、关闭时不构造未选中模组。

外部 Go 模块仅用公开 API 验证项目清单、实例回调和并发构建，普通 3 项、race 20 轮共 60 次通过。6 组编译反例分别覆盖参数和所有者缺少契约方法、导出接收者不匹配、回调签名错误、越界导入内部包及显式转换其他模组的导出。最后一项先复现误通过，改为保留接收者类型直至定义收录后再验证拒绝。仓内保留[公开示例](../cmod/example_test.go)。本批未切换正式服务、未验证按图注入或安全终止。

**2026-12-21 · SA1-G2 验证。** [实例解析器](../internal/assembly/graph.go)只检查传入的服务声明，不构造所有者。[回归用例](../internal/assembly/graph_test.go)覆盖共享依赖的后到参数、仅生效层判重、并发实例隔离、稳定顺序和直接授权。未登记的排序目标报错，已登记但未启用的目标跳过。复现并修正了反向 Before 环诊断遗漏实际节点的问题。六包针对性普通与 race 各 43 个顶层用例（含一个可执行示例）、40 个子用例，清单一致。`go vet` 与 tx 全模块构建通过。

另用临时 Go overlay 穷举四个模组全部启用时的 4,096 种无自环有向图，每条边轮换用 Requires、Before、After 表达。逐图枚举 24 种排列独立判断。普通与 race 每轮 12,288 次解析均符合预期，1,629 次有解、10,659 次拒绝环，26,064 项模组直接授权核对一致。该组数据不计入仓内用例数。

另以临时用例从 `server.Project.New(...).Build()` 保存的清单并发解析 Game、Pvp、Login、Sched 四个实例声明，普通和 race 均通过。验证了清单快照、参数来源与授权隔离，未启动真实服务。[图输出验证](../internal/framework/cmod_graph_log_test.go)将同一计划交给现行控制台和 JSON 处理器，解码后均为一份[纯文本依赖图](design.md#assembly-graph)。SA1-G3 使用相同直接依赖匹配字段和生成运行时授权，SA2-A 接入所选实例的实际启动计划。

**2026-12-21 · SA1-G3 验证。** [同一份直接依赖](design.md#assembly-delivery)约束服务字段和实例 Provider。模组按自己的直接依赖取得能力。[预检与启动](../internal/assembly/inject_test.go)覆盖同名导出按类型匹配、仅启用、同名实例隔离、工厂失败定位实际参数来源、空导出和逆序回滚。[所有权用例](../internal/assembly/ownership_test.go)验证同包模组按私有原类型借用，拒绝服务和跨包取得私有视图。复现并修正了 gRPC、Control 和 KCP 服务器经窄接口泄露停止权的问题。

[联合测试](../internal/framework/runtime_access_plan_test.go)保留 Procedure 对 Fusion 的依赖，增删 Game 对 Fusion 的直接声明，核对静态字段与动态读写授权。另用临时 Go overlay 和独立 modfile 调用 txgame [生成的 GDRole](../../txgame/server/gen/data/gd_role_store.go)。无直接授权时 Snapshot、Find 和 Delete 均在访问存储前被拒绝。恢复授权后，事务外 Find 按既有语义返回 `txn.ErrProcedureRequired`。该项普通和 race 各通过一次，不计入仓内用例。

Go 1.27.0 下六包针对性普通与 race 各通过 64 个顶层用例（含一个可执行示例）、80 个子用例，清单一致。新增装配与授权用例乱序 race 另跑 20 轮。六包 `go vet` 及 tx 全模块构建通过。验证未连接真实存储，未切换五服务启动和入口绑定。

<a id="sa-cutover"></a>
### SA2～SA5 · 正式切换与联合验收

各批保留现有关闭与持久化保证。新接线通过对应验收后再移除旧路径，避免同一资源被重复启动或关闭。

| 批次 | 工作 | 通过条件 |
| --- | --- | --- |
| SA2-A 服务声明（已完成） | 切换五服务和 txgen 宿主夹具，移除逐项装配闭包、ServiceFactory 和硬编码依赖。Build 只列服务，运行时选定实例后装配 | 未选服务的配置错误不影响单启。全部预检后再打开资源。启动日志逐实例输出实际使用的图，不重复解析。保留可选 RPC 地址公布、同步 Procedure 与独立 WriteBack 的不同依赖 |
| SA2-B 实例资源（已与 SA2-C 联合验收） | 实例独占 Redis、Mongo、Fusion、Procedure、任务和业务状态，不跨服务共享 EntityCache。按需各自 [打开 Cluster](../modules/cluster/resources.go)，拆分 Locator 和 Gate 私有配置 | 验证[逆序回滚](../internal/framework/cmod_host_test.go)、并发关闭、依赖最后释放。各实例的[健康读数](../metrics/health.go)互不覆盖，进程出口只初始化一次 |
| SA2-C 入口绑定（已完成） | [接收入口](design.md#instance-provider)绑定目标实例的 Provider。[操作入口](../../txgame/server/internal/operation/operation.go)移除进程能力回退，榜单在构造时传入[实例目录](../../txgame/server/services/directory.go) | 本地、远端和后台调用保留期限、Trace 与事务边界。Login、Game 独立缓存同一权威目录。更换配置连续启动后旧引用失效，无错误订阅或重复关闭 |
| [SA3-A 自定义模组与主动输入](#sa3-a)（已完成） | 审核、上报和真实 JetStream 通过公开模组契约接入。验证 TaskStream、TaskPublisher 和 TaskConsumer 分开装配。消费和补漏由同一输入阶段管理 | 未直接声明不能借用。业务就绪后才领取，先停领再等待本地 Handler，随后排空 Actor、完成写回和上报。覆盖部分开放失败与超时续做 |
| [SA3-B 任务接线切换与清理](#sa3-b)（已完成） | txgame 的[项目清单](../../txgame/server/internal/projectcmod/project.go)登记三个模组。Game 和发布示例独立声明，移除宿主专用接线、配置回填与取用接口。保持现有 YAML、信封及部署语义 | 未选服务不解析任务配置。验证仅发布、仅消费、组合部署及业务实例授权，复核真实 Role Call、Fusion、重交、死信、耗尽补漏与 [JetStream 确认](deployment/jetstream-tasks.md)。移除旧声明后重复 SA3-A 的退出与回滚验收 |
| [SA4-A 启动准入](#sa4-a)（已完成） | [准备监听与本地执行](../internal/cluster/node/server.go)，放行业务后准备输入，整批公布 Work 后才主动领取 | 远端首次绑定、部分启动回滚、输入提交、两种 Gate 声明顺序及积压任务首投验证通过。移除 Gate 人工前移 |
| [SA4-B 统一关闭](#sa4-b)（已完成） | Control、Run 与 Stop 共用关闭进度，区分运行信号、宿主根、关闭总期限和观察者的等待 | 先停领再等在途工作和任务实际结束。保留 Actor 关闭回调、Procedure 内部嵌套与已接纳 Submit。超时不释放依赖，已完成阶段不重复执行 |
| [SA4-C 数据与交接](#sa4-c)（已完成） | 等待 Procedure 后完成 Service.Flush、模组排水、Gate 角色及 SID 退役、在途业务响应交付、正常退出证明及业务登记撤销。框架校验必需的收尾接线 | 写回失败、启动回滚、致命错误或部分实例交接均不得发布进程 Drained。核对失败注销后的权威登记和迟到解绑，控制口仍可应答 |
| [SA4-D 物理释放](#sa4-d)（已完成） | 将可跳过的资源释放留给 Stop。验证正常关闭与收到 Drained 后直接终止两个分支 | 外部收到 Drained 后立即终止进程，独立客户端能接管、读回数据并恢复待写任务。正常 Stop 逆序释放，清理错误可追溯 |
| [SA5 五服务验收](#sa5)（已通过） | 按 [EC-02](engineering-conventions.md#ec-02)固定配置，对照 Login、Gate、Game、Pvp、Sched 单启和组合。复用 [Game 与 Pvp 合启](../../txe2e/tests/test_combined_services.py)和[有限调度](../../txe2e/tests/test_sched.py) | 交换声明顺序不改变授权和调用路径，缺失必要依赖时两种部署均报错。Login 无 Actor 依赖，Gate 无隐藏 Node。同版制品复验真实接入、任务、关闭与交接，按[共用交付判断](#cutover-evidence)核对生成一致性和跨 Game 自然回写 |

**2026-12-21 · SA2-A 验证。** [项目清单](../../txgame/server/internal/app/registrations.go)、[五服务选择](../../txgame/server/internal/app/registration_test.go)、[Actor 夹具](../../txgen/tests/fixture/cmd/host_test.go)和[双 Game 存储夹具](../../txgen/tests/testdata/fusion/procedure_test.go)已切换 `Spec.Requires + Instance`。未改协议、生成模板或正式生成产物。

- [预检](../internal/assembly/prepare.go)仅处理选中实例，检查声明、工厂、服务参数和注入关系，所选模组都通过校验后才能启动。复现并修复未选 RPC、Pvp 的 KCP 超时阻断其他服务，以及 Gate 邮箱容量和水位错误被底层配置错误掩盖的问题。YAML 结构、公共业务快照及运营时区仍是项目构建条件。Locator 继续借用 Gate 邮箱 Redis 路由。
- [宿主验证](../server/declared_test.go)复现并修复项目模组的 `Before` 未先于 RPC 监听、物理名泄露给配置选择、模组传入 WriteBack 被误判及写回缺少存储授权。组合部署合并有效顺序约束，冲突在资源启动前报告。同步 Procedure 连带启用 Fusion，独立 WriteBack 只借用[同一事务使用者](../internal/framework/procedure_access_test.go)直接声明的存储。静态注入和执行期授权共用实例计划。
- Go 1.27.0 定向普通与 race 各通过 tx 295 个顶层用例和 175 个子项、txgame 127 个顶层用例和 79 个子项、txgen 8 个外层及 9 个临时生成包用例。同一仓库两轮清单一致。仅供父测试拉起的 `TestJetStreamConsumerProcess` 不作为独立用例计入。五个 Go 模块完成测试编译。
- 使用独占 etcd、两份 Redis、MongoDB 和 JetStream。txgame 实网用例以临时 Go overlay 替换配置路径与探针地址，txgen 普通组用临时 overlay 消除嵌套命令固定的 race 参数。覆盖[监听与公布](../server/assembly_test.go)、[服务隔离和启动回滚](../../txgame/server/tests/integration/server_runtime_test.go)、Pvp 合启与分进程、[写回失败与重试](../../txgame/server/internal/writeback/process_shutdown_test.go)、[事务与最终写回顺序](../tests/kernel_shutdown_test.go)。未重跑 600 秒自然回写或正式制品验收。
- 仍按进程持有部分内置资源，保留进程 Setup、业务入口回退及任务处理器接线。SA2-B 与 SA2-C 继续切分资源与入口，SA3 和 SA4 分别处理任务生命周期与安全终止。本次验证不能用于判定收到 Drained 后可直接结束进程。

**2026-12-21 · SA2-B 验证。** [实例资源与进程协调](design.md#runtime-ownership)已分开。保持服务声明、项目模组清单和直接授权写法。配置回调每次只收到一个已选实例及其依赖闭包。

- [整批预检](../server/instance_resources_test.go)覆盖配置串用、同一 WriteBack 被不同登记包装、共享进程参数冲突和后选实例参数错误。Procedure 异步参数或 Cluster 定位地址非法时，先选模组的启动次数从 1 降为 0。需要访问外部服务才能判断的失败仍走启动回滚。
- [同址双服务](../tests/kernel_instances_test.go)各自打开 Cluster、Redis、Mongo、Fusion、Procedure 和 EntityCache。第二个服务 Init 或 Start 失败，在启动返回时检查两份资源均已回收。组合部署仅合并进程能力的顺序约束。Discovery、SessionID 和旧 RPC 监听按需共用，进程 Setup 不持有实例存储权限。
- [排水](../server/service_node_shutdown_test.go)等待所有实例已接纳的事务，再做首个服务的最终 Flush。两份 WriteBack 各排空及释放一次，等待超时保留依赖。[JetStream](../modules/taskqueue/jetstream_tasks_test.go)验证发布与消费实例各自建连、发布方不领任务、已领取工作退出前不释放依赖。[健康和 Fusion 指标](api-reference.md#runtime-health-metrics)按进程汇总，不相互覆盖。
- txgame 的 [Locator 选路](../../txgame/server/internal/config/framework.go)独立于 Gate 邮箱。自定义环境将 `runtime.cmods.cluster.locator.redisRoute` 指向原定位 Redis 的地址和库号。Login、Game 分别打开区服目录，读取同一权威数据。Mongo 路由表、生成元数据仍由项目提供，同一可写记录只归一个业务所有者。
- Go 1.27.0 定向普通与 race 按包名和测试名去重，各通过 tx 400 个顶层用例和 197 个子项、txgame 146 个顶层用例和 104 个子项、txgen 8 个外层及 9 个临时生成包用例。两轮清单一致。子进程专用的 `TestJetStreamConsumerProcess` 不计入独立用例。五个 Go 模块完成测试编译。
- 使用本轮独占的 etcd、两份 Redis、MongoDB 和 JetStream。txgame 实网组以临时 Go overlay 替换配置路径和探针地址，txgen 普通组以临时 overlay 去除嵌套命令固定的 race 参数。未重跑正式制品或 600 秒自然回写。Game 仍为旧入口登记本实例 Provider 和榜单目录，SA2-C 验证接收端绑定后再联合交付。此处不证明 Drained 后可立即结束进程。

**2026-12-21 · SA2-B 与 SA2-C 联合验收。**

- 先复现[本地冷激活、Mesh 和单向投递](../server/actor_provider_test.go)未取得目标实例授权、[共享 Unary RPC](../internal/framework/rpc_client_test.go)缺少登记方 Provider、[队列消费](../modules/taskqueue/jetstream_tasks_test.go)缺少消费方 Provider。修复后，单向入口从所属 Node 取得授权，远端在方法登记处绑定，本地在冷激活核验和执行前绑定。处理期限与 Trace 沿用各路径原有传播规则。
- [本地调用](../internal/framework/runtime_access_test.go)复现了只换 Provider 仍能借用来源事务和缓存的问题。同实例沿用当前事务，跨实例隔离事务、显式缓存与对象使用期。框架不转移来源的锁、提交或释放责任。
- [Game 操作入口](../../txgame/server/internal/operation/operation_test.go)不再向进程索取授权。[榜单](../../txgame/server/services/game/modules/rank_access_test.go)改为构造时接收目录。复现旧引用在重启后命中新目录，修复后验证独立查询、旧目录失效后的读写拒绝、资料订阅及重复关闭。
- Go 1.27.0 定向普通和 race 按包名与测试名去重，两轮通过清单一致。tx 各 447 个顶层用例和 214 个子项，txgame 各 207 个顶层用例和 147 个子项，txgen 各 8 个外层和 9 个临时生成包用例。只供子进程执行的 `TestJetStreamConsumerProcess` 不单计。五个 Go 模块通过测试编译，tx 相关包和 txgame/server 通过 `go vet`。
- 独占 etcd、两份 Redis、MongoDB 与 JetStream，验证组合部署、启动失败回滚、登录恢复、远端 Role 与队列写入 Fusion、Actor 排水及写回关闭。两项需指定镜像的 JetStream 恢复用例单独在临时容器补跑。txgame 实网组使用临时 Go overlay 指向隔离地址与配置，txgen 普通组用 overlay 移除嵌套命令固定的 race 参数。未重跑正式制品或 600 秒自然回写。任务拆分留给 SA3，`Drained` 后可直接退出的保证留给 SA4。

<a id="sa3-a"></a>

**2026-12-21 · SA3-A 自定义模组与主动输入。**

- [ContentReview 和 Analytics](../tests/assembly_extensions_test.go) 使用本地规则与内存接收端代替外部 SDK 和上报平台。真实装配验证了强类型参数、直接依赖、按需注入、受管任务、Service.Flush 后排空和依赖逆序释放。去掉服务对 Analytics 的直接声明时，预检拒绝借用间接能力。
- 先复现[未调度项目输入、关错阶段](../server/declared_input_test.go)、[开放后回滚时最终写回过早](../internal/framework/service_flush_test.go)和[消费回调超时后漏等 Handler](../internal/taskqueue/worker_test.go)。[宿主](../internal/framework/cmod_input.go)复用 `cmod.Input`，只按阶段协调，不再按任务类型启停。部分开放失败也要停领并收尾，等待失败保留 Actor 和依赖。独立用例实测仍可激活 Actor 并获得执行结果。
- SA3-A 期间，[三模组声明](../modules/taskqueue/catalog.go)与当时的宿主入口共用同一份任务实现。SA3-B 已移除过渡入口。[真实发布与消费](../tests/assembly_tasks_test.go)使用不同服务实例。就绪前无拉取，正常完成才确认，超时后返回成功的任务保留待确认。普通消费、补漏、确认和连接管理留在任务适配器。项目回调若需要动态能力，由服务在自身入口绑定 Provider，不向所有输入交付服务权限。详见[阶段图](design.md#project-input)。
- Go 1.27.0 定向普通和 race 按包名与用例名去重，各通过 tx 323 个顶层用例和 183 个子项，txgame 4 个顶层用例，两轮清单一致。仅供子进程执行的 `TestJetStreamConsumerProcess` 不单计。把两份项目接入测试复制到独立 Go 模块后，两轮各连续通过 3 次。tx 相关包通过 `go vet`。
- 本轮独占 etcd、Redis、MongoDB 和 JetStream。补跑 Broker 重启及同机三副本主节点故障。txgame 通过临时 Go overlay 重定向隔离测试配置，验证现有声明的远端 Role 与任务写入 Fusion。未切换 txgame 正式声明，不代表 SA4 安全终止或 SA5 制品验收。

<a id="sa3-b"></a>

**2026-12-21 · SA3-B 任务接线切换与清理。**

- [项目清单](../../txgame/server/internal/projectcmod/project.go)登记三个[任务模组](../modules/taskqueue/catalog.go)。[Game](../../txgame/server/services/game/registration.go)按已有 YAML 选择关闭、仅发布或仅消费，[发布示例](../../txgame/server/examples/task-demo/main.go)始终只声明发布。两者通过 `Defaults` 传递任务流参数。`ConsumerOptions.Timeout` 只保留时长字符串，选中消费后由[工厂](../modules/taskqueue/source.go)解析一次，普通消费与耗尽补漏共用正的 `time.Duration`。
- 移除宿主内置任务模组、配置回填、专用取用接口和回调转接。Game 直接绑定处理器，核验任务、解码并发起 Role Call，由目标 Actor 绑定执行授权。宿主只协调通用[输入阶段](../internal/framework/cmod_input.go)。核对 `server` 的正式依赖闭包，不再引入任务包或 NATS 客户端。
- [JetStream 闭环](../modules/taskqueue/jetstream_tasks_test.go)和[准备失败](../modules/taskqueue/task_startup_test.go)迁至公开装配入口。覆盖未就绪不领、临时错误重交、永久拒绝转死信、耗尽补漏、关闭超时保留连接、真实 Handler 退出与替代消费者续领。[双消费实例](../../txgame/server/services/tests/gamecluster/native_command_test.go)和[跨进程存储回读](../../txgame/server/services/tests/tasks/task_storage_test.go)分别验证生成 Role Call 的业务结果、任务确认和 Redis、MongoDB 数据。
- 运行发布示例时复现重复添加 `storageProbe` 路由，修正[准备脚本](../../txgame/server/examples/task-demo/prepare.py)并补[回归](../../txgame/server/examples/task-demo/test_prepare.py)。使用同一份临时 debug 配置和独占依赖，先运行 task-demo 发布，再启动 Game 消费。MongoDB 回读 930002 的 `sa3b-final`，Game 收到 SIGTERM 后退出码为 0。
- Go 1.27.0 定向普通与 race 各通过 tx 324 个顶层用例和 183 个子项、txgame/server 52 个顶层用例和 80 个子项。两轮清单一致。两仓全包测试编译、相关包 go vet 与脚本测试通过。真实 JetStream 覆盖 Broker 重启和同机三副本主节点故障。未验收跨物理机容灾、Drained 后直接终止、SA5 制品或 600 秒自然回写。

<a id="sa4-a"></a>

**2026-12-21 · SA4-A 启动准入。**

- [启动回滚](../server/node_startup_test.go)先复现后续 Service.Start 或输入准备失败时，独立 Gate 定位方已在 Redis 建立首次归属，替代 Game 无法接管。现在 [Node](../internal/cluster/node/server.go) 先占用端口并准备本地执行，阻止提前 BindLocal。回滚释放两类监听，不登记 Hang 或正常退出证明，替代实例可直接取得同一 UID。
- [宿主](../internal/framework/server.go)在全部服务启动、发号和业务准入开放、输入资源及进程登记准备完成后，用[一次 etcd 事务](../internal/discovery/membership/publication.go)公布同批 Node 与 Mesh。各实例保留独立租约和注销权。[实测](../internal/discovery/membership/publication_test.go)覆盖末项冲突、丢失成功回执和本机 Watch 滞后。提交后到达的取消走运行期关闭。自定义输入启动时同步 panic，先按运行期排水，只有安全收尾成功才确认退出，随后重抛。
- [主动输入](../cmod/cmod.go)分为 `OpenInput(ctx) error` 打开资源和 `StartInput()` 启动领取。仅推迟 Work 会导致 [Game 积压任务](../../txgame/server/services/tests/tasks/task_storage_test.go)首投找不到宿主，靠第二次投递成功。改用 [Messages 和 Next](../internal/taskqueue/worker.go) 后，六轮跨进程复验每轮只投递一次，核对 ACK、远端 Role Call、Redis 与 MongoDB。[MaxDeliver=1](../modules/taskqueue/task_startup_test.go) 在准备和回滚后均保留待领任务。
- txgame [按声明顺序启动](../../txgame/server/internal/app/selection_test.go)。[两种组合顺序](../../txgame/server/tests/integration/server_runtime_test.go)中末个服务启动期间首次建箱均被拒绝，就绪后同一请求成功。跨 Node Tell 先核对发送方的 Link 已发现目标，再一次投递，保留顺序与 Provider 检查。进程发现 Running、Node Work 和远端 Watch 到达各有时点。
- Go 1.27.0 定向普通与 race 各通过 tx 315 个顶层用例、195 个子项，txgame 31 个顶层用例、75 个子项。按包名和测试名合并独立 Broker 故障用例并去重，两轮清单一致。六组关键启动与收尾用例另跑 race 各八轮。两仓全包测试编译、相关包 go vet 和差异检查通过。
- 隔离 etcd、Redis、Redis Save、MongoDB 和 JetStream。使用临时配置副本验证 Login、建角、Gate 首次接入、原 SID 恢复、Game 和 Pvp 组合与分离运行。另验 Broker 重启和同机三副本失主恢复。

**边界。** 组合部署的本批 Node 与 Mesh 须属于同一 etcd 集群。未验证提交回执与独立核验同时失联、跨物理机容灾或运行中迭代器的无损切换。服务发现变化后的目标侧分配资格留给生命周期专项。本批未验收 Drained 后直接终止、正式制品或 600 秒自然回写。

<a id="sa4-b"></a>

**2026-12-21 · SA4-B 统一关闭进度与期限。**

- 复现 Control 先发时同一入口关闭准入三次，Stop 先发时控制口仍显示 Running，原排水回调尚未返回时 Run 已经释放依赖。[Server 统一登记排水](../internal/framework/drain.go)，移除独立控制面协调器及服务、输入各自的并发排水协调。保留[入口完成和完整关闭](design.md#shutdown-progress)两个结果。控制 RPC 与公开服务接口不变。
- [运行信号、根、工作期限与等待](../internal/framework/shutdown_progress_test.go)分开验证。加入在途入口排水的完整关闭继承剩余预算。等待超时不取消原执行者。迟到的成功写回保留进度，下一轮再释放。外部 Stop 已取消根但未等完根任务时，Run 返回原错误，显式 Stop 才续做。八个并发关闭者共用首次写回失败，紧随其后的重试成功不覆盖旧结果。
- [模组停领、等待、服务排水与退出确认](../internal/framework/stage_progress_test.go)逐项记录成功进度。[组件之间的取消](../component/host_test.go)暂停后续工作。保留 [Node 关闭回调和嵌套事务](../server/service_node_shutdown_test.go)、[已接纳 Submit、Fusion 写回与退出确认](../tests/kernel_shutdown_test.go)和 [JetStream 在途任务](../modules/taskqueue/jetstream_tasks_test.go)的既有顺序。
- 注销检查曾与测试 Gate 共用 Watch。仅在临时测试副本中暂停 Watch，八组声明与选择顺序均读到旧快照，独立直读 etcd 均为零。[隔离测试 Gate 的登记客户端](../server/node_network_test.go)后，相同条件下 race 全部通过。未改变生产发现路径或放宽立即注销断言。
- Go 1.27.0 定向普通与 race 每轮通过 tx 335 个顶层用例、183 个子项，txgame/server 11 个顶层用例、7 个子项。按包名和测试名核对两轮清单一致。九个新增关键用例另跑 race 各十二轮。使用独占 etcd、Redis、Redis Save、MongoDB 与 JetStream，验证[跨进程 Role 调用与任务写入](../../txgame/server/services/tests/tasks/task_storage_test.go)和[进程写回收尾](../../txgame/server/internal/writeback/process_shutdown_test.go)。两仓全包测试编译、相关包 go vet 与差异检查通过。

**当时的边界。** SA4-B 的 Drained 只确认入口排水，业务交接、响应交付和正常退出证明由 [SA4-C](#sa4-c) 接续验证。本批未做 Broker 故障演练、SA5 制品验收或 600 秒自然回写。

<a id="sa4-c"></a>

**2026-12-21 · SA4-C 数据与业务交接。**

- [先复现误报](../internal/framework/handoff_test.go)。只调用控制口 Drain 和 WaitDrained，最终写回执行零次就收到 DRAINED。并发 Stop 还会提前取消根，让正在返回的 WaitDrained 收到 EOF。[宿主](../internal/framework/drain.go)现将[业务收尾](../internal/framework/shutdown.go)移到发布前，按[统一关闭进度](design.md#shutdown-progress)继续未完成的工作。控制口保留至 Stop，等在途控制响应结束后才取消根。启动回滚也先关闭已启动的监听，回滚和致命退出不确认正常交接。
- [真实 Fusion 收尾](../tests/kernel_shutdown_test.go)等待已开工 Actor 及已接纳 Submit，另验[排水期间的嵌套事务](../server/actor_call_test.go)。最终快照遇到 Redis WRONGTYPE 时保留原连接、登记及归属，不写退出证明。修复后只用 Drain 即可从独立连接核对快照、正常退出和成员撤销，正文修订不变，Dirty 和待执行 Save 各一条。Stop 后执行该任务，MongoDB 读回成功并清脏。Drained 不要求提前执行所有延迟回写。
- [Gate](../../txgame/server/services/gate/registration.go)先关接入，再于 Flush 中[按代退役 SID 和角色](../modules/msgq/stop_test.go)、等在途解绑并[按剩余期限补做未完成的注销](../internal/cluster/gate/gate_test.go)。真实 WS 和 Redis 验证重启、换代与迟到清理。[Game](../../txgame/server/services/game/modules/internal/rank/profile_updates_test.go)停止订阅并排空已接纳更新。[Login HTTP](../../txgame/server/services/login/close_test.go)、[业务 RPC](../internal/framework/rpc_client_test.go)和 Mesh 等待在途响应交给传输层，不扩展客户端确认或普通 Tell 的语义。
- [装配期核验](../internal/framework/cmod_assembly.go)必需的交接职责。[逐实例确认与注销](../internal/framework/cmod_host.go)分别记录成功进度，最后撤销进程业务登记。[部分交接失败](../internal/framework/stage_progress_test.go)不得发布进程 Drained。真实 etcd 验证[成员](../internal/discovery/membership/registry_test.go)与[进程身份](../modules/discovery/identity_integration_test.go)的条件注销、失败续做及新代保护。接管仍要求旧宿主缺席和正常退出证明同时成立。
- Go 1.27.0 定向普通与 race 每轮通过 tx 486 个顶层用例、222 个子项，txgame/server 140 个顶层用例、110 个子项（含宿主 15 个和组合部署 5 个顶层用例）。Gate 崩溃子进程夹具由父用例启动，不单列。九个宿主关键用例及 Gate 注销续做另跑 race 各六轮。使用专用 etcd、Redis、Redis Save、MongoDB 和 JetStream，临时测试覆盖文件和配置副本仅用于隔离依赖。两仓全包测试编译、相关包 go vet 与差异检查通过。

**验收边界。** 本批核对完整交接前后的外部状态与正常 Stop。[SA4-D](#sa4-d) 接续验证收到 Drained 后直接终止与跨进程接管。未做集群故障演练、SA5 五服务制品验收或 600 秒自然回写。

<a id="sa4-d"></a>

**2026-12-21 · SA4-D 物理释放与独立进程接管。**

- [独立控制客户端与两代 Game](../tests/kernel_handoff_test.go)共用同一份测试制品，各自独立运行。父进程通过真实 gRPC 调用 Drain、WaitDrained。收到 DRAINED 后，一组立即向自己的旧子进程发送 SIGKILL 并核对终止信号，另一组通知它执行正常 Stop。两组均能从独立连接读到旧代最终快照、正常退出证明和原 UID 归属。进程及 Node 登记均已撤销，只有正常组执行了 Service.Stop。
- [接管路径](../modules/actor/location/location.go)由新进程从原绑定出发，核对旧成员缺席与退出证明，按旧 NID 条件解绑并竞争首次绑定。新 Role Actor 从快照和 Fusion 读到旧 NID。新进程启动前 MongoDB 无该记录，Dirty 和 Save 各一条。测试类型的回写间隔为 3 秒，新宿主调度器自行领取原 Save。独立客户端从 MongoDB 读回旧 NID，热记录修订不变，Dirty 和 Save 状态清零。未改排期、加速时钟或由观察者执行任务。[缺失 Save 的补漏](../tests/fusion_indexed_test.go)沿用单独的运行时回归，区分两类证据。
- [物理释放](../internal/framework/shutdown.go)复现服务关闭返回最终错误、后续 Setup 清理被取消时，下一轮重复汇总同一服务错误。全部服务结束后只移交一次结果。[正常 Stop 与续做](../internal/framework/lifecycle_retry_test.go)按服务逆序、[控制响应](../internal/framework/handoff_test.go)、根任务退出、Setup 逆序、模组逆序核对。暂缓项可重试，服务及模组最终错误各保留一次，不撤销 Drained。
- Go 1.27.0 定向普通及 race 每轮通过 tx 490 个顶层用例、227 个子项，txgame/server 5 个顶层用例、5 个子项。两轮用例清单一致，跨进程对照另跑 race 两轮。使用专用 etcd、Redis、Redis Save、MongoDB 和 JetStream，覆盖[任务确认](../../txgame/server/services/tests/gamecluster/native_command_test.go)、[远端 Role 与 Fusion](../../txgame/server/services/tests/tasks/task_storage_test.go)和[写回失败后的退出结果](../../txgame/server/internal/writeback/process_shutdown_test.go)。两仓全包测试编译、相关包 go vet 及差异检查通过。

**验收边界。** [框架宿主对照](design.md#shutdown-progress)证明上述路径收到 Drained 后可跳过剩余物理清理。只发出 Drain、超时或失联均不授予接管资格。正常发布仍保留 Stop 的清理结果。未覆盖宿主掉电、外部集群故障、五服务正式制品或 600 秒自然回写，后两项按 SA5 验收。

<a id="sa5"></a>

**2026-12-22 · [SA5 五服务正式制品联合验收通过](acceptance/service-assembly-sa5-20261222.md)。**

- 五模块只读解析、编译和依赖整理检查通过。清理 txgen 不再使用的三项 NATS 间接依赖及对应校验和。271 项生成产物空目录导出和二次生成一致。
- 同版普通 test 制品通过 15 项系统场景，覆盖五类服务单启、Game 与 Pvp 双序组合、真实接入、有限调度、房间与显式排水。独立启用 TaskQueue，正式 Game 首投即完成积压任务，分别核对确认与读回。补充测试宿主的五服双序合启和 15 个缺少直接依赖的反例。
- 同一角色跨 Gate 与 Game 读回背包和等级，修订加一且保留原 600 秒排期。到期前保持 MongoDB 建角基线，自然回写后结算一次、清脏，停服后读数一致。普通和 race 各通过 604 个顶层用例，含子项各 975 项，逐项相同。

**分支交付复核。** 已核对旧装配入口、五仓依赖和生成产物，未发现交付阻塞项。验收后仅修订文档与注释，对齐[启动与排水顺序、端点和发号权限](api-reference.md#服务发现)、[服务实例资源归属](../../txgame/docs/runtime.md#应用内部包职责)及[直接终止与正常关闭的证据边界](adr/0006-service-assembly.md#drained)。

**SA 退出时的过渡边界。** [进程发现与发号所依赖的身份](../internal/framework/assembly.go)、[旧 RPC 监听与公布地址](../internal/framework/cmod_rpc.go)仍按现行部署接线。只向实例借出所需视图，保留现有 GID、NID、租约、绑定等待与退出确认。SA 验收现行通信下的装配、业务资源隔离与安全交接。对外登记模型和通信资源独占随 GD 验收，标准接入随 GW 验收。

<a id="communication-cutover"></a>
## GD · 集群通信正式重构 · SA 验收后

**GD1～GD5 已完成，交付基准为 [D4 新版制品复验](#gd5-d4)。** [ADR 0004](adr/0004-cluster-communication.md#decision)维护决策，[目标图](design.md#gd-identity)说明协作关系。本节维护实施顺序和验收。GD2～GD4 分批实现与回归，GD5 核对成套交付。业务 Unary 按实例独占，普通投递使用 OneWay。BON 和客户端协议保持不变。GW 接入策略迁移、滚动发布、Actor 自动回收与序列化另行安排。

<a id="gd1"></a>
### GD1 · 冻结结论与证据边界

| 研判 | 交付结论 | 正式验证责任 |
| --- | --- | --- |
| [GD1-A 身份](adr/0004-cluster-communication.md#identity) | 实例负责业务身份与按用途登记，进程协调关闭。成员、新分配、存量寻址和实际准入分开判断 | GD2 验证统一登记与资格，GD3、GD4 分别验证接收方核验预期实例 |
| [GD1-B 归属](adr/0004-cluster-communication.md#ownership) | Locator 按需缓存。L3 指发送侧寻址、符合条件的静态 Actor 接收侧本地准入。删除绑定常驻计数，等待实际工作 | GD2 先解耦出站依赖，验证条件绑定、关闭与迟到结果。GD4 另验直接准入 |
| [GD1-C 命令](adr/0004-cluster-communication.md#completion) | 17 个命令逐项明确调用方、完成点及替代，保留 IsOnline。错误反馈不阻塞共享路径，未知结果不自动重投 | GD3 验证远端结果和授权，GD4 验证单向收发与反馈，GD5 核对旧入口删除条件 |
| [GD1-D 帧与预算](adr/0004-cluster-communication.md#wire) | 通信头与正文解耦，按目标限制条数和字节，保障局部顺序。服务与工具成套部署 | GD4 验证线格式、资源和顺序，GD5-D4 在新版数据上验证同版交接 |

<a id="ownership-cache-and-drain"></a>
#### GD1-B · 实体归属缓存与关闭等待

GD1 审查时，[Link](../internal/cluster/link/node_client.go) 按通知维护归属和本地等待。原 WaitQuiesced（当时的 `server/cmod_node.go`） 在 Node 关闭前释放本地绑定计数，保留 Redis 权威归属。因此单次漏收解绑通知不会让这条正常关闭路径永久等待。删除计数的前提是等待实际工作即可覆盖退出义务。

B2、B4 为职责审查。B1、B3、B5 在 tx `8ac1871`、txgame `027f184` 的隔离副本做了本机普通及 race 对照。下表保留影响选型的证据，不能替代正式接线验收。

| 历史对照 | 观察与限制 |
| --- | --- |
| B1 关闭等待 | 删除常驻计数后，关闭钩子、已接纳 Task 与独立 Procedure 仍可收尾。另删[关闭钩子登记期间的临时等待](../internal/cluster/node/node.go)时 3/3 提前退出。Sched 在途首投依赖本地 Node 存活，改借本实例 Cluster 的出站客户端后，无绑定、显式绑定及真实登记三组首投均完成 |
| B3 按需缓存 | 50,000 个不同绑定通知后，全量与按需条目为 50,000 / 0。再访问 1,024 个实体后分别为 50,000 / 1,024。同为 20,000 条时按需方案堆增量更高。选择依据是避免所有实例复制全部归属。Otter 写后 60 秒、32,768 条仅为实验参数。首次 Connected 超时后复跑通过，原因未定 |
| B3 准入反例 | 5 项玩家绑定临界状态进入 L3 探针 Handler，业务就绪前已能入箱。丢失解绑通知且本地关联未撤时，两方案均可能误放行。探针未写业务数据 |
| B5 接收与条件写 | 256 个已激活目标接收缓存冷时，L2（两侧查 Locator）与 L3 的接收 HGET 为 256 / 0。仍经 Router，五组缺失只验证一次原身份错误回调，未验客户端收包。仅检查已公布会误放行，未登记短期工作会提前退出。写后丢应答实测可得到本实例、`created=false` 且无通知 |
| B5 应用反例 | 旧实例迟到覆盖及清理可破坏新归属，重复进入失败也可撤销已有关系。原型未证明同宿主跨代清理安全。未提交与结果未知共用失败占位可能阻断正常申请或误清关系，属于静态推断，须先复现再替换 |

<a id="gd2"></a>
### GD2 · 身份、成员与寻址（已完成）

<a id="gd2-outbound"></a>
#### 第 1 项 · Sched 出站与 Node 退出等待（已完成）

- **先修出站。** [正式回归](../../txgame/server/services/sched/drain_test.go)在 Redis 已登记首批、准备查找 Game 时进入排水。修复前两次均因本地 `node: shutdown` 转待重试，Game 未执行。改借[本实例 Cluster 的定向客户端](../../txgame/server/services/sched/service.go)后，保留旧计数单独复验三次，首投均成功且原批次完成记账。
- **再删计数。** 仅有本地绑定时，原 [Node](../internal/cluster/node/node_test.go) 停在 Hang。已删除 Link 的 `bindingDelta`、`ReleaseNodeBindings` 和关闭扫描，不改变位置缓存或权威目录。保留[关闭钩子登记临时等待与后继 Task](../internal/cluster/node/drain_test.go)。见[实际等待顺序](design.md#node-drain)。
- **本机普通及 race。** 两种模式各通过 332 个顶层测试（tx 304、txgame 28），无跳过。现行路径覆盖 Actor 排水与嵌套事务、[已接纳 Submit 和失败续写](../tests/kernel_shutdown_test.go)、[正常 Stop 与 Drained 后直接终止的接管](../tests/kernel_handoff_test.go)。另用隔离夹具各验 9 个场景，覆盖两种服务声明顺序、有无绑定、直接及 RPC 登记、目标拒绝。Game 开放时同一批次首投一次，定位或执行准入被拒时保留原批次与重试索引，接管后执行。Game 用记录批次的 Handler，未验证未知结果下的业务幂等性。

<a id="gd2-identity"></a>
#### 第 2 项 · 统一服务实例身份与发现登记（已完成）

- **登记。** [宿主](../internal/framework/publication.go)按服务装配独立实例。ProcessID 用于观测和租约，Gate 的 GID、Node 的 NID 直接使用所属实例 ID。启用 Discovery 时，[同一次事务](../modules/discovery/publication.go)撤下 starting 准备键，公布每服务一条记录。只公布实际提供的端点。GD2 当时读取 `drpc`、`mesh` 和 `methods`。现行端点见 [D3](#gd4-d3)。原有 Redis 定位与退出证明命名空间不变。独立无 Discovery 宿主继续自行登记。
- **资格与收尾。** [真实 Watch](../internal/discovery/membership/directory_test.go)复现并修正同组订阅落后时 Mesh 首读为空。失租不能以独立租约重新登记，已持有的[发号入口](../internal/framework/session_id_integration_test.go)失效。冲突、修订变化均不得部分公布。排水重试只跳过[已确认主动注销](../modules/discovery/publication_test.go)的缺席成员，意外丢失仍报错，迟到更新与注销不得覆盖新代。
- **接入。** [Login → Gate → Game](../../txgame/server/services/tests/gamecluster/discovery_test.go)核对同修订异身份、动态端口、WebSocket 公开地址与 RPC 隔离。Login 无业务 RPC，Gate 无隐藏 Node。账号票据、Role.Enter、Gate 归属、下行回包与跨 Gate 控制指向同一实例。固定 gate 仍用于通信分类，项目服务名独立。旧票不跨代，原 SID 短断恢复，不迁移旧邮箱。
- **换代。** 修复前同址的旧目标能进入新 Mesh Handler 或终止新 Gate 的 SID。当时的 DRPC 按实例与地址复用，首次握手和重连检查应答身份。当时的 Mesh 定向请求和[跨 Gate 控制](../modules/msgq/admission_grpc.go)逐次核对目标。裸地址直连随 [C5](#gd3-c5) 退役。新握手与旧版本不混用。
- **Sched。** [恢复回归](../../txgame/server/services/sched/startup_test.go)复现 Game 尚未公布时先消耗一次执行尝试。保留启动期 Redis 恢复，沿用 [cmod.Input](../../txgame/server/services/sched/modules/trigger.go)。公布成功才启动计时和投递，启动失败不消耗尝试。停领、在途任务记账与原批次重试语义保持。
- **验证范围。** 本机独占 etcd、两套 Redis、MongoDB、NATS。普通与 race 各通过 693 个顶层测试（tx 495、txgame 198），唯一跳过的 `TestNetworkCrashChild` 由通过的父用例在独立进程执行。覆盖 Watch 压缩恢复、启动回滚、正常关闭和 Drained 后立即终止的接管。登录到回包另跑 5 次 race。隔离配置下[跨服务集成](../../txgame/server/tests/integration/)普通与 race 各通过 8 个顶层用例，含组合启动、分进程调用、原 SID 换 CID 及 Sched 重启接管。tx、txgame/server、txgame/gen、txgen、txbot 均通过仅编译检查。未执行正式制品切换与回退。
- **工具衔接。** 独立 Go 调用方经 [OpenClusterObserver](../../txgame/server/internal/config/model.go) 读取实例目录。GD2 当时沿用的旧工具可能误报超时。[GD5-A](#gd5-a) 已迁移 `clusterctl` 和 `txe2e`，未增加兼容登记。

<a id="gd2-locator"></a>
#### 第 3 项 · Locator 按需缓存与静态 Actor 本地准入（已完成）

- **先复现。** [Gate 侧 Link 投递](../internal/cluster/link/node_test.go)预热旧 Game 归属后注销旧实例，保留同一路由的另一实例。Redis 仍指向旧主时，修复前连续 3 轮逐包 HGET。同一 CID 连发 32 包由 32 次降为 1 次，8 个 UID 各发 32 包由 256 次降为 8 次。测量窗口在短期限内，未向其他 Game 改派。
- **按需定位。** [Locator](../internal/cluster/locator/route.go)复用 Otter，每实例最多配置 32,768 条，普通归属写入后 60 秒过期。Gate 发现旧端点缺席时[首次发送前重查](../internal/cluster/link/link_test.go)，仍有归属但缺端点的结果只保留 1 秒，热读不续期。空值不缓存。单用 `singleflight` 只能合并重叠查询，无法抑制串行回源。用同一份在途记录协调查询合并、独立取消和条件失效。[16 路同键冷读](../internal/cluster/locator/route_concurrent_test.go)一次 HGET，首读取消后其他等待者可重查。已观察到换主时不交付迟到旧值或空值，[重复确认与无关旧主解绑](../internal/cluster/locator/route_test.go)不打断有效新主的读取。
- **恢复窗口。** 本机隔离探针在上述 8 个 UID 用例后换绑，约每毫秒检查 Gate 选址。3 轮从发起换绑到选中新主，正常通知约 3.4～3.6 毫秒，直接改 Redis 模拟漏收通知约 991～992 毫秒，各新增一次 HGET。后者取决于短期限的剩余时间，仅测旧端点已缺席的场景。缓存参数为当前实现取值，未做容量压测。
- **准入与排水。** 首次分配与获准冷激活走权威查询。已复现[有退出证明、旧主仍登记却被提前接管](../modules/actor/location/location_test.go)，改为由 Authority 核对目录后才允许条件清理。[稳定归属的静态 Actor](../internal/cluster/node/router_test.go)仍经 Router，按本代实例准入，普通上行与 Tell 不冷建，查到实例后开始排水也不能绕过停止检查。此步暂保留可变关联及非 Actor 有状态入口的接收侧归属检查。见[局部排水与故障隔离](engineering-conventions.md#ec-08)及[定位流程](design.md#instance-routing)。
- **针对性回归。** 本机独占 Redis、etcd、MongoDB。普通与 race 各通过 100 个顶层测试（tx 93、txgame 7），无用例跳过。覆盖 Link、Locator、Node、Actor、Login → Gate → Game、首次绑定、内部调用及关闭。另对 [首绑与退出接管](../modules/actor/location/link_test.go)连续跑 100 轮 race，缓存与投递专项 12 轮 race 均通过。

<a id="gd2-binding"></a>
#### 第 4 项 · 条件绑定与可变关联（已完成）

- **先复现。** [旧实例迟到申请](../internal/cluster/node/binding_test.go)和[两个 Pvp 实例竞争](../../txgame/server/services/pvp/modules/room_binding_test.go)各连续 3 轮复现覆盖新主、迟到清理丢失新归属。旧路径还会在 Busy、Shut 写入，绑定通知未完成就退出。应用侧复现了资格就绪前可查到关联、应答未知时盲目回滚及重入失败撤销原关系。
- **申请与退出。** [BindLocal](../internal/cluster/node/view.go) 仅允许已公布的 Work 实例申请，与 Hang 互斥登记本次工作，等待权威操作及必要通知结束。移除 Node 的覆盖入口，保留 [Game 独占新 RoomID 的指定宿主](../../txgame/server/services/game/resources.go)。复用[既有 Lua](../internal/cluster/locator/bind_node_if_absent.lua)，16 个调用方只取得一次新建确认。[真实 Redis 丢应答](../internal/cluster/locator/bind_reply_test.go)时已写入，关闭 SDK 重试得到 EOF，允许重试则可读回本机且 `created=false`。两者均无新增通知。结果未知不开放、不盲目清理，只有确认本次新增且仍有权释放时才按实例 ID 回滚。
- **接收与应用。** [静态入口](../internal/cluster/node/router_test.go)经 Router 按本代实例或关联准入，非 Actor 有状态入口仍查归属。旧句柄不会跟随换绑，已入箱工作由应用复核资格。[Pvp](../../txgame/server/services/pvp/modules/room.go) 串行协调进入与撤销，房间队列复核成员、操作号及期限后才公布。相同有效资格重入复用原关系。先撤销本地关联，再条件释放归属。清理失败保持失活。申请结果未知可能遗留 Redis 归属，不增加自动接管或补偿。见[时序](design.md#binding-publication)。
- **针对性回归。** 本机隔离 Redis、etcd、MongoDB，tx 和 txgame/server 全包编译通过。普通与 race 各通过同一组 216 个顶层测试（tx 120、txgame 96），无用例跳过。覆盖关闭、最终写回、KCP 退房及换代等。[Gate → Game → Pvp](../../txgame/server/services/tests/gamecluster/internal_rpc_business_test.go) 另连续 3 轮验证真实上行、首次直达操作和仅有 Redis 归属时的拒绝回包，在 Gate 捕获原 CID 和 Seq。未验证客户端消费、正式制品成套切换或容量。当时的工具迁移及回退演练见 [GD5-A～C](#gd5-roundtrip)。

<a id="shared-rpc-acceptance"></a>
### GD3 · 实例独占业务 Unary

<a id="gd3-c1"></a>
#### GD3-C1 · 实例宿主、客户端和整批公布

- **问题与取舍。** 隔离验证中，Gate 已执行原 SID 终止，提前注销却使对端回收连接，调用方只能得到取消。正常关闭先等待响应交付再撤登记。运行期仍可能收到其他来源的退役通知，故按调用借用连接，退役立即停止新借用，归还后物理关闭。复用 [gRPC 排水](../internal/transport/grpcserver/drain.go)。运维 Control 保持独立。
- **本批首调。** [真实 etcd 复现](../modules/discovery/publication_test.go)固定 Watch 尚未消费本批变更的窗口，事务已提交、本地端点仍为空。成功后[按修订合入本批](../modules/discovery/publication.go)，允许同修订完整快照补全，旧快照不得回退身份。失败不公布，目录失效时等完整同步。无需轮询或重投。
- **接入。** [宿主](../modules/rpc/host.go)与[客户端](../modules/rpc/client.go)分开直接授权。按实例登记 Unary、核对唯一目标并绑定所属 Provider。整批成功后开放入站，再启动主动输入。客户端按次解析目标并借用该代连接，超时或断开不自动重投。复用[观测接线](../internal/transport/grpcunary/unary.go)，不新增指标族。
- **验收。** [公开装配](../server/rpc_instance_test.go)覆盖声明顺序、同名方法、首调及越权。[宿主联合回归](../internal/framework/rpc_client_test.go)覆盖公布前拒绝、监听回滚、重复地址、在途响应、排水期间向健康目标冷建连和撤登记。[客户端](../modules/rpc/client_test.go)覆盖同址换代、借用归还、排水与物理关闭。旧 Mesh 和会话控制客户端仍各自工作。
- **回归范围。** tx 十包普通和 race 各通过相同的 278 个顶层用例，独占 etcd 压缩恢复另各通过 1 项。txgame/server 各通过相同的 9 项，覆盖真实 Login → Gate → Game、跨 Gate 接管、重启、Trace 与 Sched 排水。两模块全包编译通过。仅覆盖本机测试宿主，正式制品和往返切换留 GD5。
- **补充结论 A。** 保留同一进程本批实例的原子公布和本机有效目录主动合入，避免本批主动输入抢在首次可见前启动。此约束不跨进程。各实例独立启动，不等待远端业务依赖，远端缺席时由调用方按业务语义处理。

<a id="gd3-c2"></a>
#### GD3-C2 · Actor Call 与生成接线

- **装配。** [生成调用](../../txgen/gen/templates/protocol.go.tmpl)、[引用](../../txgen/gen/templates/actors.go.tmpl)、宿主夹具及 txgame 产物切至实例 Unary。Gate、Game、Pvp、Sched 提供各自的方法，Gate、Game、Sched 另行声明出站能力。Login 无需两者。只有 Gate 使用现行单向连接数配置。生成端不再依赖 Mesh 或 `direct://`，普通 Tell 不变。跨 Gate 会话控制见 [C3](#gd3-c3)。
- **寻址与准入。** [生成引用](../../txgen/tests/testdata/native/client.go.txt)每次调用定位一次，指定宿主跳过实体定位。按首次绑定实际获胜的实例 ID 从本机目录借连接，冷建后复核该代。目标宿主核验实例并绑定目标 Provider，方法权限与冷激活归属仍由应用核验。见[调用时序](design.md#instance-unary)。
- **失败边界。** 已复现建房占位在本机缺端点时未清理。[客户端](../modules/rpc/client.go)仅对调用 gRPC 前的借用失败标记未发送。生成引用返回 `location.ResolveError`，保留底层错误。[建房反例](../../txgame/server/services/game/modules/fightroom_test.go)和[真实 Unary](../../txgen/tests/testdata/native/behavior.go.txt)区分远端执行后返回同码同文的错误。普通调用发送后超时或断开，结果未知，不自动重投。
- **恢复与排水。** [远端缺席](../../txgame/server/services/tests/gamecluster/native_delivery_test.go)不阻止调用者启动，依赖恢复后可复用原引用发起新请求。[Sched](../../txgame/server/services/sched/startup_test.go)按持久化执行标识恢复任务。复现并修正[普通入口关闭时已领取输入无法调用 Actor](../../txgame/server/services/tests/gamecluster/actor_input_test.go)的问题。[宿主](../internal/framework/cmod_rpc.go)按登记类型区分准入，输入排空后封闭 Actor 入口，不识别分布式调用链。等待本地工作和响应交付后再完成持久化收尾。
- **针对性回归。** 普通和 race 各通过同一组 639 个顶层用例。tx 296 项含独占 etcd 压缩恢复，txgen 39 项含生成包动态验证，txgame/server 304 项含 8 项组合及分离部署集成测试与 1 项子进程写回关闭测试。覆盖首次绑定竞争、错目标拒绝、Provider、Trace、取消、[跨进程 Role 调用及积压任务写回](../../txgame/server/services/tests/tasks/task_storage_test.go)。tx、txgen、txgame/gen、txgame/server 全包编译通过。两次空目录生成的 cmd 和 data 与在用产物一致。使用隔离依赖和测试进程，当时的成套切换与回退见 [GD5-C](#gd5-c)。

<a id="gd3-c3"></a>
#### GD3-C3 · 跨 Gate 会话控制

- **接线。** [Gate](../../txgame/server/services/gate/registration.go) 将 Actor Call 使用的实例客户端交给[会话路由](../modules/msgq/admission_client.go)。路由核对角色归属与 Gate 资格，客户端统一借用连接、附加一次目标身份。已移除专用拨号、路由器关闭权和重复连接缓存。单向发送的连接数配置与默认值保持不变。
- **身份与结果。** [未 Ready 退出](../../txgame/server/services/gate/native_login_lifecycle_test.go)按恢复凭据限定原 SID，验票与终止合计最多 5 秒。顶号沿用新票期限。已替换的 SID 幂等返回，旧 CID 的响应只可回放到[仍有效的原 SID](../../txgame/server/services/gate/native_login_restart_test.go)。超时或断连不证明执行结果，不自动补发。
- **回包与退役。** 旧路径两次复现已撤销 SID 却因目录摘除收到取消。[连接借用](../modules/msgq/session_client_router_test.go)覆盖控制执行结束至 RPC 返回，观察者超时不中断回包。旧版[正式宿主](../../txgame/server/services/tests/gamecluster/gate_retirement_test.go)连续三次在旧接入收尾前删除登记。现由[宿主](../internal/framework/drain.go)在响应交付、邮箱和业务交接后撤销联合登记，独立 Gate 保留自行注销与重试。见[时序](design.md#gate-session-control)。
- **范围与验证。** InspectSession 直接读取权威许可。此阶段保留的远程查询协议已在 [C5](#gd3-c5) 退役。未发现需要跨 Gate 查询接入来源或独立发起物理断链的正式调用，接管依赖原 Gate 的本地撤销回调，推送附带断链留 C4。普通和 race 各通过同一组 421 个顶层用例，tx 347 项，txgame/server 74 项含 6 项集成验证。tx、txgen、txgame/gen 与 txgame/server 全包编译通过。

<a id="gd3-c4"></a>
#### GD3-C4 · 确认型命令

- **装配与结果。** [Gate](../modules/gate/gate.go) 将[确认命令](../internal/cluster/gatecmd/commands.proto)登记到会话控制所在的实例宿主。调用方[直接声明客户端](../server/rpc_instance_test.go)。Bind 成功后立即可按 UID 下行，订阅与退订等待本地操作完成，IsOnline 只确认物理映射。[UID 单播](../internal/cluster/link/gate_commands.go)仅在旧目标明确缺失且零接纳时允许改投不同 Gate 一次。指定 Gate、原 CID、超时、断链及无专用回执的错误不改投。见[命令表](adr/0004-cluster-communication.md#completion)和[接线图](design.md#gate-command-delivery)。
- **保留显式批量确认。** [系统通知](../../txgame/server/services/game/handler/role_system.go)和[双 Gate 断言](../../txe2e/tests/test_dual_gate.py)使用频道接纳数，客户端实收不能证明退订后零匹配。Multicast、Broadcast 暂无正式业务等待计数，保留现有显式请求和[验收](../../txgame/server/services/gate/native_batch_test.go)。普通投递仍只确认本地提交。客户端协议及 GateSender 签名不变。
- **局部排水与失败。** 旧链路连续三次复现重复 UID 收到两次及单 Gate 失败被正数掩盖。[新聚合](../internal/cluster/link/gate_test.go)去重，按同一总期限独立完成，排除已知 Hang。成功 4 条、部分失败已接纳 2 条、另一端超时时保留 6 条及两类错误，不整批重发。[断链](../../txgame/server/services/gate/native_disconnect_test.go)仅在接纳成功后针对原 CID。已进入的[命令](../internal/cluster/gate/commands_test.go)和[绑定清理](../internal/cluster/gate/binding_test.go)先于 Link 关闭，不误删新归属。
- **验证边界。** 针对性普通和 race 各通过同一组 512 个顶层用例，tx 421 项，txgame/server 83 项含 6 项集成，txgen 8 项。两份内部协议产物隔离再生成逐字节一致。另跑 txgen/tests 普通回归通过 427 项，未配置 .NET 的两项 Luban 用例跳过。未执行 txe2e 集群演练。旧 DRPC 处理器的去留由 C5 逐项核对，普通发送的队列、连接背压和大规模扇出预算仍由 GD4 验证。

<a id="gd3-c5"></a>
#### GD3-C5 · 联合验收与旧路径退役

- **替代与删除。** [实例业务 Unary](design.md#instance-unary)承接 Actor Call、Gate 确认命令和精确终止原 SID。删除旧 Mesh 的监听、登记、拨号、裸地址和部署配置，移除 DRPC 请求关联、确认分派、回执队列及跨连接恢复。[本地 InspectSession](../modules/msgq/admission_client.go)仍读权威许可，删除无独立调用方的远程查询及生成接口。
- **联合验收。** [退役前后对照](acceptance/cluster-communication-gd3-c5-20261226.md)各跑独立 Login、Game、双 Gate，15 组来源、目标与方法的调用次数一致，24 对 Unary Span 中 22 对跨进程。另验实例授权、同址换代、在途响应、组合部署、最终写回、生成一致性及普通与 race 回归。
- **保留边界。** C5 当时保留 DRPC 握手、心跳与六种单向投递，拒绝旧确认帧降级。保留业务 Unary 的既有观测名称及独立运维 Control RPC。GD4 接替普通投递，当时的工具迁移与换版记录见 [GD5-A～C](#gd5-roundtrip)。

<a id="gd4"></a>
### GD4 · 单向投递与执行

**GD4-C 决策。** [ADR 0004](adr/0004-cluster-communication.md#kernel)记录通信契约，[设计图](design.md#oneway-messaging)区分当前和目标路径。B1～B9 的隔离验证支持以下选择。回环与测试宿主结果不能替代正式制品接入或云端容量验收。隔离报告在工作区 `tx-artifacts/gd4-b*-20261226/README.md`。

- B1～B4 选 **N1 + Static**。Go net 按需建立连接代，每目标静态分摊额度，默认四槽。两槽和五槽仍可按合法整帧和预算选择。按方向区分上行、Tell 和下行，通信头与业务正文独立。
- B5～B6 分读上行与 Tell 的固定头和正文，保留下行完整客户端帧。只对满足[整组前提](adr/0004-cluster-communication.md#send-scheduling)的 Node 省去共享排队，不新增每 Actor 字节计数。持续关注慢消费者和混合入口的驻留，发送额度不能约束接收邮箱。
- B7～B9 选 **T1 + I0**。内部 Tell 按目标实体稳定选路，无发送 Actor 身份。多来源分流没有证明能改善同一邮箱的实际执行吞吐。保留[生成调用](../../txgame/server/gen/cmd/fightroom_handler.go)和[业务编排](../../txgame/server/services/game/modules/fightroom.go)。上行、事件及原 CID 回复按各自身份选路，SID 按实际接纳编号，换 CID 后拒绝旧 Ack。多 Gate 普通投递各自提交，满载不绕行，结果未知不重投。

<a id="gd4-d1"></a>
#### D1 · 公共类型、实例参数与线格式 · 已完成

- [Registry](../internal/discovery/membership/state.go)管理成员状态，[OneWay](../internal/transport/oneway/types.go)定义目标类型、连接事件和组播、频道上限。保留 Actor、Cluster 已公开的使用方式和取值。旧握手 Kind 不进入新协议。
- [Cluster](../modules/cluster/resources.go)承接 `connectionsPerTarget`，移除宿主顶层、Gate 单独透传及项目 `cmods.rpc` 的第二来源。[三环境模板](../../txgame/server/assets/release/runtime.yml)统一使用 `cmods.cluster.connectionsPerTarget`。Gate 和 Node 在建立连接前按自身发送方向检查[静态额度](../internal/transport/oneway/budget.go)。D1 时的 DRPC 只使用统一后的连接数，D3 接管新预算。
- [V1 握手](../internal/transport/oneway/handshake.go)与[七种帧](../internal/transport/oneway/frame.go)独立验证版本、方向、同址错代、取消和空闲、黄金字节、截断粘连、极限目标集合、正文分读与归还。复用 [Packet](../internal/transport/packet/packet.go)，不修改客户端协议、业务 Seq 或 SID 水位。

- **回归。** 正文上限 1 MiB 时，实测 Gate 六槽启动成功、八槽拒绝，Node 六槽因最大组播超限在公布前拒绝。新帧读者曾在内外长度已矛盾时继续等待正文，[仅交付错误头的用例](../internal/transport/oneway/frame_test.go)已先复现再修正。普通和 race 各通过同一组 323 个顶层用例（tx 232、txgame/server 91）。本机独立 Redis、etcd、MongoDB 验证现行 WS、单向 DRPC、业务 Unary、SID 和关闭路径。新握手通过 `net.Pipe` 与虚拟时钟验证，未接入正式 TCP 监听。tx、txgen、txgame/gen、txgame/server、txbot 全包编译通过。

<a id="gd4-d2"></a>
#### D2 · 实例目标与单向发送 · 已完成，D3 接管正式收发

- [Sender 与 Target](../internal/transport/oneway/sender.go)按发送实例和方向管理有效目录。失效时暂停新提交，恢复相同快照复用连接。确认摘除或换址时先封闭旧引用，同一实例重新登记仍共用未结清的槽额度。[连接代](../internal/transport/oneway/generation.go)按需异步拨号，握手后监视断开，关闭等待已退出目录的旧代。
- [稳定选路](../internal/transport/oneway/routing.go)与[即时合批](../internal/transport/oneway/batch.go)遵循 [ADR 0004](adr/0004-cluster-communication.md#send-scheduling)。同槽冷投共用一次拨号，单批最多 64 帧、4 MiB，合法超大帧单独发送。拒绝当场归还，已出队及跨批预取仍计费。部分写失败结束本代，不重投本批和尾帧。
- **验证。** [并发冷投与跨代额度](../internal/transport/oneway/sender_test.go)在默认四槽下向同一实体提交 512 帧，接纳 256 帧，立即拒绝 256 帧。单槽换址时新旧代合计恰好 8 MiB，迟到写失败未误关新代。[断开与关闭](../internal/transport/oneway/generation_test.go)覆盖拨号和握手共用期限、同址错代、部分写、已摘除的迟到拨号和并发关闭。[TCP 回环](../internal/transport/oneway/sender_tcp_test.go)三个方向各解帧 130 条，验证同键跨批顺序、多 Gate 共享广播及同址替换。
- **回归边界。** Messaging 普通 20 轮、race 10 轮通过。`internal/transport/...` 普通与 race 各通过相同的 80 个顶层用例，`go vet` 通过。证据止于远端解帧，未验证新内核下的正式 Link、Actor 入箱或 SID 交付。

<a id="gd4-d3"></a>
#### D3 · 单向收发成套切换 · 已完成

- **正式接线。** [Gate](../internal/cluster/gate/gate.go) 和 [Node](../internal/cluster/node/server.go) 按实例准备[监听](../internal/transport/oneway/server.go)，登记成功后启动接收。当时成员记录的 `messaging` 公布单向端点（[GD5-E](#gd5-e) 改为 `oneway`），保留业务 Unary 的 `endpoint`。[Link](../internal/cluster/link/peers.go) 依据有效完整名单更新目标和路由。目录暂时失效只暂停新提交，同修订恢复也能解除暂停，有效摘除才退役旧目标。tx 和 txgame 正式路径均无旧 DRPC 依赖，不混跑两版。
- **执行边界。** [Node](../internal/cluster/node/router.go) 保留有序 Router 和独立事件队列。[真实 WebSocket 与 BON 往返](../internal/cluster/roundtrip_test.go)验证满箱拒绝先回 3，再回 1、2。[Actor Tell](../internal/cluster/node/router_test.go) 只交正文，验证来源、实体与 Seq，不冷建未激活实例。[连接事件](../internal/cluster/gate/gate_test.go)与上行按同 CID 验证收帧顺序，不承诺两条队列的处理次序。
- **下行。** [原 CID 回复与普通批量](../internal/cluster/gate/delivery_test.go)覆盖换绑、重复目标、组播、频道与广播。[原 SID 回放](../../txgame/server/services/gate/network_pvp_delivery_test.go)分别走普通单向和确认 Unary，核对 Notify 先于 Pong、短断后积压、换 CID 后旧 Ack 不能裁剪及回放不重复执行业务。每组另跑普通、race 各 3 轮。
- **[失败观测](../../txgame/docs/design.md#消息投递与本地拒绝)。** [慢 Gate 满载](../internal/cluster/link/gate_test.go)时普通广播拒绝一次，另一 Gate 仍收到完整 BON。关闭慢目标时 1,024 帧计入已接纳后未写。[部分写](../internal/transport/oneway/generation_test.go)中 64 帧结果未知，其余 6 帧未写，均不重投。修复批量共享封包失败漏计和 `batch_partial` 预绑定名称不一致。
- **验证范围。** 使用独立 Redis、etcd 与 MongoDB。普通与 race 各通过相同的 292 个顶层用例（tx 239、txgame/server 53），覆盖真实监听、宿主和项目业务，所选用例无跳过。两仓定向 `go vet` 通过。当时的正式制品换版和工具验收见 [GD5-A～C](#gd5-roundtrip)。

<a id="gd4-d4"></a>
#### D4 · 静态 Actor 直接准入 · 已完成

- **实际入口。** [生成登记](../../txgen/gen/templates/protocol.go.tmpl)与共享 Handler 分开装配。[Game](../../txgame/server/services/game/binding.go) 选择 18 条 Role 上行，按实体查找。[Pvp](../../txgame/server/services/pvp/binding.go) 的玩家 Play 按本代玩家绑定查找，内部 Act 是按目标实体投递的 Tell。两者的普通消息均可直入。Unary 和直连沿用独立入口。
- **顺序与所有权。** [Node 在公布前统一选择](../internal/actorruntime/router.go)。只要有手写普通入口或 `PostRoute`，整组普通消息都走有序 Router。两条路径[共用本地查找和邮箱交接](../internal/actorruntime/request.go)，失败由入口收尾，成功只由邮箱执行或清队。事件按订阅独立排队。[混合入口测试](../internal/actorruntime/admission_test.go)以框架夹具覆盖三类组合及两种登记次序，另验多读者、停止、缓冲归还和同邮箱 Call 结算。
- **反馈隔离。** [准入拒绝](../modules/actor/call/routes.go)在装配时编码并复制正文，失败阻止启动。可信 Gate 上行拒绝仅向原 CID 携原 Seq 尝试提交一次，Tell 拒绝只计数。业务错误沿用 `Bind*` 回调。[慢 Gate 测试](../internal/cluster/node/feedback_test.go)覆盖冷建连、满载及退役。[真实 BON 用例](../../txgame/server/services/tests/gamecluster/static_admission_test.go)验证执行、未开工清队、满箱拒绝各一次，三个根 Span 结束，只有一个 Handler 开工。
- **验收范围。** 独立 Redis、etcd 与 MongoDB 下，针对性普通和 race 各通过相同的 246 个顶层用例（tx 126、txgame/server 91、txgen 29），所选用例无跳过。三仓定向 `go vet` 通过。空目录两次生成的 txgame 命令产物 133 个文件、txgen 夹具 55 个文件分别一致。本轮未做正式制品换版或容量验收。

<a id="gd4-d5"></a>
#### D5 · 联合回归与旧实现删除 · 已完成

- **退役。** [五仓核对与回归记录](acceptance/cluster-communication-gd4-d5-20261226.md)覆盖 [ADR 删除条件](adr/0004-cluster-communication.md#remove)。已移除 `tx/internal/transport/drpc/` 剩余 14 个文件。删除前后逐包比较五个 Go 模块的依赖，差异仅有旧包及其自测。普通投递只走 OneWay，保留实例业务 Unary 和独立运维控制。当前部署边界见 [ADR 0004](adr/0004-cluster-communication.md#cutover)。
- **执行与退出。** [同一房间](../../txgame/server/services/tests/gamecluster/internal_rpc_business_test.go)分别经 Gate 直达与 Game 转发 Tell 各执行一次，Unary 读回操作数 `0 → 1 → 2`。[并发退役](../internal/transport/oneway/generation_test.go)核对同步拒绝与异步丢弃不重计、旧代额度和缓冲归还。真实 TCP 空闲 33 秒后同连接续发，断开后结清。另验在途回包、排水和 Drained 后接管。
- **范围。** 删除前普通与 race 各 72 项，删除后各通过同一组 492 项，含组合及 Pvp 独立子进程。五模块构建通过。当时的工具、全量生成、制品和版本往返见 [GD5-A～C](#gd5-roundtrip)。

<a id="gd5-roundtrip"></a>
### GD5 · 成套交付与退出判据

[GD5-A～C](#gd5-a) 记录原前缀下两套冻结制品的实测结果。[D3d](#gd5-d3d-locator) 起只交付新版，不建设数据迁移脚本，不再要求新旧版本往返。以 [D4](#gd5-d4) 的同版验收为准。

<a id="gd5-a"></a>
#### GD5-A · 工具迁移与制品冻结（已完成）

- **就绪取证。** [clusterctl](../../txgame/cmd/clusterctl/clusterctl.py) 将本次启动日志的进程身份与 [实例登记](../../txgame/cmd/clusterctl/cluster_probe.py) 对齐，[txe2e](../../txe2e/tests/test_combined_services.py) 按服务核对实际端点。组合部署允许一进程多实例。退役以旧进程的登记全部撤销为准，交接与退出证明另验。
- **接线与命名。** 模组 ID 统一为 `cluster`、`node`。监听文件或目录使用 [TX_CLUSTER_CONFIG](../modules/cluster/deployment.go)。移除 `DUE_MODE`、TOML 顶层模式读取、`IsReleaseMode` 及内部 Node 暴露原始 Link 的两个入口。保留应用环境、Redis 原键空间和客户端握手。Link 仍负责成员订阅、按目标投递及退役，借用 Locator 与实例 Unary。
- **证据。** [GD5-A 记录](acceptance/cluster-communication-gd5-a-20261226.md)覆盖五模块构建、277 份生成文件空目录及再次生成、普通与 race 各 594 项、旧版 1 项与新版 5 项制品冒烟、观测身份及成套配置校验。两版分别验收，未共用持久数据。

<a id="gd5-b"></a>
#### GD5-B · 同版联合验收

**已完成。** [同版验收记录](acceptance/cluster-communication-gd5-b-20261226.md)覆盖五服务单启、组合部署、跨进程业务、Trace、[实体归属](../../txe2e/tests/test_ownership.py)、跨 Gate 换登与局部排水、关闭及同版跨 Game 600 秒自然回写。冻结版 txe2e 首轮通过 22/23 项，修正旧 Pvp 退出后的恢复断言后，原制品单独复跑该项通过。冻结文件未变。普通与 race 各通过 352 个顶层用例。按实际响应量对照两种部署的资源开销，[本机样本不推算云端容量](client-protocol-txbot-plan.md#lobby-capacity)。

<a id="gd5-c"></a>
#### GD5-C · 原数据往返切换

**已完成。** 两套冻结制品当时共用原定位前缀，在同一份数据上完成[旧版 → 新版 → 旧版](acceptance/cluster-communication-gd5-c-20261226.md)。两次切换均先核对全体 Drained、退登记和退出证明，再停服换版。旧票和原 SID 被拒，新票接管同一角色，三段修改按首笔 600 秒排期写回。两项停服到期的 Sched 巡检均在下一段生效一次，取消对照未执行。普通 test 未启用项目 TaskQueue，本轮不覆盖 JetStream 消费恢复。

<a id="gd5-d"></a>
#### GD5-D · 装配职责收口与交付复核

**GD5-A～C 是重构前的冻结基线。** 按[框架术语表](domain-model.md)及服务装配阶段确定的实例所有权，先验证职责能独立成立，再迁移现有调用方。D2 仅做隔离验证，D3 才切换正式接线。D4 验收后由 [GD5-E](#gd5-e) 完成最终清理。下一专项为 [GW](#gateway-cutover)。

<a id="gd5-d1"></a>
##### GD5-D1 · 职责承接复核

**已完成研判。** D1 基线下 CModNode（当时的 `server/cmod_node.go`） 依赖 Cluster，[Node](../internal/cluster/node/server.go) 同时建立通信和本地执行入口。Sched 需要本地 Actor 和定向 RPC，却随 Node 取得单向端点。先将实例身份交还服务宿主，成员有效性、快照、订阅及端点登记归 Discovery，权威归属和按需缓存归 Locator。保留成员变更驱动的连接退役，防止移除 Link 后每次解析都全量读注册中心。

- ActorRuntime 管静态方法、实例表、单邮箱准入和执行退出。OneWay 指 Go net 单向投递能力，负责传输与选路。确认命令与 Actor Call 仍走实例 Unary。三者分别按需装配。
- 宿主协调停领、执行排水、在途响应、最终写回、正常退出确认和登记撤销。保留条件绑定、准入与实例换代契约，不恢复实体绑定等待计数。各职责均有承接者后，退役 CModNode、CModCluster、`actor.Node`、`cluster.Resources` 和 Link 综合代理，保留仍有用途的内部算法。

<a id="gd5-d2"></a>
##### GD5-D2 · 独立装配隔离验证

| 批次 | 验收标准 |
| --- | --- |
| D2a · ActorRuntime | 服务只声明 `actor-runtime` 即可注册静态方法、激活和本地调用，不打开通信端点或依赖发现与定位。验证直接授权、同 ID 跨实例隔离、单邮箱串行与满载、旧代拒绝、完成一次、启动回滚及排水。已开工 Handler、嵌套 Procedure、关闭钩子和后续任务实际退出后才能通过执行等待 |
| D2b · Discovery 与 Locator | Sched 保留 ActorRuntime 和 Unary，无单向监听及其专用订阅。覆盖首次定位、目录变更、远端恢复、在途出站、退出证明与登记撤销。验证稳定命中不逐次扫描注册中心 |
| D2c · OneWay 与组合 | Gate 不装 ActorRuntime 仍可双向投递和执行确认命令。Game、Pvp 保留静态直接准入与混合入口有序分派，覆盖 KCP 本地调用、原 CID 回包、广播独立投递、慢目标、退役及缓冲归还。确认路径可独立于单向连接存在 |

<a id="gd5-d2a"></a>
**D2a 已通过隔离验证。** 同一份无集群配置的服务，声明 `node` 时在 Cluster 预检失败，仅声明 `actor-runtime` 时可在真实宿主中独立启停。Game、Sched 夹具同时装配，各自注册同名 Kind、激活同一 ID，互不借用执行权或关闭权。抽取现有内核、Call 和 Sched 生成绑定片段，验证 7 个静态方法登记。以 List 核对未授权来源拒绝、原 Trace、正确实体及 BON 响应，未发起网络 RPC。

- **目标授权。** 仅接公共模组生命周期的对照能隔离实例表，但跨实例沿用来源 Provider、无来源缺失 Provider，分别连续复现 3 次。副本复用 [BindService](../internal/framework/runtime_access.go)，在冷建资格核验前和本地调用入箱前切到目标实例。同实例保留事务，跨实例隔离来源事务和缓存，业务侧无需持有绑定器。
- **执行退出。** 32 个并发首次激活仅发布一代。混合本地投递与调用按入箱顺序执行，满载、自停、迟到核验、取消和 panic 分别验证拒绝或单次结算。先通知关闭准入，再停服务任务，最后等待执行退出，避免阻塞依赖服务任务退出的关闭钩子。验证已开工的嵌套事务、同步提交后过程、钩子追加的任务以及 Init / Start 失败回滚。
- **证据范围。** 五仓外 `tx-artifacts/gd5-d2a-20261226` 保存副本接线、反例和复跑入口。普通与 race 各通过 20 个隔离顶层用例 × 10 轮，另各通过 13 个原路径顶层用例，无跳过。执行包无集群或传输依赖，Call 仍经观测包间接编译 gRPC。尚未切换正式代码，真实发现与交接、单向入口和全量生成分别留给 D2b、D2c 和 D3～D4。

**D2b、D2c 已通过隔离验证。** 五仓外 `tx-artifacts/gd5-d2b-20261226`、`tx-artifacts/gd5-d2c-20261226` 保存副本与对照证据。D2b 复用发现目录后，首绑及复用共 1,024 次、另 32 个实体冷建，目录前缀读取增量为零。保留权威 Redis 读写。D2c 验证 Gate 无 ActorRuntime 的双向投递、Sched 只发 Tell 不开接收资源，以及混合入口的有序分派。确认扇出需按发现目录选择目标，不能依赖单向连接表。上述数字及接线只描述副本。

<a id="gd5-d3"></a>
##### GD5-D3 · 正式迁移与删除

1. **[D3a 已完成](#gd5-d3a)** 迁移 Discovery、Locator 与交接。确认退出与撤销登记保留各自的成功进度。
2. **[D3b 已完成](#gd5-d3b)** 独立装配 ActorRuntime，迁移静态方法和本地生命周期。复用宿主的实例绑定，覆盖冷建核验和 Handler 两处目标授权，保留事务边界、Trace 及已接纳工作收尾。
3. **[D3c 已完成](#gd5-d3c)** 独立装配 OneWay，按发送、接收与确认职责迁移 Link、Gate 和 Node 剩余入口。按实际的实体绑定准入和退出证明职责交付 `entityHost`，验证 Sched 无单向监听仍能承接实体。保留现行通信帧、BON、客户端协议及局部排水隔离。
4. **[D3d 已完成](#gd5-d3d-locator)** [Registry 已收归 Discovery 内部](#gd5-d3d-discovery)，[公开接线、生成产物及就绪工具已切换](#gd5-d3d-wiring)。新版使用独立的 `/locator` 键空间，验证相同前缀下的实例接管。

<a id="gd5-d3a"></a>
**D3a 正式迁移已完成。** [服务装配](../server/assembly.go)按实例提供 `locator`，定位资源与通信监听独立。Sched 当时直接借用定位和发现，仍由 Node 间接启用 Cluster。单向监听已在 [D3c](#gd5-d3c) 移除。

- **目录与资格。** 旧路径已复现发现目录失效时仍能经另一份名单改绑。现在受管通信订阅和 [EntityTargets](../modules/discovery/directory.go) 使用同一份本机有效快照，含已提交的本批登记。按实例 ID 检查原宿主，按服务筛选显式声明 `entityHost` 的候选，保持 Work 与接收侧准入。独立观察工具可单次查询。验证本地与远端投影、Watch 断开及压缩后恢复、同址换代、条件清理和首次绑定竞争。
- **关闭。** 旧路径已复现第二份证明写入失败时第一条登记已撤销。[交接](../internal/framework/drain.go)改为先收齐证明，再由 Discovery 撤销进程租约。[失败续做](../internal/framework/stage_progress_test.go)保留已成功的确认，[双宿主](../server/node_location_shutdown_test.go)核对正常关闭时两条登记在同一 etcd 修订删除，启动失败不签发证明。单独登记的宿主仍自行注销。
- **验证范围。** 本机专用 etcd、Redis、MongoDB。普通与 race 各通过 tx 372 项、txgame 40 项，按包和顶层用例去重。另各通过 2 项仓外夹具，使用独立工具进程核对旧 Game 退出、后继成员和保留归属，以及两代 Sched 的首绑、退出与重绑。tx、txgame/server、txgen、txbot 全包编译通过。当时未切换 Redis 键空间，此处不替代 D4 的正式制品验收。

<a id="gd5-d3b"></a>
**D3b 正式迁移已完成。** [ActorRuntime](../server/cmod_actor_runtime.go) 按实例独立装配。Game、Pvp 和 Sched 直接声明 `actor-runtime`，通过 `CMods.ActorRuntime` 取得 `*actor.Runtime`。[lifecycle.New](../modules/actor/lifecycle/entities.go) 与生成宿主夹具同步切换，生成方法签名不变。Node 借用同一份执行内核。参见[实例内职责图](design.md#actor-runtime-assembly)。

- **执行与授权。** 仅本地执行无需通信配置、发现、定位或监听。静态登记在开放时冻结，跨入口复用同一邮箱。冷建核验和入箱前绑定目标 Provider，[同实例保留事务，跨实例隔离来源事务与缓存](../server/actor_runtime_test.go)，保留期限和 Trace。
- **回滚与排水。** 复现并修复两处迁移回归。通信准备失败时，[服务回滚中的 Tell](../server/node_test.go) 在通信入口拒绝，保留原始错误。关闭期限先到时，[执行者](../internal/actorruntime/runtime.go) 仍等待在途工作、钩子及后继 Task 结束，再交回期限错误，阻止本轮继续写回或签发退出证明。观察者等待独立限时。
- **承载资格。** [对照实例](../server/locator_test.go) 同时装配本地 Actor、Discovery、Locator 和 Unary，已激活本地实例仍不可获分配，退出时无证明。另一个实例未登记 Kind 也可通过绑定入口承载实体。保持 `entityHost` 为发现事实，该阶段由接入实体绑定与交接的 Node 公布，不从通用模组组合、方法数或通信端点猜测。Sched 当时仍声明 `node`，业务不再持有 Node 视图。
- **验证范围。** 本机隔离的 etcd、数据 Redis、Save Redis、MongoDB 与 JetStream。按包和顶层用例去重，普通与 race 各通过 tx 356 项、txgame 160 项、txgen 6 项。包括 Sched 单启、组合正反序、独立进程重启补执行、Role 访问 Room、Fusion 收尾和 Drained 后停止或立即终止再接管。生成夹具另以临时 Go overlay 去掉内层固定的 `-race` 复验普通模式。四个 Go 模块全包编译、三仓针对性 vet 通过。
- **开销边界。** [BenchmarkActorCall](../server/actor_call_test.go) 迁移前后分时短测的耗时有差异。停止并行编译后，使用留存的原执行代码与新版交替运行，各 6 轮 × 20,000 次。两组均为 5 次分配，耗时中位数分别为 1,435 和 1,419 ns/op，未复现稳定差距。仅覆盖本地调用，不代表集群性能或 D4 制品验收。

<a id="gd5-d3c"></a>
**D3c 正式迁移已完成。** [OneWay](../server/cmod_oneway.go) 与 [EntityHost](../server/cmod_entity_host.go) 分开装配。`oneway` 提供定向 Tell。`entity-host` 把实体承载资格和退出证明责任绑在一起。保留原有启动、准入、排水、持久化与退出交接阶段，见[实例内职责图](design.md#actor-runtime-assembly)。

- **双向投递。** Gate 无需 ActorRuntime。各实例按方向从[同一套通信资源](../internal/cluster/link/oneway.go)取得收发入口。Gate 启动失败只归还本次准备的上行和监听，解除冲突后可再次启动。确认广播与频道发布按[发现目录的 Unary 目标](../modules/discovery/directory.go)独立扇出。复现旧路径漏掉无单向地址的两个目标，修复后覆盖全部成功、部分失败、排水、有效空目录和目录失效。
- **顺序与授权。** Game 和 Pvp 经 Node 接入路由并引入 `entity-host`。使用[混合入口夹具](../../txgame/server/services/tests/gamecluster/mixed_admission_test.go)验证同一 CID 下手工和生成路由先后次序互换，满箱只拒绝第三条，核对原 CID、Seq 和实际执行身份。通过[定向发送](../server/oneway_test.go)验证直接授权、连续投递及关闭后拒绝。复现并修复 Init 提前发送占用接收资源、纯发送实例公布后才发现单槽预算不足。
- **Sched。** [正式声明](../../txgame/server/services/sched/registration.go)只承载实体和提供业务 Unary，不装配 Node、Cluster 或 OneWay。核对首次定位、执行、排水与退出证明。[额外启用 Tell](../../txgame/server/services/sched/communication_test.go)时按需订阅成员，实际执行远端 `FightRoom.Act`，不监听、不公布单向地址，Redis 两类位置频道均无订阅。
- **验证范围。** 本机独立 etcd、数据 Redis、Save Redis、MongoDB 与 JetStream。按包和顶层用例统计，普通与 race 各通过 tx 426 项、txgame 154 项，两轮用例清单一致。Gate 异常断开子进程由父用例驱动，不单独计数。四个 Go 模块全包编译通过。未改生成契约、通信协议或 Redis 前缀。
- **衔接。** [clusterctl](../../txgame/cmd/clusterctl/cluster_probe.py) 和 [txe2e](../../txe2e/tests/test_sched.py) 在 D3c 时仍按旧 Node 登记校验 Sched 的 `kind`、`alias` 及 `messaging`，会误判就绪。[D3d 已同步工具](#gd5-d3d-wiring)，D4 再验正式制品及往返切换。两仓定向 `go vet` 仅 [Discovery 登记](../modules/discovery/publication.go) 报告嵌入类型重复声明 `id`、`state`、`entityHost` 标签，使用 D3c 前源码复验一致。已在 [D3d](#gd5-d3d-discovery) 修正并复验。

<a id="gd5-d3d-discovery"></a>
**D3d · 发现登记与成员目录。** [宿主](../internal/framework/publication.go)按服务装配确定实体资格。[Discovery](../modules/discovery/publication.go)持有登记更新与撤租权。通信入口只借用[成员句柄](../internal/discovery/membership/directory.go)，独立宿主仍自行登记。见[目录关系图](design.md#discovery-members)。

- **字段与投影。** 复现 `id`、`state`、`entityHost` 标签重复、替换快照后沿用旧成员字段及通信声明误授实体资格。三个字段统一由实例登记保存。核对[本机认领与远端 Watch](../modules/discovery/publication_test.go)以及[观察工具](../server/node_network_test.go)的权威直读。后者曾将无单向地址的实例列入单向名单，排水时也可能继续读到可扇出状态。
- **更新与交接。** [状态更新](../modules/discovery/membership_update_test.go)按原租约和修订条件提交，保留其他字段。换租约、登记丢失或句柄关闭后不得重建。通信关闭不撤销进程登记，业务收尾与正常退出证明仍在统一撤租前完成。受管订阅共用有效目录，失效不能视作成员清空。
- **本机回归。** 使用隔离的两套 etcd、数据 Redis、Save Redis、MongoDB 与 JetStream。按包名和顶层用例去重，普通与 race 各通过 tx 507 项、txgame 154 项，含在途更新取消与等待、全体退出证明、最终写回和 Drained 后接管。10 个关键用例两种模式各连续通过 3 次，已计入上述数量。四个 Go 模块全包编译、tx 与 txgame 定向 `go vet` 通过。
- **衔接。** 发现迁移时保留的组合视图与工具差异已在[公开接线切换](#gd5-d3d-wiring)中处理。

<a id="gd5-d3d-wiring"></a>
**D3d · 公开接线、生成与就绪工具。** 已移除 CModNode、CModCluster、`actor.Node`、`cluster.Resources` 及 `Resources.Registry`。不再注册 `node`、`cluster` 模组。现行接线见[能力关系](design.md#actor-runtime-assembly)及[声明示例](api-reference.md#actor-communication)。

- **显式接收。** Game、Pvp 直接声明 `actor-runtime`、`locator`、`entity-host` 及 `server.OneWayOptions{ReceiveActors: true}`。ActorRuntime 承接方法与本地执行，EntityHost 管理本实例的条件绑定和退出交接。[Gate](../../txgame/server/services/gate/registration.go) 分别借用 OneWay、Locator，自行准备接入入口。下行确认命令仍要求直接声明 `rpc-client`。内部 Link 和接收路由保留，`cluster.Config` 只承载参数。
- **反例与修正。** [Sched](../../txgame/server/services/sched/communication_test.go) 默认不选 OneWay。额外选用普通 `oneway` 时，仍可首次绑定、向远端发 Tell、独立排水及签发证明，不读监听文件或公布单向接收地址。[独立 Gate](../modules/gate/gate_test.go) 曾因构造时重读环境变量而换用另一地址，现沿用本次打开的配置快照。
- **生成。** [模板](../../txgen/gen/templates/protocol.go.tmpl)在定位前拒绝未装配的 Call 或 Tell 发送能力，避免先申请归属再因空发送器失败。业务方法签名及正文协议未变。两次空目录导出、再次生成与工作区逐字节一致，txgen 夹具 55 个、txgame 命令 133 个及数据 39 个、txbot 5 个。
- **就绪。** [clusterctl](../../txgame/cmd/clusterctl/cluster_probe.py)和[txe2e](../../txe2e/tests/test_sched.py)从服务身份、实体资格、工作状态及实际端点判断。用临时测试入口从真实 etcd 读取 Game、Pvp、Sched 组合登记，逐一核对实例身份和 Unary 地址。仅 Game、Pvp 有单向接收，Sched 无 `kind`、`alias` 和 `messaging`。普通及 race 均通过。
- **本机回归。** 隔离依赖下普通与 race 各通过 tx 525 项（含 3 项内核联合用例）、txgame 161 项，按包与顶层用例去重。9 项关键用例两种模式各连续通过 3 次，已计入总数。txgen 两种模式各通过外层 30 项、生成包内 12 项。四个 Go 模块全包编译和定向 vet 通过。clusterctl 24 项与 txe2e 非系统测试 169 项通过。27 项系统测试未纳入本轮。此处不替代 D4 新版正式制品验收。
- **部署字段。** 单向成员标识 `kind=node` 和监听文件中的 `cluster.node` 为端点和部署字段，不参与模组解析。

<a id="gd5-d3d-locator"></a>
**D3d · 新版 Locator 前缀已统一。** [项目配置](../../txgame/server/internal/config/model.go)和 [clusterctl](../../txgame/cmd/clusterctl/clusterctl.py) 以同一部署根加 `/locator`。宿主与独立探针读取项目配置或就绪清单的 `locatorPrefix`，[合服验收](../../txe2e/tests/test_merge_wiring.py)交叉核对。保留定位 Redis 路由、etcd 目录及发号、业务数据和调度键约定。

- **范围。** 先前隔离试验确认，直接切到空前缀会绕过已有归属的退出证明核验。按[新版部署边界](adr/0004-cluster-communication.md#cutover)使用独立环境，保持旧数据不动。跨前缀迁移、逆向恢复及跨版本兼容不纳入交付。
- **针对性回归。** [三套环境装配](../../txgame/server/internal/config/framework_test.go)与[合服探针](../../txgame/server/tools/acceptance/merge-observe/main_test.go)先复现旧后缀，修改后通过。专用 Redis、etcd 下普通和 race 各通过同一组 67 个顶层用例（tx 25、txgame/server 42），覆盖归属、条件清理、调度及写回退出。clusterctl 相关 Python 测试 25 项通过。
- **同版交接。** 另用临时夹具在 clusterctl 渲染的 test 配置下连续启动两代 Sched，普通和 race 各通过一次。独立调度探针核对绑定，调度和账号探针核对退出证明。首代排水前无证明，排水后原归属和证明保留，下一代读取原值后接管。未重跑跨版本验收。

<a id="gd5-d4"></a>
##### GD5-D4 · 成套交付复验（已通过）

2026-12-27 · [复验报告与脱敏证据](acceptance/cluster-communication-gd5-d4-20261227.md)。只核对 `/locator` 新版数据空间与同版交接。

- **交付输入。** 按 [ADR 删除条件](adr/0004-cluster-communication.md#remove)复核 [C5](#gd3-c5)、[D5](#gd4-d5) 和 [D3d](#gd5-d3d-wiring)。五仓依赖核对与五模块构建通过。277 份产物在空目录生成、二次生成与工作区中逐字节一致。普通及 race 各通过相同的 846 项，子进程专用入口的独立跳过另记。
- **正式制品。** 23 个系统场景全部通过。五服务单启、两种顺序的双服务及五服务组合、同址换代另验。五服合启有 5 个服务实例，Game、Pvp、Sched 承载实体，Gate、Game、Pvp 启用单向接收，除 Login 外各有业务 Unary。拆分、组合与跨 Gate 换登按真实 Trace 核对。
- **关闭与接管。** 核对 Drained、必要退出证明、登记撤销及旧归属保留。后继实例接管后原票与 SID 失效，Sched 恢复停服期间到期的任务。跨 Game 读回同一角色，沿用首次 600 秒排期自然写回，停服前后 Mongo 一致。判据见 [EC-09](engineering-conventions.md#ec-09)、[术语](domain-model.md#topology)、[装配与交接](design.md#actor-runtime-assembly)及[接入说明](api-reference.md#actor-communication)。

<a id="gd5-e"></a>
#### GD5-E · 退役清理与最终复验

- **职责。** [定向 Tell](../internal/cluster/link/node_client.go) 不再处理空实例自动寻址，Gate 上行保留独立选路。移除 [View](../modules/actor/location/location.go) 的解绑要求与 Link 转发，迟到清理由 Locator 验证，接管仍需权威目录和退出证明。移除无消费者的成员权重。
- **命名。** [OneWay](../internal/transport/oneway/) 对应 `oneway` 模组、发现字段和 `oneway://` 地址。同步独立登记、联合登记、目录投影、[clusterctl](../../txgame/cmd/clusterctl/cluster_probe.py) 与系统用例。业务 Unary 使用 `UnaryMetrics`、`--metrics-unary` 和 `channel="unary"`，同步 [Prometheus 告警](../../txgame/monitoring/docker/prometheus/alerts.yml)及仪表盘。无别名、双写或跨版本入口。历史报告保留当时口径。
- **验收。** [GD5-E 复验](acceptance/cluster-communication-gd5-e-20261227.md)已通过。五模块依赖核验通过，277 份生成物与 D4 空目录重建和二次生成清单一致。50 包普通及 race 各通过 846 个顶层用例。新版普通 test 制品通过五服单启与合启、实例换代、目标定位、跨 Gate 接管、Unary 指标、Trace 及退出交接复验。600 秒自然回写沿用 [D4](#gd5-d4) 的验收记录，本轮未重跑。

<a id="gateway-cutover"></a>
## GW · 标准玩家接入重构 · GD 验收后

**交付边界。** Gate 仍是 txgame 的逻辑服务。tx 提供[标准接入流程](design.md#gateway-boundary)，项目定义身份、账号与选角、准入及顶号策略、恢复凭据和 `Role.Enter` 等业务准备。沿用 GD 的通信与确认能力，避免在 Gateway 内重建发现、连接或 RPC 管理。

| 批次 | 工作与验收条件 |
| --- | --- |
| GW1 划分接入职责 | 沿[装配](../../txgame/server/services/gate/registration.go)、[网络](../../txgame/server/services/gate/network.go)、[准备与 Ready](../../txgame/server/services/gate/control.go)、[接管](../../txgame/server/services/gate/sessions.go)、[下行](../../txgame/server/services/gate/downlink.go)划分通用流程和项目回调。优先由服务直接持有，只在确有独立托管需求时引入 CMod。用替代策略夹具验证 tx 无需引用项目类型或固定逻辑服务名 |
| GW2 迁移状态机 | 复用 [gate](../modules/gate/)、[agent](../modules/agent/) 和 [msgq](../modules/msgq/) 的有效能力。新登录和原 SID 恢复均在接纳邮箱后执行业务准备，复核会话与当前 CID 再发 Ready。验证准备中断、顶号、登出、[新 SID 的 Ready 提交失败与已就绪后发送超时](../../txgame/server/services/gate/native_queue_wait_test.go)分别清理或保留。停服等待连接、准备任务与邮箱收尾，迟到解绑只释放原绑定 |
| GW3 复用与交付 | txgame 只保留业务策略与装配，用第二套身份与业务准备策略复用同一接入实现，无需复制 SID 绑定、恢复、迟到响应隔离及回放逻辑。用[双 Gate](../../txe2e/tests/test_dual_gate.py)、[订阅](../../txe2e/tests/test_lobby_control.py)、[重启](../../txe2e/tests/test_gate_restart.py)与[战斗恢复](../../txe2e/tests/test_battle_resume.py)验证普通制品。迁走通用逻辑后才删除应用内重复实现与无使用者的转接 |

**GW 退出判据。** 原 Gate 持有有效 SID 时，换 CID 后按累计 Ack 回放未确认原帧，旧 Ack 不能裁剪新接入，迟到响应不改投新 SID。确认[短断期间从冷缓存按 UID 下行](../../txgame/server/services/gate/native_login_test.go)仍能到达原邮箱。跨 Gate 接管时，[旧归属仍有效且无法确认撤销](../../txgame/server/services/gate/native_crash_test.go)就不能接纳新 SID。原 Gate 重启后只能重新登录，不迁移旧邮箱。Pvp 继续独立验票、恢复和追帧，[只访问已有房间](../../txgame/server/services/pvp/admission_actor_test.go)。验证复用无需建设第二款游戏。原 CID 不变时的 Game 摘流恢复仍归 [L2-D](#l2)。

<a id="sched-execution"></a>
## SCH · 调度与任务执行分离 · 独立专项，待排期

不改变 GD、GW 的交付顺序。当前 [Sched](../../txgame/server/services/sched/service.go) 仍同步调用 Game 并记录业务结果，保留 GD 对实例定向、依赖恢复与在途排水的验收。

- **SCH1 · 划分数据与执行职责。** Sched 负责触发时间、批次、补漏与调度状态。能独立持有和幂等提交的数据可直接写入，例如独立的邮件追加记录。需要 Game 执行或分摊的任务交给 Game，不绕过角色串行、Procedure 和 Fusion。逐项定义完成口径，不为普通任务统一增加结果回传。
- **SCH2 · 可靠交付。** 沿用[调度记录](../../txgame/server/services/sched/modules/internal/scheduler/module.go)先持久化 Active 与稳定 ExecutionID，再由 [TaskQueue](../modules/tasks/tasks.go) 发布到 JetStream。区分到期、发布获确认和业务完成。覆盖 Game 缺席及恢复、发布结果未知、收到 PubAck 后未更新调度记录即退出，恢复时按原批次补漏，不能生成新批次盲重投。
- **SCH3 · 分摊与幂等。** 多个 [Game 消费者](../../txgame/server/services/game/tasks.go)共用持久消费者，按独立业务分片领取，以批次及分片或收件人标识去重。验证持久提交后再确认、确认丢失、跨周期迟到、暂停取消与排水。避免拆分后仍全部串行投给同一个全局 Actor。
- **SCH4 · 迁移与退役。** 用 [rank.inspect、rank.inspect.periodic](../../txgame/server/services/sched/jobs.go)验证新旧结果与追补语义，核对[现有 32 天去重窗口](../../txgame/server/services/game/modules/internal/rank/scripts/inspect_scheduled.lua)与可重放期限。保留 GlobalSchedActor 的管理调用。核清调用方、生成输入与测试夹具后再退役闲置的 RunScheduled 和 Sched 出站授权。此专项不引入发奖或邮件系统。

<a id="service-lifecycle"></a>
## Service 与 CMod 生命周期协调 · 独立专项，待排期

当前沿用 [ADR 0006 的生命周期契约](adr/0006-service-assembly.md#lifecycle)。暂停深入设计与 E1～E3 隔离验证，保持 GD → GW 的交付顺序。[节点生命周期与故障隔离](#node-lifecycle)中的摘流、滚动发布与实体迁移另行研判。

- **职责与用法。** 立项时结合 [GW 的接入资源归属](#gateway-cutover)和 [SCH 的任务交付边界](#sched-execution)，用五种服务的装配与业务代码比较现有两组回调、由 CMod 管理各自能力和宿主统一分阶段调度。Service 已是依赖图根，需区分图内先后顺序与跨阶段完成条件。重点核对业务开发者还需实现哪些回调，避免 Service 重复管理模组资源。
- **启动与回滚。** [Login](../../txgame/server/services/login/service.go#L92) 在 Init 已启动 HTTP，隔离验证中仅跳过 Drain 会使收尾等待超时。复核资源准备、业务准入与主动领取的分界及 OpenInput、StartInput 的复用。覆盖仅进入 Init、Start 部分失败与组合部署回滚，先解除阻塞再等待，回滚不签发正常退出证明。
- **排水与验收。** 验证在途响应、Gate 会话交接、Game 已领任务与 Actor 退出、Pvp 原连接终局通知及 Sched 恢复时点。保留 Procedure 完成 → 业务最终写回 → 下游排水 → 交接确认 → Drained 的顺序，失败时保留必要依赖。复验 [Drained 后立即终止仍可接管](#sa4-d)，对照正常 Stop 的资源释放，完成普通及 race 回归。
- **待复现。** [Pvp Stop](../../txgame/server/services/pvp/service.go#L100) 将 [KCP 停止时缓存的错误](../../txgame/server/services/pvp/network/server.go#L139) 包装为 `ErrStopDeferred`。核对已停止但清理报错时是否会反复推迟后续释放，区分清理失败与工作尚未结束。

<a id="protocol-serialization"></a>
## 跨语言通信协议与序列化 · 独立验证已收口，正式接入待排期

2026-12-25 · **后续独立 feature 优先接入标准 Protobuf + D-K8s。** [pb-BD 交接记录](../../pb-BD/HANDOFF.md)中的 P1～P4 已完成样例验证，正式工程尚未接入。启动时先记录工具及各仓版本，复现实验，再按交接记录第二节接入正式工程。`pb-BD` 保持冻结，仅供复现与对照，不引入运行时依赖，不直接合并实验补丁或生成产物。旧 `feature/protobuf-client` 的 P1/P2 仅作历史对照。MessagePack 暂缓，未做直接性能对照。

**接入边界。** [GD 集群通信重构](#communication-cutover)期间沿用现有客户端协议和 BON 业务正文，GD、GW 顺序不变。按 [ADR 0004](adr/0004-cluster-communication.md#wire) 分开验收客户端与集群内部正文，业务字段不进入单向通信头。内部 RPC 单独评估强类型 Protobuf + gRPC 迁移。

- **生成与演进。** Go Struct / Interface 是唯一人工维护的协议源。txgen 跟随 Kubernetes `go-to-protobuf` 为原始 Go 类型生成编解码方法，保留 B 标准 DTO 作对照。客户端使用生成的标准 `.proto`、protoc 和语言插件。字段用 `pb:"1"` 显式编号，与 Store FieldID 独立，删除编号保留为 `reserved`。按原始命令名 UTF-8 计算 FNV-1a32 MsgID，校验碰撞与保留号。永久保留已发布声明，验证 `@deprecated`、`@disabled` 和跨版本描述符兼容性。
- **事务与下行。** 保留 Unary，业务决定 Notify 的内容、时机与汇总方式。单条直发，多条用 BatchMessage 保序，响应默认最后，全批成功再 Ack。验证同接收者同步调用链的 Collector、保存点回滚、提交后失败仍投递已提交通知、编码所有权及回放。业务 GD 重构从交接记录第三节接手，保留 StoreView 与快照；第四节 P5 大型战场多帧同步仅为候选验证，尚未启动。
- **迁移验收。** 复核空目录生成与重复生成、嵌套结构的客户端和内部 RPC 字段可见性、公网解码安全及新旧端互通。以 BON 为现状基线，按真实完整帧复测 CPU、分配、延迟与带宽。明确发布顺序和回放缓存切换策略，完成 Go、TS、Unity/C#、txbot、txe2e 及 Gate、Direct、KCP 真实链路验收后移除 BON。

<a id="actor-residency"></a>
## 后续架构研判待办 · Actor 自动回收与单节点容量管理

**独立待办，暂未排期。** 保持 [A4 交付范围](#actor-a4-f)及现行驻留契约。下述候选尚未选定为生产策略。

**风险。** Role 按需激活，断线、登出、SID 过期均不触发回收。若持续有不同角色访问同一 Game，即使在线人数稳定，实例数、goroutine 数和邮箱内存仍会随本次进程运行期内激活过的不同角色数增长。[A4-F 本机样本](acceptance/actor-runtime-a4-f-20261218.md)中，执行过一次 Ping 的空闲 Role 每实例堆栈增量的六轮中位数约 23.2 KiB，每实例常驻一个 goroutine。Node 退出计数只负责等待，单个邮箱容量也不限制实例总数。该风险尚未量化为生产容量上限。

**优先候选。** 对照现行驻留与单独过期，评估 [SessionDone](../modules/msgq/session_done.go) 定向提示配合 Otter 过期兜底。GD 只保留通用定向投递能力，本阶段不增加回收命令、SID 字段或策略配置。

- **触发窗口。** 复用 [Gate 的结束观察](../../txgame/server/services/gate/downlink.go)。物理 Disconnected 可能迟到，短断和原 SID 换 CID 均不触发 SessionDone。信号仅证明本地邮箱移除，不代表解绑完成或没有新会话。只查已有宿主，不创建归属、不为回收激活 Actor，不走[全体订阅实例](../internal/cluster/link/node_client.go)及[全体 Actor 广播](../internal/cluster/node/router.go)。
- **隔离。** 旧 SID 结束时新登录可能已经复用同一代 Actor。现行 [Role.Enter 参数](../../txgame/gen/cmd/role.go)只有 GateID 和 CID 等信息，先设计如何核验当前会话和本代活动。验证迟到、重复、丢失通知及查询结果未知，不凭 IsOnline、Actor 代次或到期单独决定销毁。回收不自动解除 Game 归属、删除角色数据或终止 SID。
- **过期兜底。** 覆盖[仅建角](../../txgame/server/services/game/handler/account.go)、[离线任务](../../txgame/server/services/game/tasks.go)、内部调用及 Gate 异常退出。现行 [EntityCache](../modules/entitycache/cache.go) 已使用 Otter。若复用其过期能力，仍由 Actor 运行时独立核验回收资格。比较激活登记、到期复核与逐次访问续期的成本，避免同时维护两套退出逻辑。tx 提供通用安全退出能力，项目按 Kind 选择策略，Room 仍由业务决定终局。

**先验证两项契约。** [Kind 实例表](../internal/actorruntime/kind.go)隔离同 ID 的新旧代，在线回收还须覆盖以下情况。

1. 已登录玩家静默后仍可发送上行。[Context.Next](../internal/actorruntime/request.go)只查已有 Role，[获准激活的入口](../../txgame/server/internal/routing/entities.go)不会由普通上行自动触发。验证首条消息、重激活授权与顺序，以及 Busy 允许热访问但拒绝冷建时的存量访问。
2. [RequestStop](../internal/actorruntime/actor.go)允许清理未开工消息。在线回收须协调新准入、在途写者、邮箱积压、执行中的 Handler、已接纳 Procedure、实际退出和再激活，保证实体串行及正常服务期间应执行的工作。邮箱为空或等待超时不足以证明安全。

**评价。** 在在线量稳定、不同角色持续轮换时，比较驻留峰值及趋势、回收延迟、重激活、扫描计时、热路径锁竞争和内存成本。必要时再对照容量驱动淘汰。区分本地资源保护、原归属再激活和新分配，与 [Fleet / Allocation](adr/0002-service-lifecycle.md) 分工。详见[生命周期图](design.md#role-residency)。

## v2.6.8 升级收尾

当次升级以官方标签 `v2.6.8` 为基线，当前分支与本地依赖见 [Due 维护约定](due-fork-retention.md)。同一普通 test 归档的拆分、合启与最终 Mongo 读回均通过，见 [升级补验](../../txgame/docs/acceptance/due-v268-package-20261128.md)；19 条进程退出记录均为 0，临时依赖已回收。旧 N3 九项结果保留原构建适用范围。本轮不提交、不压测、不扩展生产链路。

## 生产待办与进入条件

以下为尚未覆盖的验收或部署事项，不是已经批准的自动执行清单。开启前确定实际需求、范围与验收标准。

| 事项 | 进入条件与责任边界 | 需要补齐的证据 |
| --- | --- | --- |
| 生产接入与部署 | 应用确定认证、密钥、限流、Gate 稳定地址、备份和升级策略；复用[部署要求](design.md)，不把示例能力等同生产就绪 | 部署契约及恢复步骤在目标环境可执行；控制面认证或 TLS/mTLS 等实现需求另行确认 |
| 日志出口一致性审查 | 云端日志接入前按 [EC-11](engineering-conventions.md#ec-11) 单独审查 tx、txgame。覆盖[进程入口](../../txgame/server/cmd/server/main.go)的早期报错、运行失败和 Trace 收尾，以及异常恢复和第三方输出。区分运行日志、工具输出和运行时崩溃诊断 | 采集三种环境正常及失败路径的原始 stdout、stderr，核对[事件字段](api-reference.md#log-fields)、级别与敏感信息。test、release 的运行日志默认可逐行解析 JSON 且无 Debug 明细，debug 保留可检索字段。列出无法接管的出口及采集边界 |
| 当前版本大厅集群容量与长期稳态 | [2 万名活跃玩家的大厅往返](client-protocol-txbot-plan.md#lobby-capacity)，Client → Gate → Game → Gate → Client，10/10 达标、20/20 完美达标。先适配工具并明确环境和资源预算，不自动租赁云实例。PVP 的 KCP 直连单列，本次不测 | 客户端响应 P99 ≤ 90 ms 达标、≤ 60 ms 优秀。核对实测拓扑、完整供给、完成率、零丢弃、CPU/内存、队列及计划发起延迟。长期稳态另验 |
| JetStream 生产可靠性 | 使用可靠任务并确定磁盘、副本及物理故障域，按[部署说明](deployment/jetstream-tasks.md)执行 | 跨宿主故障及持久化恢复；同机容器不证明生产容灾 |
| 会话积压容量 | 取得实际慢客户端、离线时长和消息大小；当前继续使用既定有界邮箱 | 容量、内存与裁剪表现，不放开无界缓存 |
| 大量 Submit 下的滚动排水 | 业务实际使用大量异步 Procedure；先确定并发、接纳额度和期限 | 排队、拒绝、结果、写回与实际退出；同步 Role/独占 World 的结果不覆盖该场景 |

配置中心与进程内热更、异常接管、自动扩容、单实体热迁移及新存储/生成器扩展，需新需求另行评估。历史榜单合并、奖励结算、赛季和 World 数据迁移属于应用业务，不列为 tx 框架待实现功能。

## 当前验收索引

- [Due 吸收 DA6 无旧仓独立验收](acceptance/due-absorption-da6-20261220.md)
- [Due 吸收 DA4-B4b Gate、Client 与会话委托](acceptance/due-absorption-da4-b4b-20261220.md)
- [Due 吸收 DA4-B4c Node、Actor 与静态分派](acceptance/due-absorption-da4-b4c-20261220.md)
- [Due 吸收 DA4-B4d 内核联合验证](acceptance/due-absorption-da4-b4d-20261220.md)
- [Due 吸收 DA5-C 状态作用域与关闭契约](acceptance/due-absorption-da5-c-20261220.md)
- [Due 吸收 DA5-B 服务声明与能力访问](acceptance/due-absorption-da5-b-20261220.md)
- [Due 吸收 DA5-A 进程与服务资源接管](acceptance/due-absorption-da5-a-20261220.md)
- [Due 吸收 DA4-D 生成、关闭与依赖验收](acceptance/due-absorption-da4-d-20261220.md)
- [Due 吸收 DA4-C 跨仓公开契约与正式接线](acceptance/due-absorption-da4-c-20261220.md)
- [Due 吸收 DA4-B4a Link、成员分派和位置视图](acceptance/due-absorption-da4-b4a-20261220.md)
- [Due 吸收 DA4-B3 DRPC 与 Mesh 传输](acceptance/due-absorption-da4-b3-20261220.md)
- [Due 吸收 DA4-B2 网络与登记定位](acceptance/due-absorption-da4-b2-20261220.md)
- [Due 吸收 DA4-B1 基础类型、缓冲与协议](acceptance/due-absorption-da4-b1-20261220.md)
- [Due 吸收 DA4-A 迁移前基线与逐项对照清单](acceptance/due-absorption-da4-a-20261220.md)
- [通信选型与 Due 吸收设计收口](#communication-review)
- [Actor A4-F 同版制品及持久化基线](acceptance/actor-runtime-a4-f-20261218.md)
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
