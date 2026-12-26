# Due fork 迁移前保留清单

**迁入基点。** [DA4-A](acceptance/due-absorption-da4-a-20261220.md) 冻结的 `due-for-tx/main` 为 `41ca232c095a49214e107c1aacf8054dba285fb0`。[DA4-B3](acceptance/due-absorption-da4-b3-20261220.md) 先在旧工作副本修复满载关闭和确认推送，再由 tx 接管。这些工作区修正未包含在基点提交中。原仓用于历史追溯，迁入代码保留[许可及版权](../third_party/due/LICENSE)。[DA6](acceptance/due-absorption-da6-20261220.md) 记录现行构建与回归范围。

**迁移前的维护主线。** 自 2026-12-18 起，tx 自主维护 `due-for-tx/main`。原集成分支已快进合入 `main`（`99734ecf`）。迁入后的代码随 tx 维护。Actor 内核决策与验证见 [ADR 0003](adr/0003-actor-runtime.md) 和 [A4-F 联合验收](acceptance/actor-runtime-a4-f-20261218.md)。

**[DA4-C 切换后](acceptance/due-absorption-da4-c-20261220.md)**，Gate、Node、Actor、Link、Registry、Locator、Mesh 与客户端已进入 tx。下列 fork 路径用于追溯迁移前职责与测试，现行接线见 [实例装配](design.md#actor-runtime-assembly)与[通信资源](../modules/cluster/resources.go)。[DA4-D](acceptance/due-absorption-da4-d-20261220.md) 已接管关闭、日志和配置，活动模块及生成夹具构建均无需旧仓。

**上游对照。** 官方标签 `v2.6.8` 固定在 `75fb214d63bee63cde8e6363124c6fae2f32d37f`。核对主线相对上游的累计差异可在 Due 仓库运行 `git diff v2.6.8..main`，另用 `git status` 检查工作区新增和未提交的文件。

玩家入口使用 WS，业务下行由 SID 邮箱接管。下表其余用例不表示本轮重跑全部 fork，历史结果以各批报告为准。N3 已按普通包、当前专项与继承 N2 分类收口，见[证据总表](../../txgame/docs/acceptance/n3-entry-map.md)；本页不将既有用例成绩升级为本轮重跑，未压测。

> 当前边界：玩家 Gate 固定 WebSocket，当前契约见 [主线计划](due-native-routing-plan.md)。玩家入口及有效断言已统一为 WebSocket，并删除无调用的 TCP 专属扩展。保留 Due 上游的 TCP/KCP 实现，不为 tx 创建多协议选型功能。

## 正式调用与保留依据

路径以表中工程根目录为起点。底层修复通过原生调用链生效，不要求应用直接调用每个内部函数。

### 1. 启动与端点公布

| fork 改动 | 正式调用/生效路径 | 回归用例或文件 | 当前保留原因 |
|---|---|---|---|
| 动态端口 ParseListenAddr、DRPC/gRPC 监听后公布地址 | Due Gate/Node 内建 DRPC；业务生成 Call 使用 gRPC Transporter | Due 两个 `dynamic_port_test.go` | `:0` 由实际监听器分配并公布，避免先找空闲端口再监听的竞争 |

### 2. 上行定位与实体归属

| fork 改动 | 正式调用/生效路径 | 回归用例或文件 | 当前保留原因 |
|---|---|---|---|
| Redis `BindNodeIfAbsent` | tx `modules/actor/location`；txgame `internal/routing/resolve.go` | Due `TestBindNodeIfAbsent`；应用 `TestNativeRoleFirstBindingRace`、`TestNativePrepareCompetition` | Account／Role 多入口首次绑定只有一个获胜 NID；Room 新 ID 由建房方独占使用原生 BindNode，不再依赖此扩展 |
| Locator Watch 取消关闭订阅 | CModCluster 构造的 Redis Locator | Due `TestLocatorWatchClose` | 取消能中断阻塞 Receive，停止订阅和退出协程 |
| Linker 发送前有限重定位、条件失效缓存 | Gate 原生 receive/deliver → NodeLinker | Due `TestGateRelocateBeforeSend`；应用 `native_login_origin_test.go` | 漏通知且旧端点不存在时，首次发送前重查一次；发送后不重投，不按成员缺席自动改派 |

### 3. 下行 SID 邮箱与短断绑定

**保留依据：跨物理连接的增量消息连续性。** SID 邮箱保留未被客户端累计 Ack 确认的消息；写入 WebSocket 不裁剪邮箱，新 CID 可恢复原 SID 并回放，而不是读取旧 socket 缓冲。这使普通切网短断不必由每个业务功能重新查询状态、恢复订阅或拉取快照，收益包括客户端恢复代码的收敛，而不只是玩家体验。

这项能力继续保留，不再以减少 fork 文件数为由取消。单播委托承接旧 CID 的迟到响应，批量/订阅委托统一接入 SID 接收范围，绑定保留扩展使短断期间 UID 仍可定位原 Gate node；它们服务于同一恢复契约。Due 继续负责原生收发，邮箱、Ack 与回放由 tx 补齐。

保证仅覆盖已入邮箱且原 SID 仍有效的消息。Gate node 重启、淘汰、SID 结束或客户端状态丢失仍须业务恢复，旧 CID Ack 不得影响新接入。不承诺持久化或业务恰好执行一次，详见[设计中的核心收益与恢复边界](design.md#sid-邮箱的核心收益与恢复边界)。

[DA4-B4b 迁入验证](acceptance/due-absorption-da4-b4b-20261220.md)覆盖 [Gate 委托](../internal/cluster/gate/delivery_test.go)、[绑定交错](../internal/cluster/gate/binding_test.go)、[SID 回放与旧 CID 隔离](../modules/msgq/gate_test.go)、[接入拒绝和关闭](../internal/cluster/gate/gate_test.go)及 [Client 握手](../internal/transport/client/client_test.go)。下表保留当前正式调用方，待 DA4-C 成套切换。

| fork 改动 | 正式调用/生效路径 | 回归用例或文件 | 当前保留原因 |
|---|---|---|---|
| UID 确认推送正文归属 | GateLinker 单播与间接组播 | Due `TestConfirmedPushRelocation`、[DA4-B3](acceptance/due-absorption-da4-b3-20261220.md#handoff) | 每次实际投递交接一份，超时不提前释放。仅明确拒绝且 Gate 改变时再提交一次，[DA4-B4a](acceptance/due-absorption-da4-b4a-20261220.md) 已在 tx 复验 |
| Gate `WithPushHandler` | txgame `services/gate/network.go` → `downlink.go` | Due `cluster/gate/push_handler_test.go`；txgame `TestNetworkPVPDeliveryAndSIDReplay` | 在物理 CID 查找前将迟到响应交给原 SID；玩家 Gate 无 SID 业务单播拒绝，不回退 socket；Due 未安装委托时保留原生能力 |
| `WithBatchPushHandler`、`WithSubscriptionHandler` 与 session/provider 调整 | 同上，广播/组播/频道进入 Gate SID 邮箱 | Due `batch_handler_test.go`；txgame `native_batch_test.go` 等正式 Network 用例 | 订阅随 SID 生命周期，不随物理断链丢失；部分溢出不影响健康会话 |
| `RetainUserBinding`、按 UID 控制锁及迟到解绑保护 | txgame `services/gate/downlink.go` 的 retain/release | Due `binding_retention_test.go`；txgame `native_login_test.go` | 短断保留 UID→Gate，SID 结束释放；不复制第二套 Locator |

### 4. 拒绝接入、断开与关闭排水

[DA4-B4d 联合验证](acceptance/due-absorption-da4-b4d-20261220.md)串起[真实 WS 往返](../internal/cluster/roundtrip_test.go)并验证[宿主排水与持久化收尾](../tests/kernel_shutdown_test.go)。[正式宿主已复验](../server/shutdown_result_test.go) Hang 登记失败仍能完成本地排水和必要写入，同时保留错误上报。

[DA4-B4c 迁入验证](acceptance/due-absorption-da4-b4c-20261220.md)覆盖 [Actor 单邮箱与实例隔离](../internal/actorruntime/actor_test.go)、[静态分派与帧归还](../internal/cluster/node/router_test.go)、当时的 Mesh 调用与观测（[现行 Unary 验收](acceptance/cluster-communication-gd3-c5-20261226.md)）、[启动和绑定计数](../internal/cluster/node/node_test.go)及 [Procedure 排水](../internal/cluster/node/drain_test.go)。正式宿主仍使用下表的 Due 退出路径。

| fork 改动 | 正式调用/生效路径 | 回归用例或文件 | 当前保留原因 |
|---|---|---|---|
| DRPC 满载关闭 | 客户端销毁、服务端强制关闭及回执写入 | Due `TestCloseWakesFullQueue`、[DA4-B3](acceptance/due-absorption-da4-b3-20261220.md) | 先中断队满等待和阻塞写入，再等待退出和回收队列 |
| `Gate.Disconnect` | txgame `services/gate/control.go` | 应用 `native_login_origin_test.go` WebSocket 拒绝接入回归 | Game node 关闭或拒绝时，由 Gate 自行结束 CID；不依赖远端 Node |
| Gate 本地断开收尾、异步事件投递与监听回滚 | Gate handleDisconnect/Destroy、TCP/WS Stop | Due `shutdown_test.go`、`TestStopClosesPendingHTTPUpgrade`、`TestServerStartFailureRollsBackState` | 本地连接/任务必须退出；普通远端 Disconnect 事件不升级为必达确认 |
| `Proxy.ReleaseNodeBindings` 与 Linker 计数衔接 | tx `server/cmod_node.go` WaitQuiesced | Due `binding_release_test.go`、`node_release_test.go`；tx Node 关闭与应用正式 Run 写回回归 | 关闭释放本地绑定等待但保留远端归属；完整 Close、最终写回和正常退出确认之后才允许按需清理 |
| etcd Deregister 删除/撤租结果与期限、停止续租 | CModCluster.Registry → Node/Gate Destroy | tx `internal/discovery/membership/registry_test.go` 的两个 Deregister 用例；tx `server/shutdown_result_test.go`；应用 `internal/writeback/process_shutdown_test.go` 的正式关闭与外部 Watch | 删除或撤租任一确认即成功，均未确认返回错误；不假报已摘除 |

`network.Conn.CloseIf` 等既有原生 API不是本轮新增公共扩展；相关文件可能同时含已批准修复。不得按文件整块回退。Locator 使用原生 UID/服务名/NID 接口；目录文档和测试差异不能算作新运行时。

## 当前验证资产

- 正式 Network 覆盖 SID 接收范围、短断回放、旧 CID 隔离、频道部分溢出和实例预算隔离。
- Due `batch_handler_test.go`、`push_handler_test.go` 覆盖仍保留的可选委托 API：接管失败不回退、未接管目标保留原生行为、缓冲只释放一次。应用接管全部业务目标，库的可选委托边界与应用契约分开验证。
- Due `network/ws/queue_wait_test.go` 覆盖仍使用的原生 Push 超时与缓冲所有权；正式 Network 的 pump 据此结束当前连接并保留 SID 回放。
- [Registry 回归](../internal/discovery/membership/registry_test.go)覆盖观察方断网期间成员变化、压缩恢复和注销双失败。复跑须按[说明](../prototypes/due-registry/README.md)使用专用 etcd。
- 测试观察 Handler 不属于生产协议。不为验收新增生产协议。

## 当前证据与 N2/N3 边界

- [当前能力断言、既有结果及适用构建](acceptance/due-n2-capability-evidence.md)
- [Role actor 驻留与关闭](acceptance/due-native-resident-20261127.md)
- [WS 四路径与正式包验收](acceptance/due-ws-only-20261127.md)

N2 已于 2026-11-28 完成文档收口。上述证据覆盖各批实现和本地回归，归并时未追加测试。N2 文档闭合不等于 N3 同一构建、组合/拆分进程的完整验收；N3 当前结果及适用构建见[分类总表](../../txgame/docs/acceptance/n3-entry-map.md)。本页不宣布当前官方版本已修复这些问题，官方示例替代评审见[对比记录](due-official-examples-review.md)。

## 当前接入与包大小契约

玩家 Gate 固定 WebSocket，使用 Due 原生 packet.Read 和 Queue.Write 限时等待。进程统一配置 `runtime.packet.bufferBytes` 正文上限；1024 条／1 MiB SID 邮箱与实例预算独立约束累计积压。

集群业务下行全部进入 SID 邮箱；无 SID 单播与订阅拒绝，批量跳过全部未托管目标，不回退 socket。Gate 本地登录控制仍直写当前连接。Due 可选委托未安装时保留原生能力。

## 当前检查结果（2026-11-28）

相对固定基线，包含未跟踪文件：47 个功能及文档差异文件，其中源码 22 个（含 Lua）、测试 22 个、文档 3 个；本地工作快照的忽略规则另计。上游未变行为的注释和格式保持原样；新增能力及纠正的契约说明保留。

测试按当前能力保留，不维护已放弃方案的行为特征测试或专属历史报告。本轮核对 Due fork 的新增测试、已退役 API 名称引用及正式 Network 的批量/队列等待断言；未发现第二个只验证已放弃方案的测试。混合委托与原生 Push 超时用例仍有上述独立契约价值。

此前清理批次记录的针对性本地回归（2026-11-28，非此次文档归并重新执行）：

- Due Gate 委托、订阅、绑定保留和原生接收 `-race`：通过（1.442s）。
- 正式 Network SID 接收范围、频道部分溢出、预算隔离、PVP 下行回放和登录恢复 `-race`：通过（1.843s）。

- Due WS 原生 Push 队满超时 `-race`：通过（1.050s）。
- 正式 Network 原生队列超时后 SID 回放 `-race`：通过（1.438s）。
- 本轮修改文档的本地链接、两仓库 `git diff --check` 通过；按 ponytail-review 检查本轮删除与引用，未改生产实现、未删除当前能力断言。

上述既有定向回归属于 N2 分批证据，不扩为当前构建的全包或性能结论；N3 普通包与独立专项另见[证据总表](../../txgame/docs/acceptance/n3-entry-map.md)。

## v2.6.8 基线核对（2026-11-28）

- 当次核对使用官方 `v2.6.8` 标签与当时的集成提交 `a55dceb0`。
- 官方与集成补丁重叠的文件只有架构说明、`registry/etcd/registrar.go` 和 `registry.go`。保留官方 `WaitGroup.Go` 续租组织与 Watch 装配整理，不带回旧的 Add/Done 组织。
- 官方已使 etcd Watch 重复 Stop 返回 nil，并为人工集成脚本增加 `integration` 标签；直接使用官方实现，未追加替代补丁。
- SID 委托、绑定保留、原子首次绑定、发送前有限重定位、绑定关闭计数、动态端口、Redis Watch 取消和注销错误/期限契约尚无官方等效替代。保留清单不变，不为减少文件数删除有效能力。
- 上游配置核心调整、依赖升级等按 v2.6.8 原样使用。活动工程声明同步 v2.6.8，继续通过本地 replace 使用 fork；不将旧普通包验收结果改记为升级后结果。

本次升级的实际本地验证：

- Due 根模块全包测试通过；Gate、Node、位置缓存、传输及配置核心 race 通过。TCP、WS、Redis Locator、gRPC 构建、vet、回归及 race 通过。根模块 vet 仅覆盖上述相关包，未重跑已有 `ReadRune` 签名告警的全库 vet。
- etcd 显式启用 `integration`，有限注册/注销/Watch 用例 race 通过；使用仓库外 overlay 为示例端点提供回环地址，不改变候选实现。人工持续等待脚本未运行。专用临时 etcd 的 Watch 断线补齐及注销故障契约 race 通过。
- tx 构建与 vet 通过；`server/...`、`modules/actor/...` 普通与 race 通过。
- txgen 构建、vet 和全包测试通过，包含临时生成包编译。
- txgame/server 构建与 vet 通过；Gate、Login、Game、PVP、duecluster、writeback、config 定向回归通过；Gate、duecluster、writeback race 通过。
- 未重跑 N3 普通包九项、未压测、未验证云部署。既有 N2/N3 结果仍对应各自原构建，不作为 v2.6.8 的新验证。

升级收尾追加两项普通包有限补验：同一 test 归档的 Game/PVP 拆分与合启通过，后者保留 600 秒 Fusion 延迟并完成两个角色的 Mongo 读回。19 条进程退出记录均为 0，成员清空、临时依赖回收。见 [构建与实际结果](../../txgame/docs/acceptance/due-v268-package-20261128.md)；没有重复九项矩阵，旧 CID 等故障注入仍按各自专项构建记录。
