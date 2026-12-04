# T2-G：Fightroom 状态归属与可信调用入口收敛实施计划

更新：2026-12-05。状态：**G1～G4 已完成**。实施时按 executing-plans 逐批推进，提交和推送由用户操作。G4 已完成正式入口定向回归。

目标：保留 Due 薄接入与已有生成分派，业务状态归 Fightroom/Fightrole；在已完成的 G1/G2 基础上，统一可信调用来源与生成分派，删除 KCP 重复命令白名单，保留 Gate 开放范围、房间鉴权与原路响应。

设计依据：[当前职责评审与声明契约](t2c-kcp-protocol-proposal.md)、[F1～F6业务契约](t2-open-room-plan.md)。本计划是本次所有权调整的目标真源；F1～F6及[收尾回归](acceptance/t2-f-delivery-20261204.md)仍只证明调整前各自构建。

技术基座：Go、Due 原生 KCP/安全握手/Actor、txgen 现有分派、Fightroom 有界队列与 BON。无需增加网络库、第二套目录或通用会话框架。

## 约束与审查重点

- 全批次不改 Due fork，不改变协议名称、正文、RouteID、请求 Seq、配置密钥和 txbot 玩家 API。G1/G2 不改 tx runtime、生成器或产物；G3 仅按下文范围补齐来源上下文与生成接线，不扩大为传输框架重写。
- 大厅 SID/Ack、累计确认、短断回放独立保留；既有 Gate→Pvp 路径继续使用 BindNode/BindActor。KCP 不建立 UID→Gate 绑定，战斗断连不回退大厅。
- Actor 与 Fightroom 生命周期独立；所有业务状态变更进入原 Fightroom 队列，保留已接纳任务、取消、正常关闭排水及 ReleaseAbsent。未知发送结果不重投。
- 薄 Peer 可以保留原连接身份、安全会话、物理关闭事实、发送完成事实和不可变定位信息；不得重新保存可变成员资格、凭据或退出阶段。必要定位引用不是第二份业务目录。
- 不把同步 Send/Close 放进房间队列；队列交出明确代次的发送/关闭结果，继续使用现有有界执行路径，不增加通用副作用调度器。
- G1/G2 的原构建结果独立保留。KCP 两份命令白名单的收敛划入 G3/G4，不回填状态迁移的实测结果；不运行压测。

后续重点反例：无效 RoomID 不激活空 Actor；同 Ticket 并发接入后只有最后接纳的代次有效；换代提交前拒绝 Resume 保留旧连接，提交后断开可持原票再恢复；旧断连/迟到响应不能污染新代次；取消/关闭超时不能释放已接纳工作仍使用的资源。对应断言见下表及 G1/G2。

## 目标结构与所有权

```text
services/pvp/
├── network/                         # Due KCP、安全握手、原连接收发/关闭事实
├── battle.go                        # Service 薄接线、可信定位、原路响应
├── handler/
│   ├── fightroom.go                 # 同一 FightroomHandler 的房间入口
│   └── battle.go                    # 同一 Handler 的 Connect/Resume/Input/Leave
└── modules/
    ├── modules.go                   # 仅装配 Room 业务模块，删除 Battle 装配
    ├── room.go                      # 公开入口、Redis关联及既有Gate进入编排
    └── internal/room/
        ├── manager.go / executor.go # 查找房间及其唯一业务队列
        ├── module.go / state.go     # Fightroom / Fightrole
        ├── admission.go             # 授权、凭据签发/复核、接入替换
        ├── connections.go           # Fightrole.ModConnection、退出与宽限
        └── frame.go / recovery.go   # 封帧、历史、恢复进度

删除 modules/battle.go 和 modules/internal/battle/ 的运行实现；
旧测试先迁移有效断言，再删除专属夹具，不保留兼容别名。
```

这不是第二个房间模块。Manager 只维护已有房间及执行者；成员状态归各自 Fightroom。`modules/room.go` 保留必要应用编排，不把 Redis 或 Gate 路由绑定塞进 Fightrole。

| 所有者 | 状态/职责 | 不允许持有 |
| --- | --- | --- |
| Due 与 network.Peer | 物理连接、加密会话、有界发送、不可复用的原连接句柄；断开/发送尝试完成事实 | 角色阵营、成员凭据、主动离场资格 |
| Service 接入与生成分派 | 命令入口、RoomID解析、可信UID/原连接快照、原Seq回复 | 第二份current/leaving、业务退出定时器 |
| Fightroom | 成员集合、阶段、队列、帧历史；按RoomID查找已有对象 | 底层socket生命周期实现 |
| Fightrole.ModConnection | 当前业务代次/原连接引用、通知通道、宽限截止及响应观察；替换/退出原连接的有限待回收引用 | 网络密钥、额外全局成员注册表 |
| Fightrole.ModState / ModFrame | 已连接/退出等状态位；输入与V/E/H恢复进度 | 与ModConnection平行维护的leaving/current副本 |

当前状态组织（省略私有字段，不是生成输入）：

```go
type Fightrole struct {
    ID         int64
    State      ModState
    Frame      ModFrame
    ticket     string // 本局成员凭据
    connection ModConnection
    // Operation、Team 等既有业务字段保留。
}

type ModConnection struct {
    peer   BattleConnection // 生产为房间创建的 *Connection
    battle bool             // KCP 短断后不回退 Gate
    // 通道选择、宽限截止及旧连接回收沿用现有有限策略。
}
```

物理已断开与业务退出是不同事实：Peer 可线程安全发布前者，房间队列据此更新 ModState；不能让网络回调直接修改 Fightrole。

## 四条完整流程

### 首次接入

1. Role actor 仍通过内部 RPC 建房/加入并领取 Access；Handler 在房间队列内检查成员与阶段，签发/替换该 Fightrole 的对局凭据。不因领取新凭据提前替换已连玩家。
2. Due 完成安全握手。薄接入先确认命令已开放、RoomID对应已有业务房间；缺失直接拒绝，不 Prepare 新 Actor、不创建房间。
3. Connect/Resume 尚无可信UID。复用现有 ResolveTicket 的只读预检语义，但读取改由 Room 入口投递到房间队列，在该房间成员中解析有效凭据，取得可信UID；此步不消费Ticket、不安装连接。保留生成分派现有“已认证身份”契约，不使用客户端自报UID或给无身份请求伪造UID。
4. 如通信 Room actor 不在，可为这个已有业务房间 Prepare；随后通过原生成分派进入 Handler。Handler 提交房间任务，在同一任务内重新校验凭据、成员、阶段和连接可用事实，保留 Ticket，安装代次并确定恢复边界H。预检结果不是最终接纳，并发接入在队列中串行换代，只有当前代次可输入；若房间在预检后结束，最终拒绝并由接入分派的ReleaseAbsent收尾清理新拉起的空Actor；Handler前取消或解析失败同样执行收尾。
5. 任务完成后，接入层绑定原物理连接UID并回原连接/Seq；不可变定位引用已随房间任务条件安装。若原连接已经关闭，发布原代次失效事实，不能撤销后来安装的新代次；新 Peer 在 Bind 或回包期间断开后，原票仍可用于下一次 Resume。

Handler仍是业务变更入口；第3步仅是到达该入口前必要的可信身份解析，由业务对象提供只读能力，不在接入层复制凭据状态。

### 重连与冷恢复

1. 原玩家对象缓存首次 Access 的端点和 Ticket，直接重新握手并携带原票、E 和 TimelineID 发起 Resume；新登录无缓存时经 Current/Access，再 Connect 从 0 开始。
2. 房间任务先完整校验Ticket、阶段、时间轴及E范围；校验失败时保留凭据和当前连接、不改原ModFrame。
3. 成功后在同一任务安装新代次、初始化V/E/H并撤销旧代次业务资格；队列外交出旧原连接执行关闭。原请求只回原连接，禁止按UID重新查找最新连接发送。
4. 每个输入/追帧/进度任务在实际执行时比对当前代次及ModState。旧断连、旧Leave、旧发送完成、已排队旧输入均不得修改新接入。新连接未追齐E≥H时保持原输入限制。

### 主动退出与准备期换人

1. Leave Handler将原代次交给Fightroom队列：检查成员与代次，标记退出、撤销凭据和业务通知资格；原物理连接仍可发送Leave响应。
2. 响应发送尝试完成仅发布到原连接代次。房间Tick沿用2秒宽限、1秒检查和原请求deadline兜底；重复Leave不延长期限，发送失败也有限回收，不增加FIN协议或承诺响应必达。
3. 准备期释放席位时，原离场对象进入已有departed回收范围；同UID重新加入不得继承旧凭据或被旧关闭事件影响。战斗中房主离开不因此终止其他成员对局。
4. 通知通道选择是房间成员状态：曾选择KCP的成员短断后仍不回退Gate；保留既有Gate进入玩法。最终通知收件人取自房间的确定代次快照，不能依靠全局Battle表查询当前玩家。

### 正常结束与服务关闭排水

1. 服务先关闭新外部准入，保留连接及发送依赖；按现有框架边界等待已开始Handler、已接纳Procedure和写回，不恢复逐消息计数或复杂Closing状态机。
2. Room Manager关闭新业务准入并排空已接纳房间任务；房间进入结算，撤销准入凭据、形成最终状态和原代次收件快照，在有限窗口尝试通知后由Tick完成宽限回收。
3. 房间业务排水与连接宽限完成后再销毁Room actor、停止网络与释放依赖。关闭超时保留未完成工作所需资源，重试等待，不把ctx取消当作已退出。
4. 删除Battle.Close/CleanupRoom后，房间拥有成员资源的完整收尾；network.Stop仍负责未认证连接与物理连接兜底。ReleaseAbsent继续只销毁没有业务实例的通信Actor，不误删成功房间。

## 当前有效断言位置

以下路径相对 `txgame/server/services/pvp/`，不再保留已删除模块的测试路径作为执行入口。

| 行为 | 当前用例/位置 |
| --- | --- |
| 凭据成员范围、同票串行换代、跨房间物理连接排他 | `room/admission_test.go` 的 `TestAdmissionTicketCompetitionAndCrossRoomPeer` |
| 换代提交前拒绝 Resume 保留原连接/凭据、旧关闭与帧快照隔离 | `TestAdmissionResumeFailureAndOldGenerationIsolation` |
| 同物理连接换代、重复授权、关闭连接不得重入；旧通知不得晚于新响应 | `TestAdmissionSamePeerGenerationAndGrantRotation`、`TestAdmissionDelayedOldNotificationCannotFollowNewResponse` |
| 准备期不提前开战、同 UID 换人、旧凭据撤销、旧连接宽限 | `TestAdmissionPreparingRejoinRetainsOnlyOriginalLeaveGrace`、`TestAdmissionPreparingConnectionSurvivesStartFight`；原 lifecycle/recovery 用例保留 |
| 凭据执行时到期、开始前取消、已接纳结果和排水 | `TestAdmissionChecksTicketExpiryWhenQueuedTaskExecutes`、`connections_test.go` 的 `TestAdmissionCancellationWaitsForAcceptedResult`、原 executor 用例 |
| Leave 响应机会、重复响应不延长宽限、Tick 有限回收 | `TestAdmissionLeaveTickAndExpiredAccess` 及原 connections 用例 |
| 最终通知先于回收、关闭超时保留依赖、迟到 Act 不提前清理 | `TestAdmissionFinalNotifyDrainTimeoutAndLateAct` |
| 慢收件人不占房间队列/阻塞其他房间、短断不回退 Gate | `TestAdmissionDisconnectDoesNotFallbackAndSlowPeerDoesNotBlockQueue`；原 Service/帧广播断言保留 |
| 未知房间不 Prepare、预检后结束再拒绝并 ReleaseAbsent | `pvp/admission_test.go` 的 `TestUnknownKCPRoomRejectsBeforeActorPreparation`、`admission_actor_test.go` 的 `TestPreparedKCPActorReclaimedWhenHandlerDoesNotRun`（真实 Due Actor，覆盖 Handler 前取消/解析失败） |
| Handler 接入晚于原连接关闭、可信 UID/RoomID、离场后拒绝 | `handler/battle_test.go` |
| 真实 KCP 握手/原 Seq/原 Peer、心跳、取消与 Stop | `network/server_test.go`，本机 UDP，非集群正式装配 |
| 真正 Actor 消失与成功房间保留、正式 KCP 编排 | 原 `create_cleanup_integration_test.go`、`kcp_integration_test.go` 保留；G1 未启用依赖；G2 已定向复验这两项，见 G2 记录 |

`room/` 指 `modules/internal/room/`。帧算法夹具仅在 `_test.go` 安装传输替身；正式接入只能通过房间的凭据校验入口，不提供无凭据安装的公共入口。

## 实施批次与验收门槛

### G1：业务所有权迁移、正式接线与旧实现同批删除

涉及：`modules/internal/room/{admission,connections,state,recovery,manager}.go`，`modules/{room,modules}.go`，`handler/{battle,fightroom}.go`，`pvp/{battle,service}.go`；`network/peer.go`仅在需要承接物理事实/定位快照时调整，不扩展底层Due。删除 `modules/battle.go` 与 `modules/internal/battle/module.go`。

- [x] 先按迁移表建立房间所有权断言，保留当前有效行为；新增首次未知房间在Prepare前拒绝、预检后结束触发ReleaseAbsent（本地原生Actor已验证，外部依赖正式装配留G2）、并发接入、换代提交前拒绝恢复保留旧连接及迟到事件反例，观察实现缺口导致的失败。
- [x] 引入Fightrole.ModConnection，在房间队列内实现授权、只读解析、换代及退出；网络事实只由原Peer发布，不增全局成员状态。
- [x] 同批迁移Handler、首次定位、输入/追帧、通知与服务排水；移除 `modules.Battle()` 的全部正式调用和成员entries/peers/current/leaving状态。需要定位时绑定到原Peer，不再维护全局成员表。
- [x] 迁移表中相关测试同时改为房间和正式接入边界，删除无剩余调用的Battle专属夹具；不做旧入口兼容层，不让新旧状态并行运行。
- [x] 在 `txgame/server` 执行 `go test ./services/pvp/... -count=1` 及 `go test -race ./services/pvp/... -count=1`；逐项标明需依赖而跳过的用例，不算作通过。新正式用例需本地依赖时使用隔离namespace。
- [x] 对照更新txgame职责说明与本计划状态，做本批差异审查；确认正常与race结果、无旧调用后交付，不进入G2或提交。

交付门槛：凭据/退出/当前业务代次只有房间一个可变所有者，接入层仅技术事实；所有已接纳任务及原连接响应契约保留。G1需整体接线后验收，不能只添加ModConnection却把全局Battle模块长期保留。

### G2：正式入口定向补验与文档收口

涉及：现有 `pvp/kcp_integration_test.go`、`create_cleanup_integration_test.go`、网络与Handler回归；必要时扩展txbot现有有限编排取证，复用玩家核心，不增加生产协议或新发生器。

- [x] 正式 KCP 用例覆盖首次接入、重连换代、旧连接隔离、Leave 宽限和服务结束，业务拒绝以原 Seq 的响应确认。[G2 原构建记录](acceptance/t2-g2-formal-20261204.md)保留当时的凭据断言。当前契约允许同局有效票重复接入，失效票被拒，旧代次不能提交输入，见[原票恢复专项](#ticket-resume)。
- [x] 在本机隔离依赖上定向运行 `TestFormalKCPRoomAdmissionAndShutdown` 和 `TestFormalCreatePreflightReclaimsOnlyAbsentActor` 的普通/race；不默认重跑整套F6。相关网络/Handler测试在G1已通过且实现未变时不重复。
- [x] 复用txbot battle/player/control定向回归，确认原API、V/E/H及取消不重投不变；本批若需调整完整F6编排或增加正式场景，先列明缺口和范围再执行。
- [x] 核对 `modules.Battle`、旧类型与目录引用已消失；同步txgame运行说明、主线、验收导航及六工程交付索引。保留有效原构建证据，不把G1/G2准备或旧F6结果写成新实测。
- [x] 记录实际命令、构建、结果及未验证项后交付；Due工作区无新增变更、无压测、提交推送仍由用户执行。

G1 核心迁移见 [G1 本地记录](acceptance/t2-g1-ownership-20261204.md)；G2 正式定向补验及客户端核心回归见 [G2 记录](acceptance/t2-g2-formal-20261204.md)。G2 已完成，未重复整套 F6、扩大 Due fork、压测或提交。G3 后续迁移与新构建结果见下节，G1/G2 结果不充当 G3/G4 验证。

<a id="g3"></a>
## G3/G4：可信调用来源与生成分派（G3 已完成，G4 已完成）

### 目标契约与删除边界

1. Actor 接口仍是唯一 Handler 声明源，`invokeFrom` 只保留 `client/cluster/local`，不增加 `client.gate/client.direct` 或 WS/KCP/TCP 枚举。客户端仍只生成消息、BON 与关联映射，不生成来源权限字段、连接策略或调用流程。
2. 来源由可信接收入口建立，缺失/非法来源不得默认提升为 cluster/local。Gate 转发同一个客户端请求仍为 client；KCP 直连同为 client；Role actor 校验后新发起的业务 RPC 为 cluster；生成的本地入口为 local。本地 Actor.Deliver 不使客户端请求变成 local。Go Context 不自动跨进程传播，接收端按可信入口建立来源，不相信公网报文中的自报值，不新增全链路身份收集。
3. 生成器从同一声明生成准入元数据与 Handler 前来源检查。KCP 在准备 Actor 前拒绝未知或非 client 方法；执行前检查复用相同契约，不维护第二套名单。同一个方法继续使用同一个 DTO 与 Handler，不新增中间 DTO 转换。
4. 删除 `pvp/battle.go` 的逐命令开放白名单、调用 `DispatchFightroomClient` 时整组置 true 的重复选择，以及分派函数只为这份选择服务的参数/判断；生成器测试先迁移有效拒绝断言。不保留旧签名或双轨兼容入口。
5. **保留 Gate 的选择器与显式登记范围**。当前 Pvp node 仍为 `FightroomClientRoutes{Play: true}`；Connect/Resume/Input 等不能因 client 声明自动经 Gate 可达。保持 BindActor/Context.Next，不把 Gate 改成本地 RPC 等待结果，不强制统一传输实现。
6. client 仅表示方法对客户端开放。已有房间/可信 UID 预检、队列内凭据最终复核、连接代次、退出/阶段/帧截止仍由 Fightroom/Fightrole 校验；战斗连接上下文保留，不复制成员状态，不用来源校验替代鉴权。复用 ReleaseAbsent，保留成功房间。
7. 回复出口独立于来源：RPC 完成原调用；Gate 回原 SID 邮箱；KCP 回原连接/原 Seq，迟到响应不改投新连接。Input 无逐条成功响应，Leave 响应尝试与 Tick 宽限保留。主动通知继续由业务显式选择大厅或战斗目标，不自动回退、双发。
8. 不新增队列、逐消息生命周期计数、WS/TCP 战斗直连实现或通用连接框架。取消不等于工作退出，保留原有已开始 Handler、房间已接纳任务、Procedure/写回排水与不重投语义；无参 local tell 继续不做 BON 编解码。

```mermaid
sequenceDiagram
    participant E as 可信接收入口
    participant D as txgen 生成分派
    participant A as Due Actor 邮箱
    participant H as 同一业务 Handler
    participant F as Fightroom 队列
    E->>D: 建立 client/cluster/local，校验生成开放集合
    Note over E,D: Gate 只登记现有方法；KCP 无手写重复名单
    D->>A: 保留 Next 或 Deliver 原生投递
    A->>H: 生成包装核对来源，解码同一方法 DTO
    H->>F: 业务鉴权及状态变更任务
    F-->>H: 业务结果
    H-->>E: 沿现有结果关联返回
    Note over E,F: RPC 原调用 / Gate 原 SID / KCP 原连接；不按来源猜回复出口
```

### 修改范围

| 工程/路径 | 计划修改 | 保留与排除 |
| --- | --- | --- |
| tx `modules/actor/call/` | 补齐轻量来源类型、上下文访问与原生 node.Context 接线；可在同包新增 `source.go`/`source_test.go`，复用已有操作上下文透传 | 不修改 Due Context，不建立执行器或传输注册表；不含业务凭据、连接状态和采样逻辑 |
| txgen `gen/templates/protocol.go.tmpl` | 同源生成开放集合与来源接线，收敛直连 Dispatch 参数；Gate 选择器保留 | 无新注解，客户端 DTO/命令号不变；不改 BON/GD/config 路径 |
| txgen `tests/invoke_from_test.go`、`native_protocol_test.go` 及对应生成夹具 | 补来源矩阵、缺失/伪造来源拒绝、选择器范围和真实生成包执行断言 | 用例置于 tests；不只比较模板字符串，不只测生成器自身编译 |
| txgame `server/services/pvp/{battle,binding}.go`、相关 Handler/接入测试 | 删除 KCP 两处重复列表，迁移正式调用；仅在上下文衔接必要处调整，保留薄接入 | 不扩大 Gate 集合，不改房间所有权、准入/连接算法及回复策略 |
| txgame `server/gen/cmd/` 及受影响正式登记方 | 从模板重新生成并同批迁移调用方 | 不手改产物，不保留旧 Dispatch 兼容签名 |
| txbot/txclient 与文档 | 核对客户端产物未带入服务端来源语义，复用已有玩家核心与客户端断言；同步当前契约、导航及新构建结果 | 不改玩家 API 或增加发生器；txconfig、Due fork 无实现变更 |

### G3：来源契约、生成器与正式调用同批迁移

- [x] 先补失败断言：生成最小 client/cluster/local Actor；覆盖未知/缺失来源、client 不能调用 GrantAccess、内部/local 合法入口及 Gate 转发仍为 client。新增 client 方法应自动进入直连生成集合，但不会自动进入显式 Gate 集合。
- [x] 在 tx 现有调用上下文边界补轻量来源能力。生成的 Gate 入口、内部 RPC 接收入口、直连及本地入口分别建立来源；验证跨 Next/Deliver 后取消、期限和既有业务上下文未丢失。原始传输来源不能由客户端指定；裸调用缺失来源拒绝。
- [x] 调整 txgen 模板与完整生成夹具：来源检查在业务 Handler 前生效；原生 Gate 分派、内部 Call/Tell 结果关联和无参 local 快径保持。删除直连重复选择参数，保留 Gate 登记选择器。
- [x] 重新生成正式服务端产物，迁移所有受影响调用方，同批删除 KCP 手写开放名单及整组 true 配置。保留凭据预检、空 Actor 收尾、原 Seq/原连接回复和 Leave 宽限；不以通用包装替代业务鉴权。
- [x] 运行针对性普通/race 及生成包编译：tx 的 `go test ./modules/actor/call -count=1` 与对应 `-race`；txgen 的 `go test ./tests -run 'Test(InvokeFrom|NativeProtocol)' -count=1`（夹具内执行生成包测试/race）；txgame/server 的 `go test ./... -run '^$'`、`go test ./services/pvp/... -count=1` 及对应 `-race`。记录依赖跳过，不计作正式入口通过。
- [x] 对照下表检查有效断言与删除项，更新文档及实际构建记录。G3 完成后单独交付，不自动进入 G4、压测或提交。

G3 普通/race、生成产物与跳过边界见 [G3 本地记录](acceptance/t2-g3-invocation-20261205.md)。正式装配补验记录见下方 G4。

本地 Tell 不携带标准 Context：生成的 local 接收入口只在来源缺失且原生 GID 为空、NID 等于本 Node 时建立 local；这属于可信入口核验。其他裸投递不会自动得到 local/cluster 权限。共享 cluster/local 方法保留接收路由已建立的 cluster。

### 验收断言与迁移位置

| 必须证明的行为 | 位置/方式 |
| --- | --- |
| client/cluster/local 允许矩阵；未知或缺失来源拒绝；请求正文伪造来源不能越权 | tx 调用上下文测试与 txgen 生成包执行测试；拒绝时业务 Handler 调用数为 0 |
| Gate 转发仍为 client；Role 新发内部请求为 cluster；本地投递不隐式变为 local | txgen 入口执行夹具；避免只直接测试来源 getter |
| 新 client 方法无需补 KCP 名单；cluster-only 不可经 KCP 调用 | txgen 生成夹具 + txgame `admission_test.go`；前置拒绝不 Prepare Actor |
| Gate 仅保留已登记的 Play；未登记的 Connect/Input 不可达 | txgen `native_protocol_test.go` 生成路由夹具 + txgame 正式绑定；Gate/直连 Play 仍复用同一 Handler |
| 首次凭据预检非最终接纳，换代提交前拒绝恢复保留旧连接，未知房间拒绝；取消/解码失败后回收空 Actor | 复用 `admission_test.go`、`admission_actor_test.go`、`handler/battle_test.go`、room admission 断言，不再制造一套临时业务宿主 |
| 返回原 Route/Seq/连接；旧响应不改投新代次；Leave 响应机会与有限回收；Input 不新增成功响应 | `network/server_test.go`、Handler 及正式 KCP 用例；保留 RPC 结果关联断言 |
| SID/Ack 回放、取消/已接纳任务/排水、无参 local 无 BON、客户端仅协议 | 复用当前 Gate/SID、call、room executor 和 txgen/txbot 有效断言；按实际修改选择，不以旧结果充作新运行 |

### G4：正式入口定向回归与证据收口

- [x] G3 交付后核对影响面，再用本机隔离依赖运行 `TestFormalKCPRoomAdmissionAndShutdown`、`TestFormalCreatePreflightReclaimsOnlyAbsentActor` 普通/race；补 KCP 调用 cluster-only 方法拒绝、原连接回包与正常接入不受影响的必要断言。
- [x] 定向复验现有 Gate→Pvp Play 与 Game↔Pvp 调用，证明入口开放范围及结果归属不变；复用现有 SID/Ack 与 txbot battle/player/control 回归，不为本批新增生产协议或重跑整套 F6。
- [x] 记录本次构建、实际命令、通过/失败/跳过及未验证边界；检查 KCP 重复名单和旧 Dispatch 调用消失、Gate 选择器仍保留。G1/G2/F6 的旧证据不回填为新验证。
- [x] 同步统一计划、生成器与应用计划、验收导航。Due fork 不新增差异，不执行压测、云端部署或 Git 提交。

G4 定向用例及适用构建见 [G4 正式入口普通/race 记录](acceptance/t2-g4-formal-20261205.md)。

<a id="ticket-resume"></a>

### 同局原票恢复（2026-12-05 本机定向验收）

首次或显式冷接入经 Role actor 签票，txbot 玩家对象缓存一个房间的端点和 Ticket。短断沿用缓存，在新 Peer 上完成 Due 安全握手并提交 TimelineID、最后已执行帧。换代提交后即使 Bind 或回复期间断开，下一次显式 Resume 仍可使用同一张有效票。显式重新签发撤销旧票；主动离场、资格失效及结算按房间状态拒绝接入。并发持票者可以先后接入，只有最后安装的代次可以提交输入。

| 验收入口 | 普通与 race 的实际观察 |
| --- | --- |
| [房间队列](../../txgame/server/services/pvp/modules/internal/room/admission_test.go) | 同票并发换代只有一个有效代次；迟到输入被拒；显式替换、离场、结束后旧票无效。 |
| [Handler](../../txgame/server/services/pvp/handler/battle_test.go) | A 已接入，B 换代提交后 Bind 失败，C 持原票 Resume 成功。 |
| [正式 Pvp Service](../../txgame/server/services/pvp/kcp_integration_test.go) | 复用本机隔离 Redis/etcd，A/B 接入后显式关闭 B；新 Due KCP Client 再次握手，C 使用原票从 B 的执行位置恢复。断线前执行位置小于恢复边界，逐帧读回并确认到边界。保留 Leave 宽限及另一玩家的终局排水。 |
| [txbot 玩家操作](../../txbot/modules/player/battle_test.go) | 首次接入后令大厅取票失败，B 的 Resume 遇断连，C 再次 Resume 成功。累计一次 Access、三次战斗接入请求。冷登录仍查询 Current 并签发凭据。 |

最终构建本机普通/race 均通过：txgame 的 room、handler 包与正式 KCP 专项，txbot 的 player、battle、control 包。txclient 完成生成协议同步，测试通过 110 项，跳过默认禁用的 BON 基线测量，构建成功。真实 KCP 追帧与大厅调用计数由上表不同用例观察；本轮范围为本地功能回归。
