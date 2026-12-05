# T2-C：客户端纯消息协议与 Pvp node KCP 接线提案

2026-12-05，G4 已完成 KCP、Room actor 回收、Gate→Pvp、Game↔Pvp 及 SID/Ack 的本机定向补验。[G4 正式入口普通/race 记录](acceptance/t2-g4-formal-20261205.md)。

2026-12-05 当前边界：凭据、连接代次和退出状态已由 [T2-G 的 G1/G2](t2-room-ownership-plan.md)收回 Fightroom/Fightrole并完成定向补验；[G3/G4 可信调用入口收敛](t2-room-ownership-plan.md#g3)G3 已实施并完成针对性普通/race，G4 正式定向补验已完成，见 [G3 本地记录](acceptance/t2-g3-invocation-20261205.md)。下文早期接入/Binding 示例按各自批次理解，当前状态所有权以 T2-G 为准。Actor 唯一声明源、客户端纯协议及响应归属不变。

更新：2026-12-03。状态：**T2-D1 声明与输出隔离已完成，见[本地回归](acceptance/t2-d1-declarations-20261203.md)；D2 接线与部分本地验证已完成，D2-A/B 房间执行与关闭宽限已实现并补验，见 [D2-B 证据](acceptance/t2-d2b-kcp-close-20261203.md)，D2-C 已实现，见[封帧证据](acceptance/t2-d2c-frames-20261203.md)；D3-A 已完成战斗会话与时间校准，D3-B 已完成有界追帧和针对性本地回归，E 已完成[有限本地验收](acceptance/t2-e-formal-20261203.md)**。批次入口为 [T2 主线计划](client-protocol-txbot-plan.md#t2-常驻客户端与-kcp-接入)。本页维护当前声明契约与后续 KCP 接线方案；示例表达目标契约，实际完成范围以分批证据为准。提交与推送由用户操作。

后续变更以[T2-F开放房间计划](t2-open-room-plan.md)为准：F1～F6 已完成本地功能与正式入口验收，见[F6 证据](acceptance/t2-f6-formal-20261204.md)，当前使用 Create / PVP_Connect、准备与战斗分阶段计时和整局历史。下文早期声明示例与 T2-A～E 验证只对应原批次，不作为当前调用样例；当前协议见 txgame/gen/cmd 与 [F4 证据](acceptance/t2-f4-history-20261204.md)。

## 一、当前契约与实现边界

**Actor 接口是唯一 Handler 声明来源；客户端生成产物只提供协议，不规定客户端调用流程。** 外部消息不再标注 call/tell，也不生成调用集群的代理。服务端内部 Actor/RPC 保留 call/tell；服务端 Handler 的返回值可以描述响应正文，但不能被投影成客户端必须等待的方法。

call 在概念上表示请求与结果关联，不等于阻塞线程。当前 txbot 的 `Call` 确实会等待结果，但这是手写客户端模块提供的便利 API；`Submit` 提供另一种异步组织方式，均不是生成器输出。客户端可以使用消息回调、事件循环、状态机或自行封装 Promise/await，不需采用 txbot 的 API。

D1 输出边界：

| 当前位置 | 实际内容 | 结论 |
| --- | --- | --- |
| [txbot/gen/cmd/types.go](../../txbot/gen/cmd/types.go)、[gen/data/types.go](../../txbot/gen/data/types.go) | 普通消息、数据结构及序列化标签 | 无 Actor、Store、Provider、标脏或持久化逻辑；GD 名称表示同源数据投影，不是服务端 GD 运行对象 |
| [txbot/gen/cmd/cmd_registry.go](../../txbot/gen/cmd/cmd_registry.go) | 命令编号、正文编解码、响应与通知映射 | 无连接或调用流程；移除 ToService/Stateful 服务端路由字段 |
| [txclient 的 cmd.ts](../../txclient/src/gen/cmd.ts)、[data.ts](../../txclient/src/gen/data.ts)、[schema.ts](../../txclient/src/gen/schema.ts) | TS 类型、命令描述、BON 解码 schema | 无 Actor RPC 代理、Store 或脏记录；命令查询仅保留协议 RouteID，不输出服务路由策略 |
| [Go 客户端生成器](../../txgen/gen/render_go_client.go)、[客户端公共模型](../../txgen/gen/client_model.go) | 复用输入解析和 BON 规则，分别投影服务端与客户端命令元数据 | 继续复用解析、字段与 BON 规则，拆开输出投影，不重建第二套协议定义 |
| [txbot 玩家 API](../../txbot/modules/player/client.go)、[会话请求实现](../../txbot/modules/session/session.go) | 手写 Call/Submit、连接、取消与 SID/Ack | 属于 txbot 客户端实现；不能因本次协议评审删除其有效能力，也不能将其生成为所有客户端的必选框架 |

因此不能把本次问题描述成“客户端已经生成了标脏或整个 RPC 框架”。需要纠正的是声明提案的职责混用，以及客户端生成目录中不必要的服务端路由元数据。

### 顺序与关联不能交给 TCP 推断

TCP 保证一条连接的字节流有序，不保证跨 Actor、内部异步工作或不同 Node 的业务完成顺序。请求 A、B 按序收到，B 的业务响应仍可能先返回；主动通知也可能穿插其间。单个 Room actor 的串行执行由其邮箱保证，不由 TCP 或客户端是否 await 保证。

保留现有命令标识、响应类型关系及请求 Seq。它们用于解释收到的消息，不强制客户端维护 pending 表或同步等待；也不以 FIFO 配对响应。Seq、SID DownSeq/累计 Ack、房间 Frame 各有用途。本次不改网络帧和 SID 机制，不把请求超时当作服务端未执行，也不自动重投未知结果。

Join 后才能提交战斗操作，是服务端准入条件。客户端可收到 JoinResp 后切换状态并开始发送，不需要阻塞游戏线程；生成器不替客户端实施该状态机。

## 二、唯一声明来源与生成边界

| 层次 | 生成或维护的内容 | 不承担的职责 |
| --- | --- | --- |
| Actor 接口及其嵌入业务片段 | 方法、请求/响应 DTO 引用、客户端可见性、内部调用与服务路由元数据 | 不另建网络专属 Handler 定义；不要求客户端生成调用方法 |
| DTO | 消息字段、枚举、可达 data；独立通知的导出标记 | 不登记 Handler，不决定发送目标或网络通道 |
| 客户端协议输出（Go/TS） | 普通类型、命令编号、响应类型映射、BON 编解码/schema | 不输出服务路由策略、网络流程、Actor 代理、Store、Provider、标脏、Procedure 或写回 |
| 服务端输出与装配 | 从 Actor 接口生成 Handler/RPC 接线；直连集合由声明生成，Gate 显式选择保留 | 不为 KCP 再定义一套业务接口、DTO 或房间执行队列 |
| 应用与 txbot 手写模块 | 网络装配、可信接入上下文、玩家 API、事件消费、场景和展示策略 | 不把运行流程投影成所有客户端必须使用的框架 |

不增加独立的方向分组或第二套 Handler 来源。客户端需要知道如何解码消息，不需要一个上下行方向字段来决定业务控制流。服务器仍须明确哪些方法可由客户端调用；这属于导出和准入边界，不是新的 Handler 声明。

### 声明示例

下列按 D1 声明契约展示后续 KCP 目标，**Access、Join、Resume、LeaveBattle 已接线，D2-B 正常关闭已补验，D2-C 服务端统一封帧已实施**；省略未受影响的方法及 DTO 字段。Actor 根接口可以嵌入业务片段。`@invokeFrom` 声明允许生成哪些调用入口，不替代运行时鉴权：

| 值 | 入口与职责 | mode |
| --- | --- | --- |
| `client` | 客户端消息入口；服务端再显式选择 Gate 或 KCP 接入集合 | 仅 client 时不写 mode，按方法返回值确定是否有关联响应 |
| `cluster` | 集群内部实体调用；同机与跨机共用契约，不将其等同物理远程 | 必须指定 call 或 tell |
| `local` | 持有当前 Actor 激活句柄的本地投递；进入同一消息邮箱，不定位或重激活 | 只允许 tell |

`client,cluster` 可以组合，mode 仅说明内部调用契约。local 入口只负责当前激活的本地邮箱投递，不替代接入校验。

```go
// @actor type:"role" id:"int64"
// @route service:"game" stateful:"true"
type Role interface {
    RoleFightroom
    // 保留已有 Bag、Rank 等业务片段。
}

type RoleFightroom interface {
    // @invokeFrom client
    Create(*FightRoom_Create) (*FightRoom_CreateResp, error)
    // @invokeFrom client
    Access(*FightRoom_Access) (*FightRoom_AccessResp, error)
}

// @actor type:"fightroom" id:"int64"
// @route service:"pvp" stateful:"true"
type Fightroom interface {
    // @invokeFrom cluster
    // @mode call
    Start(*FightRoom_Start) (*FightRoom_StartResp, error)
    // @invokeFrom cluster
    // @mode call
    GrantAccess(*FightRoom_GrantAccess) (*FightRoom_AccessResp, error)

    // @invokeFrom client
    Join(*PVP_Join) (*PVP_JoinResp, error)
    // @invokeFrom client
    Resume(*PVP_Resume) (*PVP_ResumeResp, error)
    // @invokeFrom client
    Catchup(*PVP_Catchup) (*PVP_CatchupResp, error)
    // @invokeFrom client
    Progress(*PVP_Progress) (*PVP_ProgressResp, error)
    // @invokeFrom client
    LeaveBattle(*PVP_Leave) (*PVP_LeaveResp, error)
    // @invokeFrom client
    Play(*PVP_Act) error
    // 保留已有内部 Enter/Leave/Act；不在此重复声明。
}

type FightRoom_Access struct{ RoomId int64 }
type FightRoom_AccessResp struct {
    RoomId          int64
    Endpoint        string
    Ticket          string
    TicketExpiresAt int64
}
type PVP_Join struct { RoomId int64; Ticket string }
type PVP_JoinResp struct{ State FightRoom_State; TimelineID string; RecoveryFrame int32 }
type PVP_Resume struct{ RoomId int64; Ticket string; TimelineID string; ExecutedFrame int32 }
type PVP_ResumeResp struct{ State FightRoom_State; TimelineID string; RecoveryFrame int32 }

// 独立下行有自己的命令标识，但不决定通过 Gate 还是 KCP 发送。
// @resp:"对局状态"
type FightRoom_State struct {
    RoomId  int64
    Frame   int32
    Actions int32
    Ended   bool
}
```

`@resp:"说明"` 登记可独立发送的下行消息及其命令标识；不生成 Handler 或发送方法，也不指定 Gate、KCP 或内部 RPC。响应 DTO 从 client 方法返回值确定，无需再次标注；同一个类型如也需要独立发送，可以再用 `@resp` 登记。说明直接写在 `@resp` 中，不再并列 `@comment`。

不再使用 `@principal`：该注解没有提供运行时身份校验。Gate 的已认证 UID、KCP 的凭据验证、Room actor 的成员资格检查仍由实际接入和业务负责，目标实体 ID 不能自动充当操作者。

返回 `(*Response, error)` 描述业务结果正文，返回 `error` 表示没有逐条成功响应；错误如何回到请求方由对应入口的错误协议负责，不能给无响应的操作伪造成功响应。内部调用的 call/tell 不变，也不能将其等待机制强加给客户端。`LeaveBattle` 避免与已有内部 Leave 方法重名，命令仍由请求 DTO `PVP_Leave` 标识。

协议字段或命令语义变化可能要求客户端适配；只修改 Handler 实现、内部 RPC 或 Store，不应改变未变化的客户端协议。D1 通过投影不变性断言固定边界。客户端保留数值 RouteID、请求 Seq 和响应映射，以沿用 Due 帧；剥离 ToService/Stateful 等服务端路由策略。

### local 无参数方法

高频本地操作可以省去本来就没有业务字段的请求 DTO。以下只演示生成契约，不改造现有 Room Tick 或房间生命周期：

```go
// @actor type:"ticker" id:"int64"
type Ticker interface {
    // @invokeFrom local
    // @mode tell
    Tick() error
}
```

生成 Handler 仍接收 `node.Context` 和目标实体 ID。`PostTickerTick` 将 `Data: nil` 投递到当前 Actor 邮箱，不调用 BON 编码；对应 Handler 接线不执行 `Parse`。仅 local-only tell 允许省略请求参数，有参数的 local 方法保持强类型请求与现有 BON 路径，client/cluster 仍需请求 DTO。不新增跳过邮箱的直接调用，也不把减少编解码步骤当作已有 Tick 性能测试结论。

### Gate 路由与 KCP 登记属于服务端装配

`@route service/stateful` 继续描述服务端路由，不表示发送方或传输协议。当前 KCP 开放集合直接从 `invokeFrom client` 生成，已删除重复手写名单与整组 true 选择。Gate 仍显式选择，**客户端可见不等于自动开放所有网络入口**。

- Role actor 的 Create/Access 经 Gate node 进入。
- 保留现有 Gate node→Pvp node 的 PVP_Act 入口；KCP 也可投递同一命令到同一 Room actor Handler。
- 新增 Join/Resume/LeaveBattle 只登记到 KCP 接入，不因继承根接口 `@route` 自动生成可达的 Gate 路由。
- Start/GrantAccess 等内部 RPC 不成为客户端入口；仅内部可达的 DTO 不输出到客户端，外部实际使用的共享返回 DTO 按可达类型导出。

D1 使用每个 Actor 生成的强类型 client 方法选择器；当前 Pvp node 登记方式：

```go
cmd.RegisterFightroomRoutes(
    proxy,
    cmd.FightroomClientRoutes{Play: true},
    rooms.Dispatch,
    messaging.Fail,
)
```

选择器只控制 public Route 登记，不过滤内部 Route，也不另造 Handler；Actor Bind 仍登记全部声明入口。空集合不开放客户端 Route，没有默认全部开启；没有 client 方法的 Actor 不生成此选择器。D1 不新增 KCP 专用方法；后续 Join/Resume 加入接口后也不会因生成而自动加入 Gate 集合。

不新增手写反射分发表、魔法编号或协议分组接口。KCP 端点由准入响应下发，Room actor 根据已验证的房间身份和接入关联确定；不复制 Locator，不覆盖玩家大厅绑定。

### G3 可信来源契约（已实施）

- `invokeFrom` 仅为 client/cluster/local，不按 KCP/WS/TCP 或 gate/direct 扩展。来源由服务端可信入口建立，不能由客户端正文指定，缺失值不能默认为内部权限。Gate 转发原客户端请求仍标 client；Role actor 经校验后发起新的 GrantAccess RPC 标 cluster；本地 Deliver 不改变原请求来源。
- Context 不会自动跨进程传输。Gate 接收路由、集群 RPC 接收服务、直连与本地生成入口分别建立来源；复用现有调用上下文，生成包装在业务 Handler 前校验。KCP 前置拒绝也使用同一份生成元数据，不维护第二份命令表。
- 保留同一 DTO、Handler、原生 Actor 邮箱及 Fightroom 队列。`client` 不替代身份、房间凭据、连接代次和阶段校验；战斗连接能力与来源信息分开。现有 Gate 选择器和 Play 开放范围保留，不将 Connect/Resume/Input 自动登记到 Gate。
- 回复出口由原调用关联决定：内部 RPC 原调用、Gate 原 SID、KCP 原连接/Seq。主动通知仍显式选择目标，Leave 响应尝试/宽限和取消排水不变。不新增通用队列、传输接口框架或 WS/TCP 战斗直连。

修改文件、删除项、分批步骤及验证门槛统一维护于 [G3/G4 实施计划](t2-room-ownership-plan.md#g3)。本节已由生成器与正式接入实现；本地 Tell 仅在原生同 Node 的 local 接收入口建立来源，不对通用缺失来源兜底。

## 三、调用与时序

### 从建房到状态下行

| 消息 | 线上路径 | 约定的服务端输出 |
| --- | --- | --- |
| FightRoom_Create | 客户端 → WS Gate node → Role actor → 内部 RPC Start → Room actor | FightRoom_CreateResp 或明确错误 |
| FightRoom_Access | 客户端 → Gate node → Role actor → 实际宿主 GrantAccess | Endpoint、限时 Ticket 及期限；不创建新局或绑定玩家 Gate 场景 |
| PVP_Join | 客户端 → KCP 直连 Pvp node → 原有 Room actor 邮箱 | 准入结果与当前快照；凭据发出后仍须复核房间状态 |
| PVP_Resume | 新 KCP 连接 → Pvp node → Room actor 邮箱 | 核验恢复窗口后替换旧接入代次，返回房间状态、时间轴与固定H |
| PVP_Act | 已认证 KCP 连接 → Room actor 邮箱 | 无逐条成功响应；后续状态通知体现已生效结果 |
| FightRoom_State | Pvp node → 当前战斗连接 | 当前快照/结束状态；服务端主动消息，不是反向 RPC |
| PVP_Leave | 当前战斗连接 → Room actor 邮箱 | LeaveResp；不结束大厅 SID，也不顺带销毁整局 |

```text
客户端自己的网络层与事件循环
  ├─发送 Create ─→ WS Gate node → Role actor → 内部 RPC 建房
  ├─收到 CreateResp → 决定何时领取凭据
  ├─收到 AccessResp → 自行连接实际 Pvp node
  ├─发送 Join ───→ KCP Server → 同一 Room actor 邮箱
  ├─收到 JoinResp → 切换为可操作状态
  ├─发送 Act ────→ Room actor → 独立业务房间
  └─收到 State ←──────────── 当前战斗连接
```

任一步“收到消息后决定下一步”可以通过事件回调完成，不要求同步阻塞。上述依赖是业务准入与协议交互，不是生成器替客户端运行的流程。

### 请求响应属于哪条调用链

**Resp 只表达业务结果；响应目标由接纳本次调用的入口保存，并在完成后使用。** 目标不由 DTO 类型、UID、Actor 所在节点或“玩家最近连接”推断，也不保存在 Actor 的全局 currentConn 字段中。

| 本次调用来源 | 结果承接与发送 | 最终接收方 |
| --- | --- | --- |
| 内部 RPC | 生成的内部调用接线返回本次 RPC 的结果或错误 | 发起 RPC 的业务代码，例如 Game node 的 Role actor |
| Gate 上行 | 原生 `Context.Response` 使用原请求 GID/CID、Route/Seq；Gate node 将受管业务响应交给对应 SID 邮箱 | 原请求所属的大厅逻辑会话，由客户端消费后累计 Ack |
| KCP 直连 | KCP 接入模块取得同一 Room actor Handler 的结果，使用原连接身份、接入代次及请求 Seq 编码发送 | 发起本次请求的战斗连接；不是 Gate node，也不是最新替换连接 |

建房包含两次嵌套调用，各自只回复自己的发起方：

```text
客户端 → Gate node → Role actor.Create
                        └─ 内部 RPC → Pvp node / Room actor.Start
                        ← StartResp（内部 RPC 结果）
客户端 ← SID 邮箱 ← Gate node ← CreateResp（Role actor 组织的客户端结果）
```

不能因 StartResp 包含客户端所需信息，就让 Room actor 绕过 Role actor 直接响应原建房请求。Gate 下行底层可能经集群传输发送，但它的业务接收者仍是客户端，与“内部 RPC 返回给调用方”不同。

KCP 请求进入同一 Room actor 邮箱后，复用现有本地结果关联能力；原生本地 `Actor.Deliver` 不会自动给 KCP 连接回包。每次入口保存自己的可信回复上下文，本地关联 Seq 与线上 Seq 分开，不要求在全链路收集 UID/ActorID。接入上下文不能从客户端任填字段推断。

- 结果或错误沿本次入口返回，完成一次；不能先自动响应，再把同一结果作为主动通知重复发送。KCP 错误不能误用只适用于 Gate 的响应入口。
- Gate 迟到响应沿已有 CID→原 SID 的映射进入邮箱；不得改投该 UID 的另一新会话。邮箱失效时遵循现有失败边界。
- KCP 旧连接关闭或代次失效后，旧响应不得改投新连接；Resume 自己取得新的响应与当前快照。KCP 不增加 SID 邮箱，也不回退 Gate。
- Handler 完成、本地发送接纳、SID 缓冲接纳和客户端消费是不同完成点。发送失败或超时不证明业务未执行，不触发自动重投。

### 主动通知必须明确目标与用途

主动通知没有所属请求，不能沿用某个 Handler 的回复上下文。业务发送时明确接收者，以及发送大厅通知还是战斗状态：

| 用途 | 发送路径 | 生命周期边界 |
| --- | --- | --- |
| 大厅奖励、系统通知 | 业务指定玩家 UID → 原生用户下行 → Gate node → SID 邮箱 | 继续使用累计 Ack、短断回放和邮箱容量边界 |
| 对局快照、结束状态 | 业务指定房间接收成员 → Pvp node 当前有效 KCP 接入 → 客户端 | 核验房间状态与连接代次；不借用大厅绑定或 SID 回放 |

业务用途与网络路径需要显式选择；不能根据哪条连接存活而自动改道，也不默认双发。DTO 只定义一次，独立通知不生成新的 Handler。现有经 Gate 的场景入口仍保留；D2 必须区分其下行与新增 KCP 下行，不能把所有 `FightRoom_State` 一律改发 KCP。

### 客户端本地通道与静默展示

客户端的收包入口知道消息来自哪条逻辑连接，接收时附加本地元数据即可；**不增加线上帧字段、DTO 字段、服务端来源注解或客户端生成结构**。示意：

```ts
// 手写客户端运行层的本地事件，不参与 BON 编码或 txgen 协议输出。
type ReceivedMessage<T> = {
  channel: "lobby" | "battle";
  command: string;
  body: T;
};
// 大厅连接回调固定标记 lobby，战斗连接回调固定标记 battle。
// 各回调保留自己的连接身份/代次，不读取共享的“当前通道”。
```

channel 表示逻辑接入通道，不是 TCP/WS/KCP 名称，也不等于消息的业务来源。战斗结算奖励可以经大厅链路通知；展示规则仍须结合命令类型和客户端当前界面，不能把全部 lobby 消息丢弃或静默。

```text
Gate 下行 → SID 解码 → 消费并应用奖励数据 → 消费成功 → 推进累计 Ack
                           └─ 展示层按当前界面决定：立即展示 / 静默 / 延后合并
KCP 下行 → 战斗消息解码 → 应用对局状态（不引入大厅 SID/Ack）
```

在对战界面收到奖励时，客户端正常更新背包/奖励数据，弹窗可以静默或延后。展示层保存必要的展示意图并自行限定数量，不让 Gate 邮箱承担 UI 待办队列；**消费回调不能等弹窗关闭或战斗结束才返回**。静默不等于跳过消息消费，消费失败仍不得推进 Ack；也不能为加快 Ack 先确认再应用数据。踢下线、会话结束等控制消息按各自语义处理，不能被通道过滤一并屏蔽。

累计 Ack 表示该消息已按客户端消费契约处理，不承诺延迟弹窗持久化、客户端崩溃后仍能展示或无限回放。短断回放仍受 SID 有效期和容量约束，不因此扩大恢复保证。

该行为归客户端运行层与展示层。txbot 复用玩家事件消费能力，测试以消费/展示替身验证，不建设 UI、行为树或新的通知调度框架。

### 客户端只消费协议的示例

以下是 **应用自己组织网络收发的示意代码**；`wire`、事件注册和 seq 分配由客户端维护，不属于生成产物，也不是新增的 txgen SDK。

```go
// 生成包只提供 DTO、命令描述与 BON 正文编解码。
body, err := cmd.EncodeBONCommand("PVP_Join", &cmd.PVP_Join{
    RoomId: roomID, Ticket: ticket,
})
if err != nil { return err }
desc, ok := cmd.LookupCmdDescriptor("PVP_Join")
if !ok { return errors.New("未生成 PVP_Join") }

// 客户端自行分配 Seq，并将字节交给自己的网络层。
// 这里只发送，不要求等待 JoinResp，更不阻塞整个事件循环。
err = wire.Send(desc.RouteID, seq, body)
```

另一个接收回调识别响应命令/原请求 Route 与 Seq，使用生成的响应类型解码后切换客户端状态：

```go
// 此处已由客户端网络层识别为对应 Join 请求的响应。
var response cmd.PVP_JoinResp
if err := bon.Unmarshal(frame.Body, &response); err != nil { return err }
applySnapshot(response.State)
setBattleReady()
```

现有 Due 响应可能沿用请求 Route，不能把收到的 Route 一律当作响应 DTO 自己的命令编号。生成的响应类型映射保留，用于选择解码类型；是否按 Seq 注册回调、建立等待表或 await，归客户端实现。主动状态使用自身命令标识，不能被误当成某条请求的完成。

### txbot 自己的便利能力

txbot 的 Call/Submit、登录、SID/Ack、控制输出和高层玩家操作仍是手写模块。需要有限编排时可以继续等待建房/准入结果；需要事件驱动时使用发送与事件消费。这不要求其他客户端使用 txbot，不生成登录、建房、重连状态机。

T2-D 可在 player/battle 中增加 JoinBattle、ResumeBattle、LeaveBattle 和统一的 SendBattle：它们是 txbot 能力，不是生成产物。SendBattle 只确认本地发送；对有响应和无逐条响应的上行，网络层都能发送，等待策略由调用者选择。已有 Call/Submit 及有界取消语义保持，不因名称相同就删掉有效 API。

stdin/stdout 与内部场景共用这些玩家操作；凭据只在玩家核心保存，通用控制返回不得泄漏 AccessResp.Ticket。事件输出、关闭和在途均有界；不把回放、超时或重试写入协议生成器，不将 KCP 接线与 txbench 耦合。

## 四、原生 Actor 接线与生命周期

- 内部 RPC 和 KCP 请求必须进入同一 Due Room actor 邮箱，不在网络回调直接执行 Handler，也不再建第二个房间执行队列。原生 `Actor.Deliver` 可用于本地投递；它本身不会把结果写到 KCP 连接。
- 复用 tx 已有 `modules/actor/call.Calls.Do/Handle` 关联服务端本地处理结果，由接入模块回到原连接的请求 Seq；本地关联 Seq 与网络 Seq 分开。当前 txgen 的 local 仅允许 tell，直接入口生成需要补齐服务端结果接线；这不要求客户端使用 Call API。不假装现有 Gate `Context.Response` 可以原样用于 KCP。
- KCP 解码、凭据验证和连接快照属于接入模块；Room actor 再检查业务资格及接入代次。可信身份/代次通过应用内部投递数据承接，不把客户端字段当可信上下文，不在 tx 增加通用全链路身份收集机制。内部封装不得导出为客户端协议。
- Join/Resume 只能查已有且仍有效的业务实例及 Room actor。不得调用会隐式创建旧局的准备入口；业务实例已经结束时，通信对象还在也必须拒绝。
- 业务房间保留低频 Tick、业务截止和兜底销毁检查。参考 Scene/SMod 的职责划分，由房间状态决定结束；不照搬组件树或完整匹配状态机；本例在 D2-B 采用2秒有限宽限，不恢复通用空闲卸载。
- 结束顺序为停止该局新操作、形成最终状态、在有限期限内尝试最终通知、显式回收 Room actor 及本地接入。通知失败不无限延迟销毁；最终通知不承诺客户端必达，迟到 Resume 返回结束。已开始 Handler、Procedure 和写回仍按现有进程排水契约处理。
- Conn 可能关闭、替换并被实现复用，异步任务不能只保存裸指针后无条件发送/解绑；核验连接身份和代次。Leave 的正常响应进入原生有界发送及优雅关闭流程，不能先关 socket 再回复成功；本地入队不等于客户端已收到响应，关闭路径必须单独验证。

服务端接线的当前实现核对入口：[原生 Actor.Deliver](../../due-for-tx/cluster/node/actor.go)、[本地 Call 结果关联](../modules/actor/call/call.go)、[现有生成登记模板](../../txgen/gen/templates/protocol.go.tmpl)、[玩家 API](../../txbot/modules/player/client.go)。D2 已生成 `DispatchFightroomClient(ctx, calls, actor, uid, route, body)`；它不登记新的 Node 公共路由，也不进入客户端产物。

## 五、实施步骤与门槛

D1 已完成声明、输入、输出及正式登记调用方迁移，针对性本地回归见[有效证据](acceptance/t2-d1-declarations-20261203.md)。不将已有 T2-A/B WS 证据当作 D1 或 KCP 验证。D2 已接安全 KCP、房间准入与来源响应，D2-A/B 业务队列与正常关闭已补验，D3-A 已完成战斗会话与时间校准，D3-B 已完成有界追帧和针对性本地回归，E 已完成[有限本地验收](acceptance/t2-e-formal-20261203.md)。本批不压测，不修改 Due fork，不推倒已完成的常驻玩家核心和控制入口。

| 步骤 | 修改位置 | 核心验收 |
| --- | --- | --- |
| D1 声明与输出隔离（已完成） | txgame gen/cmd；txgen 解析、客户端投影、Go/TS/服务端模板与 tests；各生成目标 | Actor 接口唯一生成 Handler；客户端纯协议；仅 client 不写 mode；cluster/local 保留 mode，local 无参数方法跳过 BON；显式选择 Gate/KCP 命令集合，命令与帧规则保持 |
| D2 Pvp node 接入与下行（已完成） | txgame Pvp node 装配、KCP 接入/Handler/房间模块，Game 准入编排与配置 | 只在 Pvp node 开 KCP；共用 Room actor 邮箱；内部 RPC、Gate、KCP 分别回复原调用；主动通知显式选择大厅/战斗路径；不覆盖大厅绑定 |
| D3 txbot 核心与控制（D3-A/B 已完成） | transport/battle/player、control/scenarios/tests；复用原生传输，无第二个发送调度循环 | 复用 Due Client；本地通道标记、发送和事件消费，可选等待；脚本和场景共用核心；SID/Ack、有界资源、取消和凭据隔离不退化 |
| E 恢复与结束（已完成） | 同机两个Pvp进程、两玩家各自房间、普通源码入口及定向race，见[本轮证据](acceptance/t2-e-formal-20261203.md) | 真实补帧、宿主排水、旧房拒绝、新房原60秒结束与SID回放；迟到结果等故障边界仍由核心用例证明，不继承大厅云测结论 |

### D1 生成器契约断言

- 同一 Actor 接口方法在 Gate/KCP 接入复用同一 Handler；仅声明 DTO 不产生 Handler，独立通知标记只产生协议输出。无第二份方向接口或协议分组。
- 客户端独立编译及 Go/TS BON 互通；Bag、Rank 的 data 复用不携带 Store/Provider/Tracker、Actor 或服务端依赖。
- 只更改服务端 Handler 方法名、内部 RPC 方法或内部 mode，外部 DTO/命令契约不变时，客户端产物摘要不变；服务路由策略不外泄。
- 普通发送与收包回调即可消费协议，无需导入 txbot/session 或使用生成的 Call/pending；乱序响应和通知穿插按类型映射、Seq 识别，不用 FIFO 配对。
- Gate 登记显式选择当前 client 方法集合，保留现有 Gate PVP_Act；测试夹具以未选中的 client 方法证明不会默认开放所有入口。实际 Join/Resume/LeaveBattle 与 KCP 登记由 D2 接线；内部方法不暴露为客户端命令。
- 新注解及位置校验、仅 client 返回类型推导、cluster/local mode 与 local-only 无参数签名有契约断言；旧注解拒绝，不保留别名。
- 无参数 local Post 使用 nil 正文、无 BON 编码和 Parse，仍经同一 Actor 邮箱；有参数 local 的正文及投递契约保持。

迁移声明、模板、全部调用方和生成产物同批完成：以 `@invokeFrom client/cluster/local` 取代 scope，以 `@resp:"说明"` 登记独立下行，移除无运行时作用的 principal；不保留旧注解、外部 mode 或客户端服务路由字段的兼容层。D1 同步修正 txgame AGENTS；不改业务 Room Tick、现有命令编号、BON、SID/Ack 和原生 Handler 生命周期。

### D2～E 响应、消费与生命周期断言

- 建房 RPC 只回 Role actor，Role actor 再回复原大厅请求；共享 DTO 不影响结果归属，不出现一次调用双重响应。
- Gate 结果进入原 SID 邮箱，仍可短断回放；KCP 结果回原连接/代次，旧连接结果不得改投替换连接。取消、发送失败和未知结果不重投业务。
- 大厅奖励与战斗状态各走显式目标，不能因连接故障自动回退或双发；错误按所属请求路径返回。
- 客户端同时持有大厅和战斗连接时，本地通道标记不串线；不改变协议字节。模拟对战中静默奖励：数据已应用且 Ack 可前进，展示未发生；消费失败不推进 Ack，控制消息仍处理。不为断言新增生产 UI 或压测功能。
- 内部 RPC/KCP 进入同一邮箱；恢复只检查已有业务实例，状态和代次拒绝迟到操作；结束时显式销毁，保留已开始 Handler、Procedure、写回及进程关闭边界。

已确认凭据签发/验证与 Due 原生安全握手组合：YAML 配置服务端签名私钥及客户端可信公钥，不回退明文。D2 实测与正常关闭未验证边界见 [D2 证据](acceptance/t2-d2-kcp-20261203.md)。原生 KCP Server 不自动获得集群 Gate 的安全握手；不自制加密协议，不把 Ticket 等同链路加密、防重放或自动地址迁移。若发现 tx runtime 或 Due fork 缺口，先说明再确认。

## 六、Fightroom 执行与帧同步契约

2026-12-03 已确认；D2-A 房间队列与阶段已实现，见[本地证据](acceptance/t2-d2a-room-20261203.md)，关闭宽限已在 D2-B 实现并[补验](acceptance/t2-d2b-kcp-close-20261203.md)，D2-C 统一封帧已实现，客户端选帧与恢复仍待后续批次。以[六批实施表](client-protocol-txbot-plan.md#t2-de-后续分批实施计划2026-12-03-确认)为执行入口。设计依据为本地《休闲对战游戏_Golang服务端面试问答.md》二面06、08及 evo battlefield 的任务串行模型；以下完整记录当前契约，不要求执行者依赖桌面文件。

### 执行与状态所有权

Room actor 负责通信接入，Fightroom 负责业务执行。KCP/内部 RPC → Room actor Handler → Fightroom 有界队列 → 业务结果 → 原调用路径。需要结果的 Handler 等待任务完成，入队不等于业务成功。队列内不再同步投递并等待自身，也不同步反调正在等待它的 Room actor；取消不能证明任务没有执行。

所有房间状态变更（输入、Tick、断连、重连、结算）进入同一串行执行边界。Manager 只管理索引和创建销毁协调，不另存一份可写业务状态；网络层持有连接资源，业务持有当前连接身份/代数和回收策略。迁移现有 room/battle 模块时删除被替代的状态目录，避免新的 ModState 与旧表成为两个权威。

Fightroom.SModState 使用互斥阶段：初始化中→初始化完成→准备中→战斗中→结算中→回收中→已销毁；异常初始化可进入回收。Fightrole.ModState 用 bit 表达准备、退出、连接等正交状态。停止新业务准入后，让已接纳的房间任务取得明确结果，再完成有限回收。保留已开始 Handler、Procedure 和写回排水；不将此契约扩大为 Due 普通 Tell 未开始消息的必达保证。

### 退出与结算

Leave 在房间队列中立即禁止后续战斗操作，标记主动退出，但保留当前连接发送响应。响应发送尝试结束与宽限回收通过原 Binding 身份衔接，记录固定2秒截止点，1秒 Tick 检查且不延长它；重复 Leave 不重置期限。缺失响应完成事实按请求 deadline＋2秒兜底；无 deadline 的内部调用使用5秒请求期限。调度/发送等待可能使检查晚于截止，不承诺硬实时。发送失败也必须进入有界回收，不能永远等待发送成功。连接替换后，旧关闭/发送完成事件不能修改新连接。

房间结束走结算/回收阶段，不伪装成所有玩家主动退出。清理 Tick 保留到连接回收结束，再销毁业务实例及相应通信资源；进程关闭在停止 KCP Server 前给予有限收尾。正常路径不采用发送后立即 CloseIf，也不采用 Unbind 重启认证超时，不新增 FIN 或终局 ACK。宽限只提供有限发送/重传机会，不保证响应必达。

### 统一帧时间轴

SModFrame 唯一拥有 epoch、帧间隔 Δ=50ms、已封帧 S、未来输入桶、稳定排序与不可变确认帧历史；统一广播，不按玩家单独封包。Fightrole.ModFrame 只保存玩家输入版本/去重及恢复中间进度，不拥有帧时钟或房间历史副本。executor 内的原生 ticker 仅唤醒检查，帧截止规则由 SModFrame 决定。

输入显式携带 targetFrame/inputSeq，一次性操作保留 commandID。服务端验证可信成员和当前会话代数、阶段、去重及未来窗口。持续控制同帧取有效最新版本，缺失时清零停止（不继承上一帧控制）；一次性操作缺失即为空。迟到的一次性操作拒绝，不静默改帧或重投；已确认历史不可修改。稳定排序不依赖 map 遍历或网络到达先后。输入接纳不等于战斗规则已判定成功。

采用房间实际处理输入时的单调时间：执行事件先推进已到期封帧，入桶前再检查截止；等于截止也算迟到。不能因 Tick 通知排队而接纳过期输入。截止由 epoch 和帧号推导，不使用处理完再 Sleep 的漂移时钟；不跳过逻辑帧，不让慢玩家阻塞全房封帧。两层队列造成的等待属于处理预算，不根据网络入口时间追改已封历史。

### 时间同步与客户端选帧

txbot 玩家核心的战斗会话实现，控制指令、场景和未来发生器复用；txgen 只输出协议。服务端提供时间轴标识、单调时间基准上的时间锚点、帧间隔、已封帧及未来窗口。不是直接跨进程比较各自原始单调时钟，也不能仅靠现有 Unix ServerTime 字段。

战斗连接探测记录 c1（客户端发）、s2（服务端收）、s3（服务端发）、c4（客户端收），时间戳尽量靠近收发边界：

```text
网络 RTT ≈ (c4-c1) - (s3-s2)
θ ≈ [(s2-c1) + (s3-c4)] / 2
ŝ = 客户端当前单调时间 + θ
B = 上行估计 U + 抖动余量 J + 处理余量 Q + 时钟误差余量 M
D(T) = epoch + T × Δ
T = max(floor((ŝ+B-epoch)/Δ)+1, 最近可信已封帧号+1)
要求 D(T) > ŝ+B，并落入服务端允许窗口。
```

RTT/2 仅是上行近似，不保证链路对称；s3-s2 是探测停留时间，Q 是解码、Actor 邮箱和房间队列等待及接纳余量，两者不可混用，不包含完整战斗模拟时间。平滑有效样本、过滤异常，重连/切网或失准后重同步。超窗不静默截断，不自动重投。测试采用文档算例：ŝ=5020ms、epoch=0、Δ=50ms、B=50ms，选择102帧而不是101帧；等号边界使用整数单位。

### D3-B 原构建的有界追帧与证据边界

现行广播窗口、客户端操作准入和超时补缺见[当前追帧契约](client-protocol-txbot-plan.md#kcp-live-recovery)。

SModFrame 保存一份连续不可变历史，实时广播和补帧复用。在房间队列中确定恢复边界 H，提供恢复点之后至 H 的连续帧，并衔接 H+1 后实时帧；客户端按帧号去重、检查连续性。ModFrame 区分客户端连续收到帧 V 与已执行确认帧 E（E≤V），不把最大收到帧号或 KCP ACK 当成应用进度；旧连接代数上报无效。

限制历史容量、单次补发量及在途工作，房间队列只确定不可变批次，不等待逐包网络发送。历史不足明确返回无法从该点恢复，不生成虚构快照。连接建立、时间校准和追帧完成分别判断；是否恢复控制还受 SModState/ModState 限制。只有输入编排时不宣称拥有可信战斗快照、胜负裁决或完整预测回滚。大厅 SID/Ack 回放保持独立。


### D2-C 原构建接线

```text
KCP 安全连接 → 当前 Binding → Room actor Handler.Input
    → Fightroom 有界任务队列 → 以入桶时刻推进截止 → SModFrame 接纳
50ms ticker → 同一执行者 → SModFrame 连续封帧 → 有界历史
    → 调度者复制最多32帧 → 队列外广播 PVP_Frames → KCP（不回退 Gate）
```

`PVP_Input` 携带 RoomId、TargetFrame、InputSeq、MoveX/MoveY、Commands；每条 command 有整局递增 CommandID 和示例 Code。成功没有逐条 Response，统一确认帧说明接纳；错误仍携带请求原 Seq。`PVP_Frames` 携带房间ID和连续帧，每帧按 RoleID 稳定排序，玩家指令按递增 CommandID 排列。现有建房仍是单人示例，不新增匹配或容量预占。

参数为未来8帧、每玩家每帧8条指令、256帧历史，非压测配置建议。新连接重置 InputSeq，整局 CommandID 不重置；接纳的未来输入不因连接切换撤回。客户端消费与执行进度、重连后缺失帧恢复见 D3-B，不把这些接纳进度当成恢复完成。帧起点是本地实例建立时刻，原创建时间仍约束过期。发送落后超出历史时明确结束房间，不跳帧；发送失败记录错误且不自动重投。

生成器现按消息实际可见字段递归输出普通 DTO，不把辅助帧结构生成成 GD 或新命令；Go/TS 的 data 与 cmd 同名类型独立解析。实际验证见 [D2-C 证据](acceptance/t2-d2c-frames-20261203.md)。


### D3-A 当前接线

已落地 `PVP_Probe/Resp` 和 txbot 玩家战斗 API，见 [主线当前交付](client-protocol-txbot-plan.md#t2-d3-a-原构建交付与边界2026-12-03)。s2 在 Pvp receiveBattle 捕获，s3 在房间队列探测完成捕获；后续编码/发送等待仍计入扣除后 RTT 估计，不能声称已消除全部本机开销。相对房间 epoch 的微秒整数和随机时间轴标识在连接间保持，重连清空客户端旧校准后重新探测。示例余量与有效期见 txbot README；应用追帧已由D3-B接线，见[恢复实施计划](t2-d3b-implementation-plan.md)。


### D3-B 原构建接线

Join/Resume响应带TimelineID和RecoveryFrame(H)，Resume请求带同局TimelineID和ExecutedFrame(E)。PVP_Frames补充TimelineID。Actor接口新增client入口Catchup/Progress，生成各端纯协议；不改txgen注解，不额外生成Handler来源。

Catchup按AfterFrame复制至多32帧；首次恢复只至H，确认E≥H后可读取当前历史缺口。Progress上报V/E并返回Ready，校验原Binding、时间轴、范围和单调性。H的确定、连接安装与历史检查在同一房间任务内，发送不占房间队列。

txbot在连接重建前保存同局E，丢弃未执行缓存；新连接实时帧与补发帧合并到一个有界缓冲，ReadBattleFrames返回独立连续批次，ConfirmBattleFrames显式推进E。旧读取代次不能确认新连接；确认超时不撤回本地E，不自动重投输入。资源边界、用法及证据见[txbot README](../../txbot/README.md#d3-b-有界帧消费与恢复)。
