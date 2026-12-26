# tx 运行时设计

tx 在主模块内管理 Gate 接入、ActorRuntime、路由与通信，以及进程装配、SID 邮箱、GD 存取、事务和关闭协调。游戏如何登录、怎样建角、何时结算、如何合服，由应用工程实现。本文从首次接入者的视角解释当前结构，示例使用方式见 [README](../README.md)，具体参数和低层 API 见 [参考手册](api-reference.md)。

正文从 [Due 吸收验收基线](acceptance/due-absorption-da6-20261220.md)延续至[现行声明式装配](#cmod-lifecycle)。五种服务使用 `Spec.Requires` 和 `Instance`，接入时参照[API 参考](api-reference.md)。[ADR 0006](adr/0006-service-assembly.md) 记录声明式装配决策，文末的[目标模型](#model-evolution)区分已提供的声明契约与后续运行时接线。术语对照见[框架术语表](domain-model.md#names)。

Actor 寻址与正常关闭归属见 [Actor 放置](actor-placement.md)，通信 Actor 与业务对象边界见 [生命周期](service-actor-lifecycle.md)。[条件路由修正](actor-placement.md)和正常退出后的按需条件清理已接入；失联或收尾失败不触发自动改派。

<a id="framework-tour"></a>
## 框架分享导读

可以用“玩家登录、进入房间、服务停服”串起下面几张图。每张图只回答一个问题。

| 讲解顺序 | 看哪张图 | 读图要点 |
| --- | --- | --- |
| 1. 谁负责运行游戏？ | [工程边界与装配](#runtime-ownership) | 项目选服务，tx 管资源，服务按声明借用能力 |
| 2. 玩家从哪里进入？ | [整体通信链路](#整体通信链路) · [签票与接入](#login-sequence) | 大厅经 Gate，战斗可独立直连 |
| 3. 怎么找到同一个房间？ | [成员登记](#member-identities) · [房间双路径](#room-routing) | 服务实例、路由归属、本地 Actor 各有身份 |
| 4. 调用成功意味着什么？ | [投递与调用](#actor-delivery) · [数据写入](#storage-overview) | 发送、执行、Redis 提交与 MongoDB 写回分开判断 |
| 5. 为什么摘掉登记还不能接管？ | [排水与正常退出](#exit-proof) | 先完成在途工作和必要写回，再确认退出 |
| 6. 如何让调试提前暴露依赖缺失？ | [两种部署](#deployment-parity) · [五种服务的装配](#instance-assembly) | 对照现状，观察服务拆到不同进程后哪些依赖应保持不变 |
| 7. 哪些身份可以跨连接保留？ | [角色寻址](#instance-routing) · [玩家换连接](#gateway-boundary) | 角色的执行归属和玩家的下行绑定分别维护 |
| 8. 资源独占后如何一起退出？ | [启动与收尾](#instance-lifetime) | 每个实例拥有资源，宿主按实际使用关系协调关闭 |
| 9. 通信重构会改变什么？ | [实例与端点](#gd-identity) · [单向投递](#oneway-messaging) · [通知送达](#gd-delivery) · [同版换代](#gd-cutover) | 核对本代身份，按需要的结果选通道，交接后验证归属和数据连续性 |
| 10. 玩家断开就能回收 Role 吗？ | [回收候选](#role-residency) | 分清物理断开、SID 结束与 Actor 安全退出 |

## 工程与运行单位

以下工程在工作区中同级放置；树表示目录归属，不表示互相 import：

```text
workspace/
├── tx/             # 接入、集群通信、Actor、SID 邮箱、事务、存储及进程装配；不实现玩法
├── txgen/          # GD/Store、cmd/调用器及配置生成；不承接运行中的存储和集群
├── txconfig/       # 策划 Excel 与组织规则；不保存运行时合服状态或部署连接信息
├── txgame/         # 活动应用范本：Login/Gate/Game/PVP/Sched、受管 GD 与 Room 玩法
├── txclient/       # 配套客户端：协议用法、业务展示与有限验收
└── txbot/          # Go 玩家核心、WS/KCP 功能验收与独立 txbench 入口
```

应用不访问 tx 私有实现；tx 不反向依赖示例工程。业务身份、合服、赛季和世界规则留在应用。客户端不维护服务端归属权威或业务存储。

应用的 `gen/` 与 `server/` 是独立 Go module。根 `cmd/` 是外部运维入口，命令的 Go 实现位于 `server/cmd/`。应用解析自己的 YAML、环境变量和命令行，向框架传入强类型配置。受管实例在准备接收入口时才读取[内部通信部署配置](../modules/cluster/deployment.go)。只发 Tell 时不读取监听文件。独立宿主在 [Config.Open](../modules/cluster/resources.go) 时固定本次启动的地址。`TX_CLUSTER_CONFIG` 指定配置文件或目录，默认读取 `etc/etc.toml`，仅配置 Gate 和 Actor 接收端的单向监听地址。

| 名称 | 生命周期与身份 |
| --- | --- |
| Server / Runtime | 一次应用启动拥有的进程运行时；正常进程运行一个统一 Server，由宿主协调统一关闭 |
| Service | Login、Gate、Game 等子服务；同进程可组合多个，能力按声明授权 |
| CMod | 按需装配的能力模组。业务资源由服务实例独占，进程资源只交付已声明的视图 |
| Actor | 同一 ActorRuntime 内按 Kind 与实体 ID 区分。每次激活独占邮箱，集群归属按服务名和 UID 定位 |
| Session / Connection | 一次登录会话 / 该会话下的一次物理连接 |
| GD / Store | 业务数据 / 对同一数据的变更追踪视图，不是两份数据 |

服务 Context 只交付当前实例直接声明的能力。业务 Module 单例由项目管理；它可以保存配置缓存与自己拥有的资源，不因此获得分布式唯一性。

<a id="runtime-ownership"></a>
### 现状 · 服务实例与进程各自持有的资源

[Due 吸收](adr/0005-due-absorption.md#assembly)将实际使用的通信、接入和执行内核迁入 tx。应用和生成代码只依赖公开契约，构建与运行均无需旧 Due 仓库。下图用 txgame 的组合部署说明资源作用域，树枝表示归属。

```text
一个进程 · tx Server
├── 进程协调    日志、观测出口、Control、关闭期限
├── 按需共用    进程租约和发现目录、SessionID
└── 实例独占    同名模组在每个启用它的实例中各一份
    ├── Login   Mongo、开服目录、HTTP
    ├── Gate    OneWay、Locator、Redis、WebSocket、SID 邮箱、业务 Unary 收发
    ├── Game    OneWay、Locator、EntityHost、ActorRuntime、Redis、Mongo、Fusion、Procedure、开服目录、业务 Unary 收发
    │           可选 TaskConsumer 或 TaskPublisher，依赖 TaskStream
    ├── Pvp     OneWay、Locator、EntityHost、ActorRuntime、Redis、Room Actor、业务 Unary 监听、可选 KCP
    └── Sched   Locator、EntityHost、ActorRuntime、Redis、调度 Actor、业务 Unary 收发
```

五个服务合启时，Gate、Game、Pvp、Sched 各有一份 [Locator](../server/cmod_locator.go)。Gate、Game、Pvp 各自装配 OneWay。Game、Pvp、Sched 各自通过 ActorRuntime 执行业务，由 EntityHost 负责条件绑定和退出交接。只有 Game 和 Pvp 显式开启 Actor 单向接收。Actor 单向接收器由 OneWay 按 `ReceiveActors` 显式装配。Login 单启只需要 Mongo、Discovery 和发号能力。各实例按需订阅位置变更，通信资源先于本实例的定位 Redis 释放。受管实例共用一份发现目录和进程租约。各服务实例独占业务身份及按需装配的 [Unary 宿主与客户端](#instance-unary)。参见[实际登记](#member-identities)。

## 包结构与依赖方向

L0～L4 按职责划分，不对应五个目录。尤其 `storage/` 同时包含契约、后端适配和运行时，`modules/` 同时包含通用组件与标准服务；`internal/` 仅表示 Go 可见性。

```text
职责分层（不是实际目录）
├── L0  数据、协议与纯计算契约，不拥有外部资源
├── L1  后端驱动和传输适配
├── L2  可复用运行时及其接线，不规定项目服务如何组合
├── L3  进程组合、CMod 依赖、资源所有权与执行期能力视图
└── L4  标准服务及接入适配；应用自定义服务也位于这一使用层
```

`component/`、`lifecycle/`、`metrics/`、`log/` 是多层复用的横向机制。使用生命周期计数或指标并不获得进程资源的关闭权限；所有权仍由 L3 装配维护。项目配置、Handler 和业务 Module 位于应用工程，不进入 tx 的层级实现。

下面箭头统一表示“依赖方 → 被依赖能力”，不是必须逐层穿过的调用流水线：

```text
应用组合根 → server → internal/framework → L2 运行时 → 所需 L1 适配 / L0 契约
应用业务与生成代码 → runtime.Provider → 已绑定的 L2 公开能力
L4 服务实现 → 所需 L2 公开能力 / L0 契约
L4 注册适配 → server 的 Service / CMod 声明契约
L1 适配 → L0 契约
```

高层可以直接使用所需的低层公共契约，不为层级形式增加转发包装。同级组件允许按职责单向组合，例如 EntityCache 使用事务锁和写回安全判定；禁止循环依赖和反向取得宿主生命周期权限。公共包可以暴露私有内核的稳定类型，不能据此要求把全部 `internal/` 归到同一层。

实际包结构如下，只展开职责边界与主要入口，不穷举文件：

```text
tx/
├── meta/                 # [L0] 类型/字段/存储描述及 TypeRegistry
├── anno/                 # 生成期注解契约，不连接外部存储
├── astscan/              # Go 源码扫描与注解解析
├── change/               # [L0] FieldID、路径、操作和 Store 变更合并
├── protocol/             # [L0] CommandHash、不透明 Session 身份
│   └── bon/              # BON 编解码
├── storage/              # 根包 [L0]：RecordKey、读写/版本/删除契约
│   ├── config/           # 存储配置结构与校验，不读取项目 YAML
│   ├── redis/            # [L1] Redis 后端适配
│   ├── mongo/            # [L1] Mongo 后端适配
│   ├── task/             # Fusion 延迟落盘任务契约
│   │   └── redis/        # [L1] 延迟任务 Redis 实现
│   ├── runtime/          # [L2] 实例存储能力装配
│   └── fusion/           # [L2] Redis 热写与延迟 Mongo 回写
├── etcd/                 # [L1] 客户端、租约、revision、快照、Watch 和 CAS
├── sessionid/            # 独立写入发号；借用写入器，不拥有连接或成员租约
├── modules/              # 通用组件；service 子包另承接标准服务
│   ├── discovery/        # [L2] 服务实例、公开端点与租约
│   ├── cluster/          # [L2] 成员查询、定位与定向调用的借用视图
│   ├── gate/             # [L2] 大厅接入、连接事件与会话委托
│   ├── network/          # [L2] 可独立使用的安全 KCP 接入
│   ├── rpc/              # [L2] 实例独占的业务 Unary 宿主与定向客户端
│   ├── actor/            # [L2] Actor 调用、实体生命周期与定位
│   ├── agent/            # [L2] 账号验票、身份契约与 Origin 策略
│   ├── msgq/             # [L2] 会话绑定、内嵌下行邮箱、Ack 裁剪与回放
│   │   └── service/      # [L4] 内嵌邮箱的生命周期与控制服务
│   ├── tasks/            # [L2] 可靠任务公开契约
│   ├── taskqueue/        # [L3] 任务流、发布与消费的模组定义
│   ├── txn/              # [L2] Lockey、Procedure、Undo、同步/异步执行
│   ├── entitycache/      # [L2] 唯一实体对象、使用期、快照与回收
│   ├── writeback/        # [L2] 脏根登记、周期写回与最终持久化
│   └── control/          # 状态查询与排水协议
├── cmod/                 # [L3] 声明式模组契约，供内置和项目模组共用
├── server/               # [L3] 项目模组清单、服务声明、CMod 能力视图与实例装配
├── runtime/              # [L3] Provider 与执行期能力，不持有第二套连接
├── internal/             # 私有实现；不是单独一个层级
│   ├── framework/        # [L3] CMod 依赖、进程装配、资源所有权与关闭编排
│   ├── actorruntime/     # [L2] 静态方法、邮箱、准入与执行退出
│   ├── cluster/          # [L2] Gate、Actor 接收、Link、实体承载与定位
│   ├── discovery/        # [L2] 成员登记、订阅与状态更新
│   ├── transport/        # [L1] 网络、缓冲、握手、封包、OneWay 与业务 Unary 传输
│   └── taskqueue/        # [L2] JetStream 消费与完成语义适配
├── component/            # 有序登记及资源生命周期
├── lifecycle/            # 横向机制：准入、工作计数与关闭等待
├── metrics/              # 横向机制：Prometheus 指标封装
├── log/                  # 横向机制：统一日志
├── util/                 # 业务可选的进程内工具，由使用方拥有生命周期
│   ├── delay_queue.go    # 本地到期任务串行调度，不是 CMod 或持久化调度服务
│   └── event_bus.go      # 本地事件发布与订阅
└── cmd/txctl/            # 控制面命令工具，不进入业务热路径
```

`internal/` 由公共门面接线，应用不直接依赖。基础数据包不反向引用 Actor、服务或应用生成包。生成代码依赖 tx，tx 不依赖 txgen 或某个游戏的 GD。

### 业务本地有序调度

`util.DelayQueue` 与 EventBus 一样是应用可选择使用的工具，例如战场实例用它安排延迟动作，再按序投递自身邮箱。它不依赖 CMod、Redis 或 Actor，不承担 Fusion 回写任务和 sched 持久化任务的职责，也不因示例当前没有调用而作为废弃实现删除。

```text
业务 Add / AddScheduled
  → 到期时间堆（相同到期时间按登记顺序）
  → 每个 tick 取出到期批次
  → 单协程逐项执行回调（不持堆锁）
  → 周期任务沿用 TaskID，以回调完成时间 + interval 续排

业务外部 Stop
  → 关闭接纳与周期续排
  → 等待已派发批次完成
  → 释放未派发任务并结束
```

周期任务首次在下一次调度时执行，不等待第一个 interval；后续不追赶补跑错过的周期。`Remove` 可以取消尚未开始的回调或阻止正在运行的周期任务再次续排，不能中断已开始的回调。慢回调会推迟后续任务，tick 不是实时执行保证；如果回调只是向另一条邮箱投递，目标的执行边界仍由该邮箱负责。

`Stop` 是终止操作，可并发调用且均等待实际结束；必须在回调外调用，业务应保证回调最终退出。停止后 `Add` / `AddScheduled` 返回 `ErrDelayQueueStopped`，`AfterFunc` 返回 nil；再次使用须创建新队列，不新增自动恢复或持久化能力。

## 整体通信链路

以 txgame 为例，先看业务流量走哪条连接。图中的 KCP 接入由应用在 Pvp 服务实例装配。虚线为内部调用，箭头不表示全局串行或事务。

```mermaid
flowchart LR
    C[客户端] -->|HTTP 认证与选服| L[Login 服务]
    L -->|票据与 Gate 地址| C
    C <-->|大厅 WS| A[Gate 服务 · SID 邮箱]
    A <-->|Role 路由与大厅下行| G[Game node · Role actor]
    A -->|已绑定的 PVP_Act| P[Pvp node · Room actor]
    P -->|大厅直达请求的业务错误| A
    G -.->|内部 Call / Tell| P
    P -.->|内部调用| G
    C <-->|独立 KCP 战斗| P
```

大厅通过 Role actor 查询对局，实时帧与终局快照经战斗连接返回。大厅单向操作的结果需另查业务状态。具体入口见 [txgame 双通道](../../txgame/docs/design.md#pvp-的业务生命周期)，持久化任务另见[可靠任务](#可靠任务)。

etcd 管实例发现和新 Session 发号；Redis 管会话绑定及项目热数据；Mongo 管持久文档。普通上下行及同 Session 恢复不增加发号写入，它们都不是每条业务上行必须串行经过的节点。

## 启动、能力组合与执行上下文

```text
tx/
├── server/                       # [L3] 统一进程装配入口
│   ├── builder.go                # 配置工厂、服务清单与元数据登记
│   ├── assembly.go               # 实例装配与强类型借用
│   ├── context.go                # 服务直接选用的能力视图
│   ├── service.go                # 服务声明、实例与生命周期
│   ├── cmod_actor_runtime.go     # 每实例按需装配本地执行内核
│   ├── cmod_entity_host.go       # 实体承载与退出交接
│   ├── cmod_oneway.go            # 按实例管理单向通信
│   ├── cmod_locator.go           # 实例独占定位客户端与归属缓存
│   ├── cmod_procedure.go         # 显式选择 Procedure 及写回组件
│   └── server.go                 # Start / Run / Drain / Stop
├── cmod/                         # 模组定义、依赖与导出契约
├── internal/assembly/            # 按实例解析、预检与注入
├── component/                    # 受管所有者的生命周期
│   └── host.go
│       └── Host                  # 按依赖启动，逆序排水和关闭
├── internal/framework/           # [L3] 实例资源与进程协调
│   ├── assembly.go               # 连接发现、存储、事务等运行时
│   ├── cmod_assembly.go          # 冻结直接授权及启动顺序
│   ├── shutdown.go               # 进程排水、最终写回和依赖释放
│   └── server.go
│       └── Server.Start / Run    # 启动阶段、失败回滚与退出编排
└── runtime/                      # [L3] 执行期能力视图
    └── access.go                 # Provider：从操作上下文访问已绑定能力
```

项目登记 [ServiceRegistration](../server/service.go)，提前创建本次启动的纯业务对象。`RunOptions.Services` 选定服务后，[实例装配](../server/assembly.go)只为选中的实例解析依赖、构造模组和检查服务参数。未选实例不执行模组工厂、Validate 或 Init。项目公共配置仍须有效。

```text
              Gate 与 Game 组合启动（节选）
Gate.Requires                       Game.Requires
  rpc、rpc-client、discovery           rpc、rpc-client、discovery
  oneway、locator                     OneWayOptions{ReceiveActors: true}
  redis-storage、session-id           entity-host、locator、actor-runtime
                                      procedure、fusion-storage → Redis、Mongo
        │                                  │
        ├── 各实例按自己的直接声明授权 ────────┤
        ↓                                  ↓
Gate.CMods 与 Provider              Game.CMods 与 Provider
        │                                  │
        └──── 只合并进程资源的有效顺序约束 ────┘
                    ↓
           逐实例转换配置与整批预检
                    ↓
       按序启动并按需交付 → 各服务 Init → 开放
```

图中箭头表示模组依赖。Game 要直接调用 Fusion 和 Locator 时，仍要在自己的 `Requires` 中声明它们。只使用 Fusion 不能直接取得 Redis 命令客户端。Gate 直接使用 [RPC 和 Redis](../../txgame/server/services/gate/registration.go) 启动[内嵌邮箱](../modules/msgq/service/service.go)，无需 ActorRuntime 或另一份服务声明。完整选择见[五服务对照](api-reference.md#服务组合示例)。

NID 指目标服务的实例 ID。Game 和 Pvp 同进程部署时，各自仍有 OneWay 端点和承接 Actor Call 的业务 Unary 端点。Gate 从 RPCClient 借用定向调用能力，无需 ActorRuntime。跨实例调用见[投递与调用](#actor-delivery)。

<a id="actor-runtime-assembly"></a>
### 实例内的执行与通信

[ActorRuntime](../server/cmod_actor_runtime.go) 可以单独启用。服务直接声明 `cmod.Require("actor-runtime")`，通过 `CMods.ActorRuntime *actor.Runtime` 登记方法、任务与关闭钩子。仅由 `entity-host` 间接引入时，业务没有直接访问权。每个实例只创建一份内核。

```text
ServiceInstance
├── ActorRuntime   Init 登记 Kind 与方法 → Open 冻结方法表
│   ├── 本地调用、业务 Unary ─┐
│   └── 可选的单向路由 ──────┴→ 本代 Actor 的同一邮箱 → 串行执行
├── Locator        归属读取、条件写入与按需缓存
├── EntityHost     借用 Locator 和 ActorRuntime → 公布承载资格 → 允许 BindLocal
│                  执行排水与最终写回成功 → 确认正常退出 → 宿主撤销登记
└── OneWay         按实际入口准备资源
    ├── Gate       发送上行与连接事件，接收普通下行，无需 ActorRuntime
    ├── Game、Pvp  ReceiveActors 为真 → 接入上行和 Tell，向 Gate 下行
    └── 仅发 Tell  首次发送才订阅目标成员，不因发送而开启监听或定位
```

[冷激活核验](../modules/actor/lifecycle/entities.go)和[本地入箱](../internal/actorruntime/actor.go)均使用目标实例的 Provider。同实例保留事务，跨实例隔离来源事务与缓存，保留期限与 Trace。无单向入口时只登记方法，不创建网络路由、分派队列或监听。通信准备失败时，即使本地方法已开放，服务回滚期间的跨实例 Tell 也会收到关闭错误。

`Service.Start` 可使用已开放的本地 Actor。`entity-host` 把[实体承载与退出交接](IMPLEMENTATION_PLAN.md#gd5-d3c)放在同一个模组。Game、Pvp 和 Sched 均直接声明它。Sched 默认只使用业务 Unary，无需 OneWay。只装配本地 Actor、Locator、Discovery 和 Unary 的调用方也可以存在，因此不能据此推导承载资格。

[OneWay](../server/cmod_oneway.go) 按实例管理发送器。Gate 在接入时准备下行入口，Game 和 Pvp 由 OneWay 准备 Actor 接收入口。Game 的定向 Tell 复用本实例的发送器，按目标实体稳定选路。混用静态方法和手工路由时，整组先过有序 Router 再入箱。确认广播和频道发布从本机发现目录选取可用的 Unary 目标，无需目标具有单向地址。

统一装配复用 `internal/framework` 的依赖顺序和启动回滚。退出触发后，`Run` 与 `Stop` 共享[进程关闭流程](../internal/framework/shutdown.go)。txgame 在组合与拆分部署中沿用同一组服务声明和通信路径。

### 进程关闭与数据所有者

```text
正常关闭 · 受管实例共用一次交接
  关闭新准入 → 等待已领取工作与 Actor → 等待在途 Unary 响应
            → 排空 Procedure → 服务 Flush → 必要写回
            → 各 EntityHost 确认正常退出 → Discovery 撤销登记
            → Drained → Stop 释放留存资源
同版接管 · 保留原定位空间
  旧进程停止 → 新实例公布 → 首次访问读取旧归属
            → 有效目录确认旧实例缺席 + 正常退出证明
            → 按旧值条件清理 → 竞争绑定 → 使用获胜实例
```

停服以进程为单位，同进程所有服务一起停止准入和收尾；需要单独启停则分进程部署。每个服务实例有自己的身份和端点。进程控制入口不提供 `StopService` 或按 Actor 类型独立排水。

现行宿主先停止领取[可靠任务](#可靠任务)，保留 Actor 投递能力直到消费循环和本地 Handler 都已退出。随后封闭 Actor 准入，等待已开工的 Actor 工作、服务后台任务与原 Hook。每个 Procedure 独占执行器与异步额度。[全部实例的事务](../internal/framework/runtime.go)排空后才允许任一服务最终 Flush，再排空各自的 WriteBack 和 Fusion 待发工作，最后逆序释放资源。各服务负责自己的数据收尾，Mongo CMod 只管理存储连接。

进程关闭先等待执行与在途响应，再排空 Procedure，完成最终写回、正常退出确认和注销。失败阶段保留依赖，启动回滚按实际启动顺序逆向释放。

[执行排水](#node-drain)通过 `cmod.Quiescer` 将关闭准入和等待实际退出分开。宿主在两步之间通知服务后台任务退出，避免钩子与后台任务互等。

[OneWay](../server/cmod_oneway.go)记录 Hang 登记和销毁结果。[Gate](../../txgame/server/services/gate/registration.go)自己保留已完成的注销结果。`CModShutdownReporter.ShutdownError()` 只读汇总已发生的错误，即使业务 Flush 失败也能取得登记错误。该读取不注销、不重试，不替尚未执行的操作生成结果。

一次 `Stop` 的所有阶段共用 `runtime.lifecycle.drainTimeout` 与调用方期限中较早的绝对截止时间。WriteBack 最多三轮、间隔沿用 `FlushInterval`，且还受 `ShutdownFlushTimeout` 限制；已确认记录移出 pending，失败记录保留。应用独占数据的重试属于其 Flush，Mongo CMod 只管理连接。最终错误包含组件、记录、尝试次数和底层原因。索引式 Fusion 的[提交边界](adr/0001-fusion-storage.md#layout)是数据 Redis 确认变更、修订和 Dirty Index。[关停时](../storage/fusion/dispatcher.go)另等在途发布退出，限时尝试剩余提示。正常退出也不能证明 MongoDB 已写回。

Run 加入已有关闭时，等待不因工作期限到达而提前结束。原工作继续使用自己的总期限。下层 I/O 必须响应期限，调用实际返回前不释放依赖。最终失败的未确认数据和依赖保留到失败退出，进程退出后内存数据可能丢失，不提供 WAL 或无限重试。

普通 Tell 在停服时不保证尚未开始执行的消息继续执行，也不自动重投；已开始 Handler、已接纳 Procedure 和待写数据保持排水边界。会话控制、可靠任务的确认契约不因此改变。应用自己的后台任务与业务实例收尾由服务 Flush 负责。

### 能力依赖与启动顺序

`GeneratedData(data.DefaultTypeRegistry())` 只登记类型元数据，供 Mongo 索引和 Fusion 变更解码等能力使用；通用接口是 `meta.TypeRegistry`。它不绑定 Reader，不启用存储 CMod，也不在关闭时清理生成包全局变量。默认 `Find/Snapshot` 从显式 ctx 的 Provider 取得存储能力；独立工具需要自选资源时使用显式 `Load*(ctx, reader, ...)`。

| CMod | 强依赖 | 说明 |
| --- | --- | --- |
| RPC | 无 | 本实例的业务 Unary 监听。已选 Discovery 时在其后读取追踪配置 |
| RPCClient | Discovery | 本实例的定向调用与连接管理，只出站时不开监听 |
| RedisStorage、MongoStorage | 无 | 各实例按选中路由建连并独立探测健康 |
| Discovery | 无 | 初始化进程身份和目录，整批就绪后公布各实例端点 |
| SessionID | Discovery | 借用共享 etcd 连接发号，由框架核对准入与身份有效性 |
| Locator | 无 | 实例独占定位 Redis、按需缓存和退出记录读写，业务只借用位置操作和退出查询 |
| OneWay | 按接收方式确定 | 定向发送不引入定位和执行。Gate 分开借用 OneWay 与 Locator。Actor 接收显式选择 `ReceiveActors`，并直接声明 Locator、ActorRuntime 和 EntityHost |
| ActorRuntime | 无 | 每实例一份静态方法表和本地执行入口，服务直接声明后可注入 |
| EntityHost | Locator、ActorRuntime | 通过 Discovery 公布资格并协调正常退出，独立接收宿主仍自行登记 |
| TaskStream | 无 | 持有本实例的 JetStream 连接，核对预部署源流 |
| TaskPublisher | TaskStream | 导出 `tasks.Publisher`，不启动消费 |
| TaskConsumer | TaskStream | 业务就绪后领取任务及耗尽通知，业务回调可按需调用 Actor |
| FusionStorage | RedisStorage、MongoStorage | 内部组合热写与延迟任务 |
| Procedure | 同步提交需要 Fusion | 使用 WriteBack 时只等待已经选用的存储，按事务使用者的直接授权写回 |

[框架装配](../internal/framework/cmod_assembly.go)先收齐各服务的选择，再按上表准备必要依赖。排序关系只约束已选模组，变更服务登记顺序不能导致提前开放或多开监听端口。

<a id="cmod-lifecycle"></a>
### 谁决定启动顺序，谁负责回收

[实例计划](../internal/assembly/graph.go)负责选取模组、依赖排序和授权。单服务直接使用图顺序。组合部署期间，[共享资源排序](../internal/assembly/schedule.go)按所有者合并已生效的顺序边，重复使用的物理资源只启动一次。跨服务的物理顺序不增加实例权限。顺序确定后，[宿主](../component/host.go)只接收有序的登记名和资源所有者。[装配层](../internal/framework/cmod_host.go)将内置资源的启动结果交给各自的借用方。

```text
选中实例 → 解析并冻结授权 → 检查服务及字段 → 转换已选配置
                                        ↓
                        登记所有者并执行全部模组预检
                                        ↓
                     按序 Start，每项独占一组后台任务
                         ├─ 全部成功 → 服务初始化与开放
                         │             → 业务收尾 → 逆序 Drain（可选）
                         └─ 启动失败或取消 → 跳过未启动项，跳过 Drain
                                        ↓
                从最后进入 Start 的所有者开始逆序释放
                取消任务 → 等实际退出 → Stop（可选）→ 上一个所有者
                      等待未完成或 Stop 返回 ErrStopDeferred
                               → 保留当前项和依赖，稍后续等
```

启动期间的取消在同步回调交界处生效。最后一个 Start 返回后也检查取消。失败项可能已经取得部分资源，必须参与回滚。清理预算从失败时起算，启动耗时和启动上下文的取消均不占用该预算。这里的回滚针对 CMod 启动阶段，服务开始初始化后的收尾仍按[进程关闭流程](#exit-proof)执行。公开接入见[自定义 CMod](api-reference.md#public-cmod)。

内建 Fusion 分发器、回写调度器及 Redis/Mongo 健康探测均登记到各自的宿主任务组。启动失败的逆序回滚先取消并等待当前组件工作实际退出，再关闭其依赖；等待超时保留组件与连接供后续有限重试清理，不能因为进程根任务稍后才取消，就提前关闭后台工作正在使用的存储。

本实例选中的存储先于 WriteBack 启动，使用事务的项目组件随后启动。只有同一使用者在本实例直接声明的事务和存储组合才能向 WriteBack 提供写回权限。其他实例选择的存储不参与本实例排序或授权。共享 GD 的生成描述在查询、快照和创建/删除前检查调用服务声明的存储能力，缓存命中与冷加载遵循同一规则；检查只读进程内能力，不创建 Reader 或访问存储。

```text
应用解析配置、选择服务
  → Builder：生成类型目录 + ServiceRegistration + 可选进程 Setup
  → 实例装配与配置预检 → 启动选中 CMod 和相应连接、校验消费者静态契约
  → 可选进程 Setup → 服务 Init：模块与 Handler 装配
  → ActorRuntime 开放本地执行，OneWay 按需准备接收端口 → RPC 与独立运维控制监听
  → 全部 Service.Start 成功（如 Gate 启动网络）→ 开启发号和本地业务准入
  → OpenInput 准备输入资源，不领任务 → 复核启动错误
  → 整批公布服务实例与通信 Work → 本地认领，启动接收循环
  → StartInput 启动补漏与普通消费 → Start 成功
```

[启动顺序](../internal/framework/server.go)区分三种可用性。服务启动钩子可以准备本地 Actor。全部服务启动成功后，外部入口才可通过业务准入。首次绑定由[同批成员公布](../modules/discovery/publication.go)控制。服务可见和接收端允许新增归属分开判断。

```text
独立 Gate 首次定位                  Game 启动时存在积压任务
         │                                     │
    查实体宿主候选                         OpenInput 打开订阅
         │                                     │
         ├── 提交前看不见本批宿主             │ 不拉取
         │                                     │
         └────────── etcd 原子公布 Work ────────┤
                     │                         │
              Watch 异步更新             StartInput → 首次 Next
                     │                         │
                     └── 按 Work 选址 ← PrepareGame
                               ↓
                      Redis 原子绑定 → Role Call
```

登记冲突时整批不写入。若事务回执丢失，按准备租约、首次写入修订和完整内容核对所有登记。[Discovery](../modules/discovery/publication.go) 将本批已提交的实例合入本机有效目录，按修订拒绝旧快照。受管成员查询不逐次读取 etcd 前缀。其他实例的 Watch 及各发送方的 Link 仍异步更新，Actor Call 成功不保证单向投递已取得目标。

启动提交前失败，宿主先停领并排空已接纳的业务，再收尾资源。未公布的实例不登记 Hang，也不签发正常退出证明。公布成功后到达的取消按运行期关闭处理。若自定义 `StartInput` 同步 panic，宿主先走运行期关闭，再重抛。只有排水、写回和必要收尾成功才能登记正常退出。

`Start` 负责启动并返回，`Run` 等待调用方取消或框架致命错误，再由宿主发起或加入进程有序关闭。数据所有者负责有限写回重试，入口不重新执行整轮排水。直接使用 `Start` 的调用方需要自行安排 `Stop`，包括启动失败但回滚尚未完成的情况。

提交前的致命错误取消启动操作。RPC 和控制入口意外退出交给 Server 处理。失败只清理已取得资源，不恢复部分服务。准备消费者不领取任务，消费保持在业务就绪之后。

txgame 的 Gate 服务持有内部监听器和玩家连接。Gate 排水取消连接上下文，等待 Gate 关闭及会话协程实际退出，再释放会话路由、发送器和内嵌邮箱。等待超时保留资源供重试。

服务发现 Running、子服务 Running 和实体已激活分别判断。服务 Init 完成 Kind 与共享方法装配，Start 不能等待尚未开放的普通业务入口。

进程 Setup 不能取得实例的存储、缓存和事务。服务从 Init 上下文取得本实例的 Provider，Handler 不保存装配 Context。Handler 外的应用适配层创建操作范围，业务 GD 查询显式沿用 ctx，Procedure 内使用 `tx.Context()`。取消和期限是执行边界，不是“传了 ctx 就自动进入事务”。

```text
Handler 边界：消息 Context → 有期限的操作 ctx
  → Module：沿用 ctx → 生成 Find / Snapshot 或远端调用
  → Procedure：派生事务 ctx → 共享锁与对象登记
  → 返回响应 → 结束操作范围
```

纯计算无需无用途 ctx；后台工作不能保存已结束的请求 ctx。完整用法见 [运行时访问](runtime-access.md)。

## 服务发现与 Actor 放置

<a id="member-identities"></a>
### 现状 · 一次启动如何公布多个服务实例

以下是启用 Discovery 的 txgame 组合部署。进程负责续租和观测。每个服务实例取得独立身份，通信和公开接入端点按用途放进同一份登记。

```text
ProcessID → 进程观测、独立 Control RPC、etcd 租约
    │
    ├─ 准备   /instances/<ProcessID>  starting，不参与分配
    │         服务初始化 → 监听就绪 → OpenInput 准备完成
    │
    └─ 一次 etcd 事务撤下准备记录，按实例公布 running
             ├─ Login L    身份与服务名，无业务 RPC
             ├─ Gate  G    gate.websocket、OneWay、业务 Unary（会话控制和确认命令）
             ├─ Game  A    entityHost、OneWay、业务 Unary
             ├─ Pvp   P    entityHost、OneWay、业务 Unary、可选 KCP
             └─ Sched S    entityHost、业务 Unary
                       ↓
            本地认领本批修订 → StartInput → 消费和调度
```

[服务宿主](../internal/framework/publication.go)按启用的实例准备端点。[Discovery](../modules/discovery/publication.go)写入同一租约下的实例记录。[成员句柄](../internal/discovery/membership/directory.go)只借用目录与本实例的工作状态更新能力。Gate 的 GID 就是 G，Game 的 NID 就是 A。服务的 [Instance()](../internal/framework/publication.go) 在公布后读取本进程该实例的目录声明，生命周期状态仍由本地宿主提供。目录失效或撤租时保留本地身份，不能从身份推断分配资格。Actor 方法由各实例在业务 Unary 宿主登记。纯出站实例无需伪造接收端点。[历史验收](acceptance/due-absorption-da5-a-20261220.md)中的双目录计数仅适用于迁移前。

<a id="discovery-members"></a>
#### 从同一份登记读取成员

```text
服务实例声明身份与 entityHost      通信入口声明角色、地址和路由
              └──────────────┬──────────────┘
                    Discovery 统一公布
              ┌──────────────┴──────────────┐
         本机认领本批修订                 远端 Watch
              └──────────────┬──────────────┘
                   本进程的有效成员目录
                   ├─ Members        有单向地址的目标
                   ├─ UnaryTargets   可接纳确认扇出的目标
                   └─ EntityTargets  可承载实体的实例或已有归属
```

[登记](../modules/discovery/publication.go)中 `id`、`state`、`entityHost` 各有一份。`status` 表示服务生命周期，`state` 表示通信工作状态。服务已进入 `draining` 时，即使 `state` 仍为 `work`，[目录](../modules/discovery/directory.go)也只允许按已知目标定向访问，停止新分配与扇出。目录临时失效时不能据此判断旧实例已经退出。

通信入口关闭时归还自己的订阅。宿主在业务收尾与退出交接完成后统一撤租。[独立观察工具](../modules/cluster/resources.go)按次从 etcd 读取权威快照，复用相同的目录投影，避免将 Watch 的传播延迟误判为注销失败。未启用联合登记的独立宿主自行管理其成员租约。

```text
tx/
├── modules/actor/                  # [L2] 公开执行契约，不维护第二套邮箱或成员目录
│   ├── location/location.go        # 首次绑定、正常退出确认、旧绑定条件清理
│   ├── lifecycle/entities.go       # 原生 Actor 按需创建与显式销毁
│   └── call/call.go                # 内部 Call 的完成关联
├── server/cmod_locator.go          # [L3] 按实例持有定位 Redis 与退出记录
├── server/cmod_entity_host.go      # [L3] 实体承载与正常退出交接
├── server/cmod_oneway.go           # [L3] 单向通信资源
└── modules/discovery/              # [L2] 服务实例、公开端点与发号依赖

Discovery                      # 发布登记、维护目录、按进程撤租
Locator                        # UID + 服务名 → NID；绑定与成员租约分离
ActorRuntime                   # Route 分派、单邮箱串行执行与退出等待
```

### 运行身份与 SessionID

进程和服务实例分别生成 `AppID-UUID` 形式的不透明 ID。同进程的实例共用进程租约，失租后停止发号。txgame 的 [Gate](../../txgame/server/services/gate/registration.go) 将注入的 `s.CMods.SessionID.AllocateSessionID` 传给选角流程。选角成功后为新 Session 独立 Put，取成功响应的 etcd revision，编号不编码 InstanceID、时间或逻辑槽位。

SessionID 保持 `0 < id <= 2^53-1`，可由 JavaScript 安全整数表示；它不是连续业务序号，也不保证并发响应按编号顺序到达。取消、错误、范围越界或返回前身份失效均不返回成功编号，允许已写入但未返回的编号形成空号；不预取、不自动重试或降级发号。单次写入失败不代表 Discovery 已失去租约。同 Session 断线恢复沿用原编号和既有 Seq/Ack 契约。

框架持有进程级 etcd 客户端，Discovery 通过 `NewRuntimeWithClient` 借用，发号器通过最小 `RevisionWriter` 借用。先停止借用者再关闭连接；独立使用 `discovery.NewRuntime` 时仍由该 Runtime 创建并关闭自己的客户端。

将规范化的 Discovery `Prefix` 去掉 `/instances` 后记为 `R`。同一环境的 Login 和 Gate 向 `R + "-session-ids/issuer"` 写入固定短值，不为每个 Session 建键、不挂成员租约。例如 `/txgame/local/instances` 派生 `/txgame/local-session-ids/issuer`。该键位于成员 Watch 域之外，发号不会触发目录刷新。

```text
进程登记 → 服务启动成功 → 开放发号
  ├── Login 签票      → 独立 Put 取 revision → TicketOrder（票据顺序）
  ├── Gate 选角成功   → 独立 Put 取 revision → SessionID（逻辑会话）
  └── Gate 短断恢复   → 沿用原 SessionID
关闭发号准入 → 取消在途发号 → 借用者退出后释放 etcd 连接
```

首次切换须停用所有旧算法发号入口、结束旧会话并使旧票据失效后重新登录，不承诺两种算法混部互斥。此后同一算法下重启不重置 revision。保留有效 Session 的 etcd 快照恢复或集群重建必须保证 revision 高于此前已发号上界。无法证明时先使旧会话和票据失效。删除发号键不会重置集群 revision，也不能充当恢复安全证明。Login 与 Gate 的写权限和备份要求见 [API 参考](api-reference.md#服务发现)。MVCC 历史由 etcd 运维策略管理，tx 负责目录 Watch 的失效与快照恢复，业务不参与清理。配置与维护边界见 [etcd 使用与维护](api-reference.md#etcd-使用与维护)。

### Actor 归属与目录

Discovery 保存服务实例身份、承载资格、端点与状态。Locator 保存 UID + 服务名到 NID 的绑定。首次绑定、正常退出确认和条件清理见 [归属契约](actor-placement.md)。不再维护 Slot、Generation 或 MainServerID 共节点策略；容量筛选后置。

```text
启动快照 + Watch + 本批已提交登记
                ↓
        Discovery 同一份目录
          ├─ 实例 ID → Unary 端点
          ├─ 通信方向 → 成员变化 → Link 更新路由，退役旧连接
          └─ 实例 ID 或服务名 → 实体承载资格

应用装配授予定位权限 → 生成引用按实体 ID 调用 → Resolver 解析本次 NID
  ├─ Authority 查 Locator 权威归属，再向 Discovery 核对宿主
  └─ location.Resources 优先借用本地单向接收成员视图
       ├─ 找到归属和端点 → 定向发送
       └─ 本地缺失且允许创建 → 交给 Authority 核验
```

[实体资格查询](../modules/discovery/directory.go)已有归属时按完整实例 ID 查找。只有尚未绑定或旧实例缺席才按服务取候选。只有 `entityHost`、服务名及运行状态均符合要求才允许首次分配。单向地址和 Unary 地址都不能单独证明实体承载资格。服务通过 `entity-host` 声明承载资格，具体方法、实体和来源仍由目标核验。目录失效时拒绝新定位，保留旧绑定及连接代，等有效快照恢复。

[定位接口](../modules/actor/location/resolver.go)只向生成代码暴露本次请求需要的信息。是否允许首次绑定由传入的函数决定。两条路径在仅查询时的旧绑定清理规则不同，见[权威定位决策与代码](actor-placement.md#权威定位如何判断能否换宿主)。

```go
type Resolver func(ctx context.Context, uid int64, service string) (string, error)
```

<a id="room-routing"></a>
### 现状 · 两条路如何找到同一个 Room Actor

以 txgame 中已经创建的房间为例。Game 知道房间编号，Gate 则从已认证连接取得玩家编号。两条路径最终进入同一代 Room Actor 的串行邮箱。

```text
Game 查询房间成员 → (pvp, RoomID) 查房间宿主 → Actor Call
玩家发送 PVP_Act  → (pvp, RoleID) 查转发目标 → Gate 经 OneWay 投递

同一 Pvp 实例
  按 RoomID 查已有 Actor ─────┐
  按 RoleID 查本地玩家绑定 ───┴→ 同一代 Room Actor → 邮箱串行执行
```

[建房](../../txgame/server/services/game/modules/fightroom.go)建立房间归属。[进入房间](../../txgame/server/services/pvp/modules/room.go)再建立玩家到 Pvp 的转发绑定，以及[玩家到本代 Actor 的本地绑定](../internal/actorruntime/kind.go)。离房可解除玩家绑定，房间仍能服务其他成员。两路之间没有全局到达顺序保证。战斗 KCP 直连见[整体通信链路](#整体通信链路)。

## Actor 创建与明确回收

```text
tx/modules/actor/
├── lifecycle/entities.go   # 宿主核验与冷访问权限
│   ├── Lookup              # 只查已有实例，冷路径核验后复查
│   └── Activate            # 授权入口按需激活，返回本代句柄和新建标记
├── call/call.go            # 单次调用完成与等待取消
└── location/location.go    # 借用集群目录，不另建缓存

tx/internal/actorruntime/
├── runtime.go              # 实例准入、任务与关闭钩子
├── kind.go                 # 静态方法、实例表和显式玩家绑定
└── actor.go                # 本代邮箱、执行、停止与退出确认
```

[Actor 内核与实例生命周期](adr/0003-actor-runtime.md)约定启动前装配共享方法。接收端按已认证 UID 查 Role，或按玩家绑定查本代 Room。普通上行和内部 Tell 不冷建。内部 Call 按实体 ID 定位，由应用决定只查或允许激活。房间只有内部 Create 能冷建。停止使用本代 `RequestStop`，外部可等待 `Done` 确认实际退出。

Role 按需创建并驻留至 ActorRuntime 关闭；离线操作完成或 SID 结束不自动回收。Gate 本地邮箱与绑定清理不依赖 Game。Room 正常结束在 KCP 终局发送与连接回收完成后显式请求销毁；PVP 进程关闭则先等待 Actor，再由业务 Flush 结束对局。不保留 idle/timer/pending、资源引用计数或旧 Closing 状态机。回收允许丢弃未开始普通消息；已开始 Handler、Procedure 和写回边界保持。

请求停止本代 Actor 不会自动销毁业务对象、清理 GD 缓存或解除实体归属。后续激活由明确的准备入口校验业务状态。完整契约见[服务与 Actor 生命周期](service-actor-lifecycle.md)。

<a id="actor-delivery"></a>
## RPC 与内部调用

```text
tx/
├── modules/rpc/                    # [L2] 实例业务 Unary 监听、登记与定向调用
│   ├── Registrar                   # 服务只借协议注册与端点读取
│   ├── Host                        # 装配层拥有监听、启动与关闭
│   └── ClientPool                  # 调用方实例持有，按目标实例借用与退役连接
└── modules/msgq/admission_client.go  # [L2] 按角色定位，精确终止原 SID
```

<a id="instance-unary"></a>
### 业务 Unary · 实例独占与整批公布

[GD3-C1](IMPLEMENTATION_PLAN.md#gd3-c1) 已落地实例独占 Unary 接线。[生成的 Actor Call](IMPLEMENTATION_PLAN.md#gd3-c2)、[跨 Gate 会话控制](IMPLEMENTATION_PLAN.md#gd3-c3)和 [Gate 确认命令](IMPLEMENTATION_PLAN.md#gd3-c4)共用调用方实例的客户端。独立运维 Control RPC 属于进程。

[GD3-C5](IMPLEMENTATION_PLAN.md#gd3-c5) 之后，普通投递与确认投递走不同通道。对同一个 Gate 的两种调用，完成点也不同。

```text
调用意图                            现行通道                  调用方可据此判断
普通上下行、Tell、连接事件 ────────→ OneWay                    本地提交结果
Actor Call ───────────────────┐
绑定、订阅、在线查询与确认投递 ──┼─→ 目标实例业务 Unary       对应方法的执行或接纳结果
精确终止原 SID ────────────────┘
只读检查 SID ────────────────────→ 权威许可存储             查询时的许可记录
运维排水与停止 ──────────────────→ 进程 Control RPC         进程交接进度
```

下图说明业务 Unary 的实例边界与收尾顺序。连接退役阻止新借用，已有借用等本次调用返回再释放。断连或超时可能使结果未知。

```text
服务实例 A       rpc-client → 按目标实例 ID 查目录 → 借用对应连接
                                                      │
服务实例 B       rpc ← 独占监听 ← 核验唯一目标 ID ← Unary 请求
                  └→ 本实例准入 → 绑定 B 的 Provider → Handler → 响应

启动    准备监听 → Init 登记方法 → 监听已开，准入仍关
        → 整批提交 → 合入本机有效目录 → 开放各实例准入 → 启动主动输入
关闭    封闭普通入口 → 等已领取输入 → 封闭 Actor 入口
        → 已接纳工作仍可出站 → 等待处理与响应交付
        → 最终写回和模组排水 → 撤登记 → Drained → Stop 释放留存连接
```

[本机目录](../modules/discovery/publication.go)按提交修订合入本批，同修订的完整 Watch 快照补齐其他实例。失效期间不依据局部登记恢复可用。外部调用可能先看到登记、随后才开放准入，此时收到 `Unavailable`。不能把所有同码错误解释为未执行。

[客户端](../modules/rpc/client.go)每次调用借用一代连接。目录确认实例消失或地址变化后停止新借用，旧代归还后关闭。Watch 暂时失效时拒绝新解析，不中断借用。自身排水等所有代归还，保留当前连接到物理关闭。

[业务宿主](../internal/framework/cmod_rpc.go)按本地登记的生成服务类型识别 Actor 方法。普通入口关闭后到执行入口封闭前，符合条件的 Actor Call 仍可进入。此处按入口控制时序，不追踪请求是否由某个已领取任务发起。目标先行排水时，下游调用允许失败。

同进程的两个服务实例仍按各自的实例 ID 通信。[生成方法](../../txgen/gen/templates/protocol.go.tmpl)区分显式本地投递和按宿主寻址。[OneWay.Tell](../internal/cluster/link/oneway.go) 拒绝将跨实例的 Tell 发给自身。

```text
持有本代 Actor → 本地 Post → 直接尝试入邮箱，不重新寻址或激活

生成的实体引用 → 检查所需的 Unary 或 Tell 发送能力 → 定位宿主或使用指定实例 ID
  ├── 定位失败 → ResolveError，尚未发送
  └── 已确定宿主
      ├── Tell → OneWay.Tell → 单向帧 → 只取得本地提交结果
      └── Call → 本地目录按实例 ID 借连接
                 ├── 借用失败 → ResolveError，尚未发送
                 └── Unary → 核验目标 → 按方法查找或激活 → 邮箱执行 → 交付结果
                             └── 发送后超时或断连 → 结果未知，不自动重投
```

**定位失败的识别。** 在返回 `error` 的业务方法中，用 `errors.As` 区分生成引用的定位错误，再用 `errors.Is` 检查取消等底层原因。其他错误可能发生在编码、传输或业务处理阶段，仅凭超时无法判断能否撤销占位。参见[建房清理示例](../../txgame/docs/design.md#示例的实体归属与启动边界)。

```go
var target *location.ResolveError
if errors.As(err, &target) {
	return fmt.Errorf("定位 %s/%d 失败: %w", target.Service, target.UID, err)
}
return err
```

[OneWay](../server/cmod_oneway.go) 管理实例的单向通信，接收 Actor 消息时才借用本地执行内核和定位。Gate 直接借用自己的 OneWay 与 Locator。业务 RPC 的监听和连接由实例宿主独立管理。生成代码通过 Kind 公开单向路由，向实例 RPC 宿主登记服务方法。

```text
tx/
├── server/cmod_entity_host.go       # 实例级条件绑定与退出确认
└── modules/actor/
    ├── lifecycle/                  # 原生 Actor 按需创建与显式销毁
    ├── call/                       # 原生邮箱内执行与单次 Call 结果关联
    └── location/                   # Locator 首次绑定与正常退出后的条件清理
```

ActorRuntime 排空、必要写回和服务收尾成功后，宿主仅为声明了 EntityHost 的实例[确认正常退出](../internal/framework/drain.go)，失败时保留依赖。
旧 Slot/actorhost、激活控制和归属失效通知已删除；成员发现、发号、通用排水控制及 JetStream 保留。早期验证见 [N2 历史证据](acceptance/due-n2-capability-evidence.md)。

普通业务 RPC 仅保留 Tell 与 Call，生成方法通过注释标明模式。Call 的取消或超时只结束等待，不撤销已接纳业务，也不证明没有执行；结果契约见 [内部 Call](../modules/actor/call/call.go)。会话控制确认和可靠任务属于各自协议，不因业务接口收敛而删除。

节点投递与服务 Call 由接收适配交给同一 Actor。Tell/Call 使用不同入口，不承诺混发全序；存在业务依赖时等待前一次 Call 完成，不新增跨入口排序器。

接收准入包装只登记到 `next.Deliver` / `next.Call` 返回。如果实现入队或启动后台工作后返回，后续工作由接收队列或目标宿主管理排水，不由包装器自动追踪。长流的单向提交在读取循环内顺序调用，独立结果调用可并发；具体 SPI 不能被统一理解为串行业务执行。

客户端、内部 Call 与可靠任务分别通过原生 Route、生成 Client 和任务 Handler 接入；响应与确认由对应入口负责，不使用旧 Actor Delivery/Result 封套。

等待超时不能证明远端未执行；不自动重投。Handler 内同步等待会占用当前 Actor 处理，后台任务应由业务模块独立管理，完成后投递独立事件。框架不保证不同 Actor 产生的 Accepted 与完成通知的全局先后。

<a id="oneway-messaging"></a>
### 单向通信 · 从实例装配到投递

[GD5-D3c](IMPLEMENTATION_PLAN.md#gd5-d3c) 起，每个启用 OneWay 的实例独立取得 [GD4-D1](IMPLEMENTATION_PLAN.md#gd4-d1) 统一的通信参数，业务 Unary 仍管理自己的连接。[单向内核](../internal/transport/oneway/)由 Gate 和 Actor 接收入口共用。[GD4-D5](IMPLEMENTATION_PLAN.md#gd4-d5) 已移除旧 DRPC，部署时使用[同版制品及工具](adr/0004-cluster-communication.md#cutover)。成员记录的 `oneway` 字段公布 `oneway://` 单向端点，`endpoint` 仍供业务 Unary 使用。

~~~text
txgame/server/
└─ internal/config/model.go              项目按 OneWay 选择正文上限和每目标连接数
tx/
├─ server/cmod_oneway.go                 预检并按实例开放定向 Tell
├─ modules/cluster/resources.go          实例独占的配置与资源
├─ modules/gate/gate.go                  Gate 借用实例参数
├─ server/cmod_entity_host.go            绑定准入与退出交接
└─ internal/
   ├─ discovery/membership/              成员句柄、目录订阅与独立登记
   ├─ cluster/
   │  ├─ link/oneway.go                  按收发方向准备发送器和监听，管理通信资源归还
   │  ├─ link/peers.go                   从同一份快照更新路由和目标句柄
   │  ├─ node/router.go                  接收上行、Tell 和事件
   │  └─ gate/delivery.go                普通与确认型下行共用本地投递
   └─ transport/oneway/
      ├─ types.go                        下行寻址、事件和投递上限
      ├─ budget.go                       依发送方向检查最大合法整帧
      ├─ handshake.go                    协议版本、方向和目标实例核验
      ├─ frame.go                        命令、定长头和不透明正文
      ├─ server.go                       监听、握手、按连接顺序交接帧
      ├─ sender.go                       目录快照、目标句柄和槽额度
      ├─ routing.go                      稳定键与批量投递选槽
      ├─ generation.go                   单代拨号、断开监视与收尾
      └─ batch.go                        即时向量写入与缓冲归还
~~~

**[D2 发送内核](IMPLEMENTATION_PLAN.md#gd4-d2)已独立验证。** N1 指 Go net 按需建立一代连接，Static 指每个目标按槽分摊额度。初始四槽，每槽 256 帧、2 MiB。实例和地址不变时复用目标句柄。目录暂时失效只暂停新提交。

~~~text
Sender（本实例、一个方向）
  └─ Target（目标实例、地址）
      └─ 按稳定键选择槽 ── 额度不足 → 立即拒绝并归还
             │
             ├─ 旧代已退役 → 等最后一次写返回 → 归还旧批次和队列
             └─ 当前代     → 建连中排队或立即写 → 写完归还
                  两代共用槽额度，帧不跨代转交
~~~

**[D3 正式收发](IMPLEMENTATION_PLAN.md#gd4-d3)与 [D4 接收准入](IMPLEMENTATION_PLAN.md#gd4-d4)。** 发送器只确认本地接纳。下图中 Node 指单向通信方向中的 Actor 接收端。连接按读序交接。启动时[按实例的全部普通路由选择准入路径](../internal/actorruntime/router.go)，防止静态消息超越先到的手写消息。单个 Actor 始终由同一邮箱串行执行。

~~~text
目录选择目标实例 → 按键选槽 → 立即接纳或拒绝
                               └→ 冷槽异步建连并核验方向与目标
                                  ├─ 读者等待断开
                                  └─ 单写者立即发送，顺带合并已就绪帧
                                       ↓
Gate → Node    按 CID        上行 ─┐
Node → Node    按目标实体    Tell ─┴→ 分读头和正文 → 查已装配的路由 → 见下图
Gate → Node    同 CID        事件 ───→ 事件队列 → 已登记的事件入口
Node → Gate    按 CID 或 UID 单播 ─┐
               按 Gate 独立提交批量 ┴→ 完整客户端帧 → 本地接纳 → SID 回放或物理下发
~~~

~~~text
普通数据入口
  ├─ 全部静态，且无 PostRoute → 读者直接准入 ─────────┐
  └─ 存在手写路由或 PostRoute → 共用有序 Router      │
                                 ├─ 静态准入 ──────┤
                                 └─ 手写转交 Next ─┘
                                                  ↓
                                 查本代实体或玩家绑定 → 尝试入箱一次
                                   ├─ 成功 → 邮箱负责执行或清队、归还
                                   └─ 失败 → 入口负责反馈、归还
~~~

[生成入口](../../txgen/gen/templates/protocol.go.tmpl)在入箱前核验来源，复用装配时解析的共享方法。可信上行被拒绝时，用[预编码正文](../modules/actor/call/routes.go)和本次 Seq 向原 CID 尝试提交一次。冷建连、满载或退役都不等待远端，也不重投。内部 Tell 被拒绝只计数。项目 Handler 和业务错误回调留在邮箱内执行。

**分清三种顺序。** 同一发送实例、目标实例、方向、稳定键和连接代内，按成功提交顺序写出。T1 + I0 表示 Tell 只用目标实体选槽，无需把发送 Actor 身份带进上下文。Actor 按实际入箱顺序串行执行。SID 按下行实际接纳顺序编号。

~~~text
请求 Seq        1 → 2 → 3
回包携带的 Seq  3 → 1 → 2    第三条被立即拒绝，先前两条仍在执行
SID DownSeq     1 → 2 → 3    客户端按收到并处理的下行累计 Ack
~~~

同一目标、同一连接代内，同 CID 的事件和上行按成功提交顺序收帧。有事件订阅才建立事件队列。混合节点的事件与普通队列共用[分派循环](../internal/actorruntime/router.go)，纯静态节点的普通消息不经过该循环。事件与上行之间不承诺执行顺序。旧 CID 的迟到回复不改投，旧接入的 Ack 不能裁剪新接入的回放。普通批量不等待各 Gate 的匹配结果。需要确认时使用[业务 Unary](#instance-unary)。详见[线格式](adr/0004-cluster-communication.md#wire)与[连接代退役](adr/0004-cluster-communication.md#connection-lifetime)。

<a id="客户端协议与-gate-node"></a>
## 客户端协议与 Gate 服务

```text
workspace/
├── tx/
│   ├── protocol/           # [L0] CommandHash、不透明 SessionIdentity
│   └── modules/agent/      # [L2] 账号/恢复身份与 Origin 契约
└── txgame/
    └── server/gen/cmd/     # 活动示例生成 DTO 与描述表
```

命令标识是消息名的固定 32 位哈希，无需人工分配消息号或服务号段。txgen 生成完整描述表并检查本次输入碰撞。Gate 服务根据原生 Route、已认证 UID 和实体绑定转发，接收端按已装配的方法查本地 Actor 或显式玩家绑定。Gate 无需解析业务 BON 或从正文提取 RoomID。命令名不在 BON 正文重复传输。

<a id="login-sequence"></a>
### 签票、接入与业务初始化时序

txgame 的 Gate 复用原生连接和 Route，应用只增强账号控制与 SID 生命周期。图中 Gate 和本地 SID 邮箱同进程。Ready 等待本地接纳和内部角色准备成功。其后的大厅业务响应经邮箱下行。

```mermaid
sequenceDiagram
    participant C as 客户端
    participant L as Login 服务
    participant A as Gate 服务
    participant Q as Gate 内嵌邮箱
    participant G as Game node（Account / Role actor）
    C->>L: 认证、选服
    L-->>C: 已确认角色列表、账号接入票据、Gate 地址
    C->>A: Handshake(账号票据)
    A-->>C: AccountReady
    opt 客户端显式建角
        C->>A: CreateRole(name)
        A->>G: Account(验票所得目标账号).CreateRole
        G->>G: Account actor 分配或复用 RoleID，写 GDUser.PendingRoles
        G->>G: Role(RoleID).CompleteCreation，幂等创建 GDRole
        G->>G: 确认 GDUser.Roles，清除对应 Pending
        G-->>A: 已建角色编号
        A-->>C: AccountResult(roleID)，沿当前连接直回
    end
    C->>A: RoleLogin(roleID)，每次显式选择发送一次
    A->>G: Account(目标账号).SelectRole
    G-->>A: 已确认角色与出生服
    A->>A: 分配 SessionID，绑定身份，准备恢复凭据
    A->>Q: 校验 TicketOrder，接入 SID 并绑定 CID
    Q-->>A: 本地接入就绪
    A->>G: Role.Enter，绑定当前 Gate/CID 并确认角色准备
    G-->>A: 准备完成
    A-->>C: Ready(roleID、sessionID、recoveryCredential)
    C-)A: 常规上行
    A-)G: 静态路由按 UID 查已有 Role
    G-)A: Response / Push / 频道
    A->>Q: 下行委托写入 SID 邮箱
    Q-)A: 从当前 SID 邮箱读取下行
    A-)C: DownMsg
    C-)A: 已处理的下行 Ack
    A-)Q: 按当前 SID/CID 确认并裁剪邮箱
```

应用通过 `AccountAccess` 从验签后的账号建立控制请求处理器。账号请求直接在当前连接返回；只有成功选角才进入消息邮箱接入流程。新登录凭据随 Ready 返回，恢复使用原 SID 与 Gate 内嵌邮箱核验。接入失败区分本次拒绝、永久失效和未收到结果的传输错误。

txgame 的新登录与恢复均先建立本地 SID 接入，再由 Gate 向实际 Game 宿主同步执行内部 Role.Enter，更新 Gate/CID 绑定；成功后发 Ready。Role.Enter 不登记客户端 Route。账号阶段已完成显式建角，准备角色不隐式建角。

txgame 采用独占登录。非强制借号选择 `RejectExisting`；本人重新登录或经过应用授权的强制借号选择 `ReplaceExisting`，策略随票据签名。操作者账号仍在应用 Claims 中，不冒充目标角色的账号。框架不识别 GM，也不按协议划分双端广播。

```text
tx/modules/                         # 以下为 L2 接入与邮箱协作的关键职责导航
├── agent/
│   ├── types.go                    # AccountAccess、RoleSelection、IdentityResolver
│   └── websocket.go                # WebSocket Origin 校验；不创建监听器
└── msgq/
    ├── mailbox.go                  # Server：内存邮箱、序号和裁剪
    ├── session_done.go             # 本地逻辑邮箱结束信号；短断和换 CID 不触发
    ├── session.go                  # 包级 GoDoc、会话归属存储契约
    ├── client.go                   # 本地会话客户端与已有会话的控制路由
    ├── local_session.go            # 接纳本地会话，读取下行、确认与解绑
    ├── admission.go                # 角色准入、票据水位和撤销协调
    ├── admission_client.go         # 权威许可查询、按实例定向退出和离线条件清理
    ├── role_lifecycle.go           # 替换期间保留归属，正常关闭后条件释放
    └── session_redis.go            # 准入 CAS 与角色、会话归属存储
```

项目接入 SPI 见 [agent/types.go](../modules/agent/types.go)。Gate 通过本地客户端取得已接纳的单会话句柄，使用它读取、确认、续期、解绑或终止当前接入。[会话客户端](../modules/msgq/client.go) · [本地接入句柄](../modules/msgq/local_session.go)

`Server.SessionDone(sid)` 供 SID 资源所有者观察本地邮箱移除：同 SID 短断/换 CID 沿用同一信号，退出、过期、淘汰和 Stop 时关闭。信号不代表 Redis 清理成功或物理连接退出；正式 Gate 按 SID 生命周期清理订阅与绑定资格，关闭依赖前等待本地收尾。Role actor 的驻留不依赖此信号。

txgame 的 `services/gate/Network` 接入原生连接回调：控制 Route 处理账号、恢复、Ack 和退出，已就绪连接的普通帧交还 Gate 分派。每个接入持有本地邮箱句柄并启动下行读取；断链解除 CID，保留有效 SID，主动退出终止 SID。

账号握手先返回 AccountReady；RoleLogin 或恢复握手的接入结果为 Ready、HandshakeRejected 或 SessionEnded。它们由控制 Route 表达。拒绝响应不携带内部错误文本；Ready 前断开而没有明确控制响应时结果未知，客户端不据此自动重投。具体 Route 值由应用协议维护。

<a id="gate-command-delivery"></a>
### Gate 下行与完成边界

```text
发起服务实例                                      目标 Gate 实例
  普通回复或通知 → OneWay → 本地提交返回       → 匹配会话、投递
  绑定 / 订阅 / 在线查询 ┐
  显式确认的通知 ────────┴→ 实例客户端 → Unary 宿主 → 核对实例与准入
                             ↑                       ├─ 本地绑定与查询
                             └─ 操作结果或接纳回执 ←─┴─ SID 邮箱或原生连接
                                                             ↓
                                                  后续发送、回放和客户端 Ack
```

[批量确认](api-reference.md#gate-commands)只等待本次目标集合。Gate 进入 Hang 后退出新的广播和频道选择，本地同时封闭新命令。旧快照仍可能命中已退役目标，该错误不取消其他 Gate 的投递。Gate 等已进入的命令及派生清理任务退出再关闭 Link，实例宿主等待在途响应交付后才撤登记。普通投递由[单向通道](#oneway-messaging)独立提交，各 Gate 的结果分别结算。

<a id="gate-session-control"></a>
### 顶号与独占借号时序

```mermaid
sequenceDiagram
    participant C as 新客户端
    participant B as Gate B
    participant R as Redis 角色归属与准入记录
    participant A as Gate A
    C->>B: 账号票据、选角请求
    B->>R: 查询旧 owner、有效票据代际与 SID
    alt 策略拒绝占用
        B-->>C: 拒绝本次接入，旧 SID 保持有效
    else 授权替换
        B->>A: 借用定向 Unary 连接，精确终止旧 RoleID/SID
        A->>A: 关闭旧接入并结束旧邮箱
        A-->>B: 终止完成
        B->>R: 为当前 Gate 建立新归属与绑定
        B->>B: 本地接纳，等待 Role.Enter 成功
        B-->>C: Ready 返回新 SID
    end
```

此图描述旧 Gate 在线时的跨实例替换。旧进程崩溃、角色归属租约到期后，新票据可按准入记录的原值条件认领角色；旧 SID 的缓冲随旧进程结束。

[控制路由](../modules/msgq/admission_client.go)负责角色归属和目标服务资格，[实例客户端](../modules/rpc/client.go)负责端点、身份与连接。旧 Gate 进入排水后拒绝新的接管请求。已接纳的请求按以下顺序收尾。

```text
Gate A   停止新接入，联合登记保留 Draining
         → 等待已接纳的终止请求与 Unary 响应交付 → 交还角色和 SID → 撤销登记
Gate B   借用 A 的连接 → 等待本次调用返回 → 归还
         目录提前摘除 A 时停止新借用，已借用的调用结束后关闭旧连接
```

终止时若原 SID 已被替换，旧请求直接完成，不触碰新 SID。同 SID 换 CID 后，旧请求的迟到下行仍可进入原邮箱，旧 CID 的 Ack 无权裁剪。换成新 SID 后，旧响应和旧 Ack 均不得转入。调用超时或断开时，无法从调用结果判断对端是否已完成撤销。

签票不占位。较新票据被接纳后，较早票据不能首次接入或抢回；非强制拒绝不推进水位、不改变旧会话。`TicketOrder` 是应用签入票据的独立顺序字段，txgame 在 Login 签票时单独取 etcd 发号值；通用 SessionID 仍是不透明身份。首次接入受 `ExpiresAt` 限制，恢复受当前许可和原邮箱约束。逻辑退出清除当前 SID，但保留已接纳水位，不能随邮箱删除让旧票复活。

### SID 邮箱的核心收益与恢复边界

保留 SID 邮箱、客户端累计 Ack 和原 SID 短断回放。它们共同提供独立于物理连接的增量消息连续性，不只是省去一次登录：例如玩家从 5G 切换到 Wi-Fi 后，在原 SID 仍有效的前提下，客户端可以接续已处理的消息进度，减少每个功能单独查询状态、重建订阅和拉取快照的恢复代码。该能力由框架负责。

SID 邮箱与 WebSocket 发送缓冲是两层不同的缓冲。业务消息进入 SID 邮箱后获得下行序号；写入 WebSocket 成功只表示传输侧接纳，不表示客户端已经处理，也不触发邮箱裁剪。

```text
Gate 服务内嵌 SID 邮箱，保留未被客户端累计 Ack 确认的消息
    └─发送 → 当前 WebSocket 缓冲 → 网络 → 客户端完成按序处理
                                                   └─累计 Ack → 校验当前 SID/CID → 裁剪邮箱

旧连接失效 → 新 CID 恢复原 SID → 从有效 Ack 之后按序回放
```

新连接不能读取旧 WebSocket 缓冲。消息即使已经进入旧连接缓冲但未到客户端，仍可从 SID 邮箱重新发送；客户端已经处理而 Ack 尚未到达服务器时，消息仍可能被重复发送，客户端须按同一 SID 的下行序号去重。累计 Ack 表示已完成处理的连续进度，不能只因收到字节或最高序号就提前确认。

恢复保证受以下边界约束：

- 消息须已成功进入 SID 邮箱；进入邮箱前的发布失败或投递结果未知不由回放补救，也不据此重投业务请求。
- 原 Gate 实例仍持有有效 SID 和未确认积压。单 SID 的 1024 条／1 MiB 上限、实例预算及淘汰规则保持不变。
- 恢复须通过原会话授权，使用当前有效接入；旧 CID 的迟到 Ack 不得裁剪新接入的积压。跨 Gate 顶号产生新 SID，不继承旧邮箱。
- 客户端须保留与 Ack 对应的本地状态和处理序号。服务器已裁剪的消息不能靠回退 Ack 取回；客户端进程重启或本地状态丢失后，应重新登录并恢复业务状态。
- Gate 服务重启、SID 过期或结束、缓冲溢出及预算淘汰后，旧 SID 不再可恢复，客户端走新登录与业务快照、历史查询或订阅重建。

因此，业务恢复能力仍须存在，但普通短断不必总走完整状态重建。SID 回放不替代持久化、Procedure 或可靠任务，也不承诺业务请求恰好执行一次、Gate 崩溃后消息不丢失；已发送上行的执行结果未知时，仍由业务状态查询或既定幂等流程确认。

### 断线与恢复时序

```mermaid
sequenceDiagram
    participant C as 客户端
    participant A as Gate 服务
    participant Q as Gate 内嵌邮箱
    participant G as Game node / Role actor
    C-xA: 短断
    A->>Q: 解绑旧 CID，保留有效邮箱
    C->>A: 原地址、恢复凭据、最后 Ack
    alt 原 Gate 仍持有有效 SID
        A->>Q: 校验绑定并换用新 CID
        A->>G: Role.Enter 更新 Gate 与 CID
        G-->>A: 准备完成
        A-->>C: Ready（沿用客户端保存的 SID）
        Q-)A: 按序读取 Ack 之后的下行
        A-)C: DownMsg
    else Gate 已重启或 SID 已失效
        A-->>C: SessionEnded
        Note over C,A: 客户端重新登录、选角，恢复业务状态
    end
```

### 主动退出时序

```mermaid
sequenceDiagram
    participant C as 客户端
    participant A as Gate 服务
    participant Q as 归属 Gate 的邮箱
    alt 当前连接在线
        C->>A: Logout（空正文）
        A->>A: 关闭该连接上行准入
        A->>Q: 终止当前 SID/CID 的会话
        Q->>Q: 精确终止会话与邮箱
        Q-->>A: 终止完成
    else 客户端已断线
        C->>A: 新物理连接，首帧 Logout(角色恢复凭据)
        A->>A: 验票；只查既有 owner，不执行 Acquire
        A->>Q: TerminateLogicalSession(RoleID, SID)
        Q->>Q: 终止指定 SID，必要时确认旧接入关闭
        Q-->>A: 终止完成
    end
    Note over C,Q: 仅成功路径继续；超时或错误不是终止确认
    A-->>C: LoggedOut
    A-xC: 关闭物理连接
```


恢复时，Gate 将原 SID 绑定到新 CID，完成内部 `Role.Enter` 准备后才发送 Ready，随后继续交付邮箱内未确认的下行。txclient 不会因重连再次自动发起建角或进入角色请求。业务需要重新拉取状态时由应用显式发起，不能把结果未知的旧上行当作恢复任务重投。强制借号或本人顶号建立的是新 SID，Ready 后沿各自应用的新登录初始化流程执行。

离线退出只查询既有归属。`LoggedOut` 只能在精确 SID 终止成功后发送；通信错误或未收到该帧时结果未知。

Gate 内嵌邮箱关闭先封住 Init/Restore，撤销有效接入并等待精确关闭确认，之后按完整 owner 身份条件释放角色归属，并清理成功释放项的邮箱；释放失败项保留供重试。撤销未确认时返回错误并保留必要状态，沿现有有界关闭规则处理，不增加自动故障接管。低层 MsgQ 多 Session 能力独立保留，示例通过验票后的 `AuthResult.Admission` 选用独占策略。

| 值 | 权威位置与用途 |
| --- | --- |
| 请求 Seq | 客户端分配，原样关联请求与响应；不作为业务幂等键 |
| DownSeq | Gate SID 邮箱分配，标识该 Session 的下行顺序 |
| 客户端 Ack | 已处理的最大 DownSeq，经当前 SID/CID 校验后裁剪邮箱 |
| 内部 Call 关联标识 | 关联相应调用结果，不用于 SID 下行排序或裁剪 |

正式 Gate 不维护上行重投队列或按请求 Seq 去重的第二套执行器。回放信封保存独立 DownSeq 和完整原业务帧（含 Route/Seq）；不同服务实例的下行按实际进入 SID 邮箱的顺序编号，不承诺跨实体响应按上行发起顺序返回。

## Gate 内嵌邮箱与业务下行

每个有效 SID 在归属 Gate 的内存中维护独立的 DownSeq、累计 Ack 和未确认队列。Redis 保存短期会话绑定、角色归属和准入记录。新登录经独占裁决后在接入 Gate 建立新 SID；恢复要求原 Gate 仍持有原 SID，校验角色与最后 Ack 后绑定新 CID。Gate 完成本地接入后才发送 Ready。

```text
Game / PVP
  → Response / Push / 频道或组播 → Gate 下行委托 → 本地 SID 邮箱
  → 邮箱按 SID 编号并保留消息 → 本地接入句柄读取 → Gate 写客户端
  → 客户端处理后发送累计 Ack → Gate 校验当前 SID/CID 并裁剪已确认前缀
```

例如 SID 已确认到 18，客户端处理 19 后断线。若恢复握手仍携带 18，Gate 可重放 19，客户端按已成功消费的序号去重。新 CID 接入后，旧 CID 迟到的 Ack 无权裁剪这批消息。

[接入句柄](../modules/msgq/local_session.go)将 Ack 和本次接入的身份一起提交。[Server.Confirm](../modules/msgq/mailbox.go)在会话锁内再次核对连接，再调用 `confirmLocked`。客户端本地发送成功只证明确认已发出，实际裁剪需读取 Gate 的邮箱状态。

```go
func (session *localMailboxSession) Ack(ctx context.Context, ack int64) error {
	return session.mailbox.Confirm(ctx, ConfirmRequest{Header: session.header, Ack: ack})
}
```

`OpenMailboxStream` 返回进程内的会话句柄。每个接入独立读取本 SID 的下行。Gate 仅按客户端确认的水位裁剪队列，写入 socket 后断线的消息仍可能回放。恢复时从 Ack 之后继续，同一角色的新 SID 从空邮箱开始。旧 CID 迟到的确认不能裁剪新接入的积压。Gate 重启或 SID 被积压策略淘汰后，客户端重新登录并按项目协议恢复业务状态。

业务发送、用户定位与连接由 tx 的通信内核管理。Gate 委托在查找物理连接前将托管下行交给 SID 邮箱，无 SID 的集群单播及订阅拒绝，批量收件跳过且不回退 socket；Gate 本地登录控制响应独立直写当前连接。借用编码缓冲在入邮箱时复制，不能持有原缓冲的释放权。频道订阅随 SID 保留到会话结束，短断不退订；批量部分溢出仅结束受影响 SID，不重投健康会话。

普通断线仅解除 CID 绑定。新 CID 恢复时若旧句柄刚被移除，Gate 会复核接入记录。只有记录明确显示该旧 CID 已解绑，才按已完成解绑继续；记录仍显示在线时，恢复返回错误。在线退出由本地句柄精确终止当前接入；跨 Gate 顶号和离线退出按已有角色 owner 与指定 SID 调用 `TerminateLogicalSession`。原 Gate 撤销匹配接入后确认，新 Gate 才能继续顶号。结果未知时保留原有错误语义。

远端开邮箱、MailboxStream、Downlink 及 PublishBatchStream/Sender 已退役。当前远端仅保留已有会话撤销/检查的 SessionControlService；订阅、广播、频道和组播均经 Gate 到本地邮箱。旧容量和性能结果保留在日期化报告，不能直接代表当前方案。活动示例单 SID 上限为 1024 条 / 1 MiB，另有实例预算和回收水位。

## 可靠任务

```text
tx/
├── modules/taskqueue/                     # [L3] 项目可选的任务模组
│   ├── catalog.go                         # 三个模组、StreamOptions 和 ConsumerOptions
│   └── source.go                          # 连接、预部署资源核对、主消费与补漏协调
├── modules/tasks/                         # [L2] 应用可见的可靠任务契约
│   └── tasks.go
│       ├── Publisher.Publish              # 等待持久发布确认，不等待业务完成
│       └── Message / Handler              # UID、业务名、载荷与应用执行回调
└── internal/
    ├── taskqueue/                         # [L2] JetStream 消费适配
    │   ├── worker.go
    │   │   ├── Prepare                    # 静态校验，不领取任务
    │   │   ├── PreparedConsumer.Open      # 创建订阅，不发起拉取
    │   │   ├── Worker.Start               # 公布后启动迭代器，首次 Next 才领取
    │   │   ├── Processor.Process          # 执行业务、续期、转存死信及确认源任务
    │   │   └── Worker.WaitQuiesced        # 等待消费循环和本地 Handler 退出
    │   └── recovery.go
    │       └── Recovery.Process           # 耗尽通知：转死信、删源残留、确认通知
    └── framework/cmod_input.go            # [L3] 统一调度主动输入
```

项目在模组清单中登记 [`taskqueue.Catalog()`](../modules/taskqueue/catalog.go)。下图展示 txgame 启用消费时的两条依赖路径。两端共用预部署的流，各自持有连接。宿主只调度模组生命周期，队列适配器负责确认和补漏，应用决定如何执行业务。具体声明见[任务模组接入](api-reference.md#task-cmods)。

```text
task-demo  → TaskPublisher → TaskStream（发布端连接）┐
                                                     ├─ JetStream 源流
Game       → TaskConsumer  → TaskStream（消费端连接）┘
                  └─→ Game.handleTask → Role.StorageProbe
```

```text
业务发布 → JetStream 持久确认
  → durable 消费 → 调用应用 Handler（可按需发起 Actor Call）
      ├─ 成功返回                 → 尝试 ACK 源任务
      ├─ 永久拒绝 ErrRejected     → 死信发布获确认后才尝试 ACK 源任务
      └─ 其他错误、超时或转存失败 → 不发 ACK，按队列策略处理
```

发布超时或连接错误可能发生在持久写入之后，不能据此推断任务未发布。`Publisher` 不自动按业务身份去重；业务主动重发和消费重投都需要幂等约束。

同实例任务也经过 JetStream。[源任务 ACK](../internal/taskqueue/worker.go) 可能来自业务成功，也可能来自永久拒绝后的死信转存。ACK 本身不能证明业务成功或 Fusion 已写回 MongoDB。业务幂等、补偿与跨记录一致性由应用定义。队列不自动创建或修改生产共享流。

**现行排水边界。** [Worker](../internal/taskqueue/worker.go) 在启动本地 Handler 前登记工作。处理超时后结束续期，不再根据迟到结果确认任务。消费循环排空 SDK 缓冲并退出后才能封闭工作登记并等待本地 Handler 实际退出，包括停领时已经进入 SDK 缓冲的消息。超时可以重试等待，不能由此推断远端执行已取消。参见[真实队列接入](../tests/assembly_tasks_test.go)和[受控时序验证](../internal/taskqueue/worker_test.go)。

有限 MaxDeliver 需要预配置独立通知流与恢复 durable。恢复按“读源任务→持久转死信→删源残留→确认通知”推进，通知流不可写仍可能漏捕获。资源部署、磁盘同步、副本与故障域见 [JetStream 部署](deployment/jetstream-tasks.md)。

## 数据元数据与变更追踪

```text
workspace/
├── tx/
│   ├── meta/                             # [L0] 类型、字段与存储描述
│   │   ├── types.go                      # TypeSpec / TypeRef：生成元数据契约
│   │   └── registry.go
│   │       ├── TypeRegistry              # 框架与生成代码使用的只读接口
│   │       └── Registry
│   │           ├── RegisterType / Freeze # 复制登记 / 关闭登记入口
│   │           └── Lookup / TypeSpecs    # 返回独立的描述副本
│   ├── change/                           # [L0] 变更路径、同步访问与文档构建
│   │   ├── path.go                       # Path：根相对结构化路径
│   │   ├── source.go                     # Source / Visitor：同步枚举变更
│   │   ├── codec.go
│   │   │   ├── BuildDocument             # 读取最终值并构建后端无关文档
│   │   │   └── DocumentBuilder.Document  # 返回共享 map 的视图，不是深复制快照
│   │   └── undo.go                       # 受控修改的撤销契约
│   └── storage/changes.go                # 消费变更输出的公共写入入口
├── txgame/server/gen/data/                # txgame 的生成 GD / Store
└── txgame/server/gen/data/                # 活动示例生成 GD / Store
```

```text
生成输入 GD + 注解 → txgen → GD、Store、TypeSpec
业务读取 GD / 通过 Store 修改
  → FieldID 与根相对路径标脏 → Visit / Document 输出变更
  → Writer 应用变更 → 成功才清除本轮标记
```

`meta.Registry` 登记时复制描述，`Lookup` 和 `TypeSpecs` 返回独立副本；`Freeze` 只关闭登记，不影响查询。只读 `TypeRegistry` 的使用者仍应把元数据视为描述，而不是运行时业务状态。

GD 是数据，Store 引用同一数据并保存追踪状态。FieldID 是生成的稳定字段身份；协议名、JSON 名、BSON 名各有用途，不能混作数据库路径。共享子对象可能有多个根路径，StoreView 必须保持根相对追踪。

Set 写入零值，Replace 整体替换复杂值，Delete 删除路径/元素，Clear 清空容器。高频使用 Store setter；低频 BeginChange/SaveChange 采用快照差分。同一变更周期不混用两种追踪方式。事务 Undo 只覆盖受控 Store 修改，不能回滚任意公开字段赋值。

同步 Visit 可读取当前值。`BuildDocument` 不深复制 `ValueResolver` 返回的字段值；`DocumentBuilder.Document` 连顶层 map 也与构建器共享，不能作为独立快照使用。跨 goroutine、异步写回与消息发送必须捕获独立值或明确转移所有权。完整内部算法、路径/集合/深度约束见 [数据内核](data-kernel.md)。

## 存储接口与 Redis、Mongo、Fusion

```text
tx/
├── runtime/                            # [L3] 应用使用当前服务已声明的能力
│   ├── access.go                       # Reader / Writer：取得能力，不创建连接
│   ├── persist.go                      # Create / Save / Remove：按事务及对象所有权分流
│   └── mongo.go                        # 原生句柄入口，调用者管理操作和游标
└── storage/                            # 根包 [L0]：后端无关契约
    ├── adapter.go                      # RecordKey：记录身份与存储路由键
    ├── changes.go
    │   ├── DocumentLoader / ChangeApplier # 文档读取与规范化变更应用
    │   ├── Create / Save               # 显式 Writer，全字段 Upsert / 增量更新
    │   └── DocumentBackfiller           # 仅记录不存在时写入
    ├── version.go                      # 版本基线与条件文档替换
    ├── config/                         # 后端配置，不读取应用 YAML
    ├── route_table.go                  # 按路由键选择存储目标
    ├── redis/                          # [L1] Redis JSON 文档、Lua patch 与条件写
    ├── mongo/                          # [L1] Mongo BSON 文档、版本写与原生句柄
    ├── runtime/                        # [L2] 实例存储资源装配，区别于顶层 runtime/
    │   ├── runtime.go
    │   │   └── Runtime
    │   │       ├── StartRedis / StartMongo / StartFusion # 建立连接与组合策略
    │   │       ├── ChangeWriter         # 按元数据选后端并检查健康状态
    │   │       └── CloseRedis / CloseMongo # 由宿主在依赖工作退出后关闭连接
    │   └── workers.go                  # 启动 Fusion 后台工作，按索引模式收尾发布器
    ├── fusion/                         # [L2] 热写与异步 Mongo 回写
    │   ├── strategy.go                 # Strategy：热写、读取与回源
    │   ├── create.go / delete.go        # 条件创建与同步删除路径
    │   ├── dispatcher.go               # DelayTaskDispatcher：本地合并、持久发布与发布排水
    │   ├── queue.go                    # TaskQueue：记录身份转换为延迟任务
    │   ├── scheduler.go                # Scheduler：领取任务、消费与重试
    │   └── handler.go                  # StorageTaskHandler：回写、删除意图及修订校验
    └── task/                           # 延迟任务契约及 Redis 实现，不是业务 Sched
```

生成的 `FindGD*(ctx, ...)` 从类型元数据选 Redis/Mongo/Fusion，普通业务不手选 Reader；显式 Load/Reader 用于基础设施或独占路径。RecordKey 保存完整记录身份，不等同于 Actor ID 或事务 Lockey。

| 路径 | 数据权威与成功边界 |
| --- | --- |
| Redis | JSON 文档与原子 patch，具名 backend 由云 Redis/自身集群分片 |
| Mongo | BSON 文档、索引和条件写；成功为该次驱动写入完成 |
| Fusion 保存 | 索引式以数据 Redis 确认变更、修订和 Dirty Index 为准。无索引模式依赖本地延迟发布登记 |
| Procedure/WriteBack | 内存提交 + 待写登记；随后才经过所选存储路径 |

应用 `txruntime.Create/Save/Remove` 与底层 `storage.Create/Save` 不是两套可互换的业务入口：前者按执行上下文和共享对象约束选择路径，后者只操作显式传入的 Store/Writer，不建立 Procedure、缓存或记录锁。

<a id="storage-overview"></a>
### 写入路径与完成边界

```text
应用 GD 写入口
  ├─ 同步 Fusion 根 → Procedure 内 Find + Store / 条件 Create
  │                   → 数据 Redis 确认变更、修订和 Dirty Index
  │                      ├─ 调用方取得提交结果
  │                      └─ 后台经 Save 调度，回写 MongoDB 并按修订条件清脏
  ├─ 显式共享缓存根 → Procedure 内预留 → 内存提交 → WriteBack
  └─ 独立对象 → 事务外直接 Create / Save / Remove → Writer
```

同步根和共享缓存根都禁止直接 Save。同步根的物理删除限维护期按记录身份执行。独立对象直接 Create 是全字段 Upsert，需要“存在则拒绝”时使用条件创建。

Redis 不再做应用手工分片；具名 route 选择一个 backend。[部署要求](#redis-代理与集群能力)集中说明跨槽 MGET、同槽 Lua 和主节点读写要求；云代理能力需要部署验证，不以 Pipeline 自动等价跨槽原子操作。Mongo 的路由键选择明确数据库目标，不隐式跨分片扫描。

未启用 Dirty 索引的独立宿主沿用以下路径。

```text
Fusion 保存 → Redis 热写 → 本地延迟发布登记 → 返回
  → 后台持久发布记录定位任务
  → 延迟任务取得记录 → 写 Mongo → 确认修订/安排热数据保留
  → 新写入或失败：保持待处理，按既有策略重试
```

该模式的 `DrainDelayTaskDispatcher` / `DelayTaskDispatcher.Drain` 只确认本地待发任务已经发布到延迟队列，不等待消费者将全部记录写入 Mongo。调用前由宿主排空产生新登记的业务和 WriteBack。发布失败保留未确认 pending，可再次等待，不能将等待超时当作后台工作已经退出。

Fusion 延迟任务是热数据落库机制，不是应用 Sched 定时任务。`delaySaveTime` 为 Mongo 回写延迟，`delayDelTime` 为确认回写后的热数据保留时间，dirtyTTL 为未确认数据保护。保存或清理失败不能先清脏标记；异常退出可能丢失尚未持久发布的本地任务登记，不能宣称跨存储 ACID。

txgame 默认选择 [ST4 同步 Procedure](api-reference.md#fusion-procedure)，接入 [ST2 同槽提交](api-reference.md#fusion-hot-commit)和 [ST3 索引回写](api-reference.md#fusion-indexed)。同一数据集的所有写者和消费者必须按同一方案切换。

```text
Call / Submit → Process → 生成 Find → 校验服务权限和业务域 → 本机 Lockey
    ├─ 首次命中 → 核对主文档、固定子键及修订 → 绑定 undo
    ├─ 热读未命中 → 取记录锁复查 → 仍缺失时核对 Dirty、回源并按需回填
    │              └─ 确认存在 → 解锁后成对重读正文和修订 → 绑定 undo
    └─ 同一根或子过程再次读取 → 复用本轮 GD
根提交（仍持锁）
    ├─ 无变更 → 跳过提交脚本
    ├─ 新建单根 → 记录锁内检查 Mongo → 条件创建并登记 Dirty
    └─ 更新已有根 → 汇集本次变更 → 一次同槽脚本
释放本机锁 → 按结果执行回调 → OnFinish → 结束本轮使用期
```

[固定子键](api-reference.md#fusion-fixed-subkeys)让业务清空和热数据丢失可以区分。创建与全字段回填保留 `omitempty`，没有字段的子文档在 Redis 中存为 `{}`。缺少声明的子键时，整根读取、提交和回写均失败。只查名称的投影仍可跳过背包。

[物理删除](api-reference.md#fusion-delete)只供隔离后的维护使用，独立于正常业务事务。删除和回写复用同一记录锁、Save 及补漏流程。

```text
按 ID 隔离与备份 → 记录锁 → Lua 登记删除标记与 Dirty → 同步删除 Mongo
                               │                         │
                               │              确认已删或不存在 → Lua 验锁、验标记、清理
                               ↓
                  未完成 → Save 提示或 Dirty 补漏 → 锁内重读当前状态
                                                ├─ 待删 → 续做删除
                                                ├─ 新脏根 → 正常回写
                                                └─ 无 Dirty → 跳过
```

首次 Mongo 插入可能在旧租约失效后才到达，删除完成后也可能重新出现冷记录。出现失锁或应答未知时维持隔离，人工核对后才开放重建。参见[删除决策](adr/0001-fusion-storage.md#deletion)。

下图是存储层的更新步骤。明确拒绝后，根 Procedure 还会用 undo 恢复本轮修改。结果未知时只释放本地使用权，跳过业务成功与回滚回调。

```text
每根热读 → 同次取得文档和修订 → 在本次操作内修改
    ↓
核对域名、路由身份、数据后端和槽 → Lua 检查所有根并计算补丁
    ├─ 条件不符 → 首写前拒绝，保留标脏
    └─ 条件通过 → 写正文、修订、脏期限和共享 Dirty 索引
         ├─ 确认 → 清除本次标脏，返回首次登记的任务
         └─ 结果未知 → 保留标脏，核对存储，禁止盲目重投
```

```text
首次变脏 → 本地限量合并 → 正常发布 ──────────┐
超期未清 → 分槽读取 Dirty → 只补 Save 缺项 ─┴→ 同一 Save 队列

Save 共享游标分段 → 按空闲执行位领取当前桶的到期任务 → 按任务标识读取 DueAt
    ├─ 缺载荷 → 报告任务键，保留排期和尝试次数，等待补漏
    └─ 有载荷 → 签发租约 → 从标识恢复任务身份，解析 DueAt

按有效租约回写 → 锁定记录 → 读 Mongo 版本 → 读 Dirty 快照和修订
    ├─ 已清脏 → 结束迟到任务
    ├─ 整组热键消失且首次应回写时间已过一个 dirtyTTL
    │    └─ 记录错误 → 同槽复查记录锁、原排期及整组缺失 → 移除本条 Dirty → 结算 Save
    ├─ 部分缺键、期限未到即丢失、失锁或 Mongo 版本冲突 → 保留异常，失败退避
    └─ Mongo 条件写成功 → 同槽核对锁令牌、修订和整组文档
         ├─ 缺键 → 保留 Dirty 与原期限，隔离核查
         ├─ 修订变化 → 保留 Dirty，登记下一次回写
         └─ 一致 → 按需缩短 TTL，移除 Dirty → 完成租约

索引模式下处理失败 → Retry 校验 Save 租约
    ├─ 令牌有效 → 按尝试次数退避
    └─ 令牌已更换或移除 → 报告失败和失租，保留新排期或已完成状态
```

Dirty 按数据键所在槽登记，Save 按任务身份分桶。两者共用 [Slot 标签表](../internal/redisslot/slot.go)，各有独立游标。Save 取逻辑桶对应的等分区间起始槽，桶内六个键同槽执行 Lua。Game 只按桶号领取区段，物理分片由 Redis 路由。详见[布局及切换约束](adr/0001-fusion-storage.md#save-cutover)。

[常驻调度器](api-reference.md#fusion-save-polling)按实例限制在途任务。每个执行位从处理到结算始终由同一条任务占用，释放一个即可再领取一个。单桶达到累计配额后轮转，空闲时只检查一个区段。游标不承担租约和完成确认。手动单轮验收继续使用 `RunOnce`。

每个脏根在索引内只保留记录身份和首次应写回时间。[发布器](../storage/fusion/dispatcher.go)处理短暂断连。只有已确认 Dirty 的提示可在满额、超窗或排水遗留时放弃本地登记。遗漏由[消费者](../storage/fusion/indexed.go)独立扫描恢复。退出仍须等待在途调用结束。

Save 直接复用[幂等键中的任务身份](api-reference.md#fusion-save-payload)。登记时只传一次 Unix 毫秒值，写入载荷和首次排期。之后有序集合独立管理重试、租约到期和后续登记，退避不改写原始到期时间。领取时用 UTC 表示该毫秒对应的时刻。跨地区部署遵循[节点时间约定](#node-time)。

[领取和补漏](api-reference.md#fusion-save-recovery)分开执行。某条任务缺载荷时，调度器仍结算同页健康任务并报告缺失项。领取有数量上限，整页缺失时不会再向后找。已有排期或租约时，Dirty 补漏只用 `HSETNX` 补回缺失的 Save 载荷。排期、租约、后续登记和失败退避仍由 Save 管理。补回任务后，回写者重新读取最新 GD。键布局、发现成本和迁移限制见 [ADR 0001](adr/0001-fusion-storage.md#layout)。

共享索引没有整体过期时间。只有后台 Save 消费者执行[过期异常回收](api-reference.md#fusion-expired-dirty)，不会把空文档写入 Mongo。冷读不能清理 Dirty。异常成员移除后再次加载会看到 Mongo 最后确认的版本，未确认的变更可能已经丢失。删除意图仍由物理删除流程负责。

Mongo 原生高级查询返回官方 Database/Collection，复用已连接路由；取得句柄后的游标、错误和关闭由应用管理，不自动纳入 Procedure/EntityCache。不能原生修改正在受管的同一实体。条件版本 API 只保护单文档替换，不能实现多文档事务。详细接口与后端状态见 [存储参考](api-reference.md#redis-存储模型)。

## 共享实体与独占实体

```text
workspace/
├── tx/
│   ├── modules/entitycache/             # [L2] 唯一实体、共享加载与使用期
│   │   ├── cache.go
│   │   │   └── Cache.Use               # 使用期间防回收，不替代记录锁
│   │   ├── scope.go
│   │   │   └── Cache.Find              # 将使用权绑定到操作范围或事务
│   │   ├── runtime.go
│   │   │   ├── Descriptor              # 生成根的能力检查、加载、Store 与深复制
│   │   │   └── Runtime
│   │   │       ├── Start               # 绑定宿主 Tasks，启动维护并接入关闭
│   │   │       ├── Find                # 有效 Procedure 中登记对象、锁及写回预留
│   │   │       └── Snapshot            # 加载或命中后，在记录锁内深复制
│   │   ├── load.go                     # 同键共享加载、查询独立取消
│   │   ├── create.go                   # 创建占位、提交发布与回滚撤销
│   │   └── remove.go                   # 删除预留、可见性与持久化完成释放
│   └── runtime/
│       └── entity.go                   # [L3] EntityCache：取得受限 Access
└── txgame/
    └── server/gen/data/                 # 生成查询、事务访问与 Clone，不手改
```

事务或缓存访问辅助由生成器按声明输出，无需逐 GD 手工登记。

`data.entityCache` 是生成期选项；缓存启用时持久根须声明事务能力，少数独占根用 `@noEntityCache` 排除。txgame 默认关闭跨请求缓存，按 `domain` 声明事务私有根。下图仅说明独立启用缓存和显式独占数据的场景。

```text
共享读取 → SnapshotGD(ctx,id)
  → 使用权 → 同一记录锁 → 深复制 → 释放 → 独立只读结果

共享修改 → 有效 Procedure → FindGD(tx.Context(),id)
  → 唯一对象 + 使用权 + 锁/Undo/写回预留
  → Store 修改 → 提交或回滚 → 释放锁与使用权

应用独占数据 → 所有者加载唯一 GD
  → 串行修改/保存 → 排水最终保存 → 成功后释放
```

使用权只防回收，字段并发安全由 Procedure 记录锁保障；不增加另一套业务锁，也不自动给每个 Handler 开事务。无事务取得共享可变对象会失败；普通 Snapshot 包含已提交未写回状态，单记录一致但不保证跨记录同一时刻。

Go 公开字段不能防止非法保存裸指针。共享 GD、子对象、map/slice 不得带出事务继续读写；响应必须复制。独占数据由应用保证唯一所有权，不能同时保留另一份可写 EntityCache 对象。

EntityCache 是应用 Runtime 组件，不是独立 CMod，也不是分布式缓存。Otter 选择软容量候选；使用中、创建中或待写对象不为满足容量而丢弃。Actor 卸载不意味着缓存淘汰。

同键冷加载共享宿主任务，各查询只取消自己的等待。加载使用独立期限与存储能力，不继承请求事务或实体使用期；加载实际退出前保留占位与工作登记，关闭时先等工作再释放存储。正式宿主在发布能力前 Start，独立装配同样显式绑定 Tasks，详见 [GD 访问契约](runtime-access.md#统一-gd-实体访问)。

### 观察与管理

```text
tx/
└── modules/entitycache/                 # [L2] 观察与回收边界
    ├── access.go
    │   └── Access                      # 业务视图，不提供生命周期或写回预留
    │       ├── Find / Snapshot          # 生成查询的受管对象/独立快照入口
    │       ├── Stats / List             # 规模与有界元数据，不读取业务字段
    │       └── SnapshotCached / TryRelease # 只操作指定驻留代次，不加载存储
    ├── management.go
    │   ├── EntryRef                    # 引用驻留代次，不持有对象使用权
    │   └── Runtime
    │       ├── DrainManagement         # 关闭快照/回收准入并等待，保留元数据观察
    │       └── CloseManagement         # 关闭全部管理入口并等待实际退出
    └── release.go                      # 自动回收候选、安全检查与延迟重试
```

调用入口是 `txruntime.EntityCache(ctx)`。

| API | 行为 |
| --- | --- |
| Stats | 框架条目和回收元数据，不读业务字段或估算内存 |
| List | 有界类型筛选、返回 EntryRef，不承诺稳定分页 |
| SnapshotCached | 只命中缓存，在记录锁内深复制，不加载或刷新热度 |
| TryRelease | 尝试安全回收，不刷盘、不删除记录、不卸载 Actor |

EntryRef 绑定驻留代次，旧引用不能作用于重新加载的对象。管理快照/回收在 Procedure 外执行；排水关闭新管理操作并等待已接纳操作实际结束，不能抢先释放正在复制的对象。详见 [管理 API](entity-cache-management.md)。

## Procedure、Lockey 与 WriteBack

```text
tx/
├── runtime/
│   └── procedure.go                    # [L3] 应用 Call/Submit，连接服务执行能力
├── modules/
│   ├── txn/                            # [L2] 本机事务与已接纳工作
│   │   ├── runtime.go
│   │   │   ├── Executor                # 应用只取得 Call/Submit
│   │   │   ├── Runtime.Call / Drain    # 根工作登记、执行与关闭等待
│   │   │   └── CommitParticipant       # 分批预留、持锁提交、失败撤销的 SPI
│   │   ├── txn.go
│   │   │   ├── Procedure               # Locks 预声明、Process 业务执行
│   │   │   ├── Tx.Call / Do            # 同一根事务的子过程与 savepoint
│   │   │   ├── Tx.CallAfterCommit      # 根解锁后同步执行独立后续过程
│   │   │   └── run                     # 提交/回滚、解锁、回调与使用权清理
│   │   ├── access.go
│   │   │   └── Tx.Enlist / OnFinish    # 对象登记与根工作结束时释放使用权
│   │   ├── find.go                     # txn.Find 按本轮根事务复用完整 GD
│   │   ├── submit.go
│   │   │   ├── Runtime.Submit          # 独立期限、有界排队与执行额度
│   │   │   └── Future.Await / Done     # 观察实际完成，不撤销已接纳任务
│   │   ├── lockey.go / lock_table.go / wait_graph.go # 锁身份、持有与死锁检测
│   │   └── create.go / remove.go       # 创建/删除预留及提交、回滚协作
│   └── writeback/                      # [L2] 持有写回预留、脏根与持久化状态
│       ├── manager.go
│       │   ├── Runtime                 # 宿主持有的写回 SPI，不管理业务对象生命周期
│       │   └── Manager
│       │       ├── Prepare             # 对象身份校验与待写容量预留
│       │       ├── Start / Run         # 宿主 Tasks 驱动周期刷写
│       │       ├── Flush               # 刷写本次 pending 快照，保留失败项
│       │       ├── Shutdown            # 最终刷空，不关闭准入、任务或连接
│       │       └── TryRelease          # 干净且无预留时释放写回身份，不替代缓存回收
│       └── create.go / remove.go       # 首次条件创建、删除及缓存预留协作
├── server/
│   └── cmod_procedure.go               # [L3] Procedure 能力声明与装配门面
└── internal/framework/
    └── procedure.go                    # [L3] Runtime 装配、绑定参与者与关闭
```

Lockey 表示本机互斥身份，不依赖 GD 已加载。同步写入还要核对一致性域、后端及 Redis 槽。生成输入集中声明 `LockType` 枚举，GD 使用 `@transaction` 的 lock 注解引用名称；枚举值越大越先获取，同类别整数 ID 数值排序。多个 GD 可共享一个 RoleLock，但对象与写回登记仍独立。

以下以显式共享缓存和 WriteBack 为例。同步提交顺序见[存储接口](#存储接口与-redismongofusion)。

```text
txruntime.Call(ctx,p)
  → p.Locks：预声明已知 Lockey → 排序取得锁
  → p.Process(tx)：FindGD(tx.Context(),id) / db.Create / db.Remove
      → 未知键动态补锁 → Store 修改 / 子 tx.Call
  → 成功：登记 WriteBack、发布创建/隐藏删除
  → 失败：Undo、撤销占位与子过程回调
  → 解锁 → 同步后续 Procedure → 释放使用权 → Call 返回
```

生成查询经 `Tx.Enlist` 登记对象时，先取得对应锁，再通过 `CommitParticipant.Prepare` 预留该对象的写回资源，然后才允许受控修改。同一根事务可以多次预留；不是在业务开始前一次性预留全部对象。根提交时，各预留只处理自身负责的待写对象并释放其余额度；创建、删除使用各自的预留和提交前校验。SPI 见 [提交参与者](../modules/txn/runtime.go)、[创建预留](../modules/txn/create.go)与[删除预留](../modules/txn/remove.go)。

框架的 [txn.Find](procedure-locks.md#st1-根事务内的-gd-访问) 在本轮根事务内复用完整 GD，先取得本机锁再加载，按类型和完整记录键登记。它与跨请求的 EntityCache 分开，内置 WriteBack 拒绝延迟持有事务私有对象。txgame 同步根由生成查询调用 `txn.FindFusion`，换 Game 后从存储重新加载。验证见 [ST6](IMPLEMENTATION_PLAN.md#st6-local)。

动态补锁保留等待图死锁检测，根事务作为受害者时完整回滚。标准调用最多重试一次，重试重新加载事务私有对象。不可回滚副作用放在提交后处理。嵌套根事务被拒绝，子 Procedure 使用同一 Tx/savepoint。具体锁实现见 [精确锁注册表](lock-registry.md)。

| 调用 | 事务与等待边界 |
| --- | --- |
| `txruntime.Call(ctx,p)` | 同步根事务，等待提交后续过程结束 |
| `tx.Call(child)` | 当前根内子事务/savepoint，锁持有至根结束 |
| `tx.CallAfterCommit(next)` | 根提交解锁后按登记顺序执行独立根事务，外层仍同步等待 |
| `txruntime.Submit(ctx,p)` | 独立异步根事务，返回 Future；不是投递 Actor 邮箱 |

Submit 默认 64 个执行、8192 个总接纳，期限从接纳开始计算，包含排队。队列有界、满额立即拒绝；FIFO 出队不保证并发完成顺序。接纳后使用独立操作 ctx，不继承 Handler 结束取消，不携带请求资源；业务把所需身份放入 Procedure 字段。Await 取消只结束等待，不能取消已接受任务。详见 [同步调用](procedure-calls.md) 与 [Submit](procedure-submit.md)。

### 创建、删除与持久化

```text
db.Create(tx.Context(), 新GD)
  → 记录锁、唯一缓存占位、WriteBack 容量预留
  → 本事务可见；其他调用不能取得半创建对象
  → 回滚撤销占位 / 提交发布原对象并保留首次写入意图

WriteBack
  → 同一记录锁 → 持久化首次创建/更新/删除
  → 成功：清待写状态
  → 失败：保留对象与 pending → Flush / 排水重试
```

首次写入采用条件创建，不可在结果未知后用 Upsert 覆盖已有记录。删除失败不重新暴露旧对象，需协调在途写回防止旧任务复活数据。受管根不能自行 Save 绕过事务。独立存储根按各自契约保存。

显式启用的 WriteBack 将内存提交落到所选 Writer。周期刷写按待写快照分批，每批最多 32 根，写完再等下一批，不追赶积压的定时信号。手动 Flush 和 Shutdown 保留完整排水与失败登记。Writer 为 Fusion 时还有 Redis→Mongo 延迟阶段，Writer 为 Mongo 时直接写 Mongo。它不是 World 邮箱保存的另一层，也不是进程崩溃 WAL。内存提交不能证明存储完成，跨记录不提供数据库原子提交。

[宿主](../internal/framework/shutdown.go)按依赖顺序协调写回。下图只列正常关闭中与数据收尾有关的步骤。

```text
关闭业务入口，等待已开工的业务与服务后台任务
  → Procedure.Drain 关闭新根准入，等待已接纳事务及 Submit
  → 服务 Flush 完成独占数据的必要写入
  → 按装配执行 WriteBack 收尾，再等待 Fusion 发布器收尾
  → 停止并等待存储后台任务实际退出
  → 关闭存储连接
```

[WriteBack](../modules/writeback/manager.go) 先排空待写记录，单次 Flush 可能遗漏并发新增的 pending。Shutdown 成功只达到所选 Writer 的完成边界。失败保留待写对象及依赖，沿用宿主有限重试。取消或超时不能证明底层 I/O 已退出。

[Fusion 发布器](../storage/fusion/dispatcher.go)在启用 Dirty Index 时先等在途发布退出，再限时尝试剩余提示。未发布的提示由 Recovery 根据 Dirty Index 补任务。无索引时，本地待发任务必须全部发布到延迟队列才能完成排水。两种模式都不等待全部数据写回 MongoDB。完整顺序见[正常退出](#exit-proof)。

<a id="exit-proof"></a>
## 排水、正常退出与故障

```text
tx/
├── internal/framework/shutdown.go   # [L3] 进程级排水、最终写回和依赖关闭
├── server/cmod_actor_runtime.go    # [L3] 封闭准入并等待已接纳执行退出
├── server/cmod_entity_host.go      # [L3] 正常退出确认
├── server/cmod_oneway.go           # [L3] 单向通信状态与资源释放
├── lifecycle/                      # 准入、任务计数和取消等待
└── modules/control/                # 状态查询与排水控制
```

```text
旧宿主正常关闭
  → 关闭外部准入，等已领取的任务回调
  → 封闭 Actor 准入，等已开工工作、服务任务及 ActorRuntime 全部退出
  → 等业务 RPC 响应交付 → 排空 Procedure 和 Submit
  → 各服务 Flush → CMod 最终写回
  → 逐实体宿主按 NID 记录正常退出，失败保留全部登记与已完成进度
  → 全部确认后统一撤销进程租约及本代业务登记 → Drained → Stop 释放剩余资源

后续调用查到旧绑定
  ├── 无有效成员名单  → 不能据此清理
  ├── 仍有原 NID      → 按原宿主的访问条件处理
  └── 确认原 NID 缺席 → 查询该 NID 的正常退出记录
                         ├── 缺失或查询失败 → 禁止接管
                         └── 已确认 → 按旧 NID 条件清理
```

[宿主](../internal/framework/drain.go)协调退出记录与撤租，[权威定位流程](../modules/actor/location/location.go)在后续调用时读取。条件清理只移除仍指向旧 NID 的绑定。能否建立新归属由调用入口决定，例如查询已有房间不会自动重建房间。

停服允许丢弃尚未开始的普通 Tell；已开始 Handler、Procedure 和待写数据必须完成。独立节点排水不承诺整个跨节点调用链成功；可靠任务仍依赖业务幂等与 JetStream，不增加普通请求重投。

总期限到达不证明原 Hook 已退出。未完成阶段保留数据、任务和存储依赖；写回有限重试，最终具体错误传回入口并非零退出。ActorRuntime 排空、最终写回与服务收尾成功前不登记正常退出确认。

**[Control 的 Drained](../modules/control/lifecycle.go) 确认全部实例完成业务交接。** Gate 在交还角色前按原 SID、CID 和实例条件退役邮箱与准入许可。控制口独立于业务登记，仍可交付结果。[独立进程对照](IMPLEMENTATION_PLAN.md#sa4-d)验证接管无需旧进程继续执行 Stop。正常发布仍走完整关闭，保留清理结果。旧槽位创建、交接与晋升入口已经删除。启动回滚和致命身份丢失不登记正常退出，缺少正常退出确认的旧绑定不自动改派。


<a id="node-drain"></a>
### 服务实例的执行排水与通信关闭

[ActorRuntime](../internal/actorruntime/runtime.go) 等本地执行工作，[服务](../internal/framework/shutdown.go)等自己接纳的后台工作。两者都完成后，宿主才能推进响应交付、事务排水和最终写回。

```text
宿主关闭外部准入，停领并等主动输入退出
  → 各 ActorRuntime.Quiesce 封闭本地准入，临时占一个等待名额
      → 通知 Actor 停止，登记 OnClose 钩子，再交还临时名额
      → Actor、钩子及 Task 全部退出时进入 Shut
  → Discovery 公布排水状态，Service.Drain 等在途工作，宿主通知并等待服务任务退出
  → ActorRuntime.WaitQuiesced 确认本地执行全部退出
  → 等在途响应、Procedure 和 Submit → Flush 与最终写回
  → 按实例确认退出、撤销业务登记 → Drained → Stop 释放资源
```

`Shut` 可以早于 `Service.Drain`。例如 [Sched](../../txgame/server/services/sched/service.go) 已领取批次但还没联系 Game，本地管理 Actor 可以先退出。调度器继续借用本实例的 Locator、发现目录和业务 Unary 客户端，等 Call 返回并完成 Redis 记账。目标关闭准入时仍允许失败。服务不能依赖本地 Actor 或绑定继续存活。

[关闭钩子与已接纳的 Task](../internal/actorruntime/drain_test.go) 可在返回前登记后继任务。最后一次归还与新登记由同一把锁协调。实体绑定只表示归属，变化不增减退出计数，关闭也不扫描缓存。保留的 Redis 归属按[退出证明](#exit-proof)条件接管。

[OneWay](../server/cmod_oneway.go)单独汇总 Hang 登记错误。等待期间超过关闭期限时，执行者仍等原工作结束，再返回期限错误，保留后续写回与交接进度。观察者可独立停止等待。普通 Route/Event 队列不要求排空，释放通信资源时才结束分派。直接访问持久数据的自定义回调必须纳入框架排水或由服务显式等待。

<a id="observability-contract"></a>
## 日志、指标与诊断

**tx 记录框架实际观察到的阶段和结果，应用解释业务结果。** 宿主按需开启指标端点和有界的 Trace 异步导出，本机与验收环境可独立运行。运维侧管理采集、存储、展示、告警与通知，独立判断基础设施可用性。运维可以用指标判断持续异常，也可以直接从结构化日志识别单次关键事件。两者无需互相触发，业务流程不依赖告警判断或通知送达。

指标按 [EC-11](engineering-conventions.md#ec-11) 设计。首期按 Gate 对照物理连接数、逻辑 SID 估算和回放计费趋势。建立连接、选角、短断、恢复与回收可发生在不同采集点，不要求跨组件一致快照。

| 观测数据 | 能据此判断什么 | 判断前要核对什么 |
| --- | --- | --- |
| Prometheus 指标 | 哪些服务、接口或阶段的流量、错误、耗时或积压异常 | 先核对目标、来源和数据新鲜度。计数看窗口增量，水位看当前值，分位数同时看样本数。缺失不能按零处理 |
| [结构化日志](api-reference.md#log-fields) | 哪次操作发生了什么，哪些步骤已经成功，哪些步骤需要处置 | 一条日志可能汇总多次事件，同一对象重试也可能多次记录。日志行数不能直接代替错误率或受影响对象数 |
| [OTel Trace](api-reference.md#trace) | 一次已采样请求在投递、Handler、同步下游和响应交接上分别经历了什么 | 默认自动追踪到 Handler 边界，业务按需[在内部续接](api-reference.md#handler-trace)。抽样与导出可能遗漏慢请求，不能据此统计全量失败率或拼接无共同上下文的异步操作 |
| [实例状态](../modules/control/lifecycle.go)与[队列快照](api-reference.md#fusion-save-inspect) | 指定实例排水到哪一步，共享排期中有多少任务已经到期 | 核对观察对象、读取时间和完整性。单次快照不能还原此前趋势，也不能证明单条记录已落盘 |

[进程身份交付](api-reference.md#observe-instance)沿用 Discovery 本次登记结果，依赖组件启动前一次性交给进程入口。框架不解析部署标签或安装导出器。[日志出口](api-reference.md#log-fields)通过 tx/log 共用预绑定的资源字段。请求关联只读已有上下文，采样和传播仍由 Trace 链路决定。

正式日志按事件的独立处置价值选择。日志量过大时先审视是否应当输出，仅需了解规模和趋势的重复操作用指标计数。需要核查具体对象的事件逐次保留，优先精简字段，不对正式日志静默抽样。允许故障期间日志增加。各实例复用自己的存储准入闸门，[服务发现和准入指标](api-reference.md#runtime-health-metrics)直接读取现有状态。日志检索、聚合和通知交给部署侧，框架不维护独立的故障事件生命周期。详见[取证边界](api-reference.md#fusion-failure-logs)。

[框架后台操作](api-reference.md#background-metrics)只统计本进程能确认的尝试。TaskConsumer 可以确认一次消费回调报错，无法由此确认任务永久失败。PVP 广播、Rank 成绩、合服归属和业务调度结果归应用解释，框架不预设业务指标。

新增观测点先写清要支持的判断、统计对象、单位、起止点和结果含义。计算比例时分子与分母须来自同一阶段、范围和窗口。例如 [业务 Unary](api-reference.md#unary-rpc) 的非 OK 比例按同一端完成的 RPC 计算，正常响应仍可能包含业务拒绝。[Actor](api-reference.md#actor-metrics) 的一次请求可在多个阶段失败，不能将各阶段失败次数相加当作失败请求数，也不能相减两段 P99 推算网络耗时。

协议长尾按静态方法保留分布，Top 10 在查询时按时间窗和样本量筛选。调度和响应出口的共性异常只需聚合分布。热路径预绑定有限标签，玩家、会话、请求标识和错误原文不进入标签。未采样时不构造 Trace 属性，不增加逐消息日志、编码、网络 I/O 或全局锁。变更需核对序列数和分配，负载影响另做对照。

```text
tx/
├── log/                              # 横向机制：统一结构化日志
│   └── log.go                        # SetDefault / NewLogger：进程日志入口与命名记录器
├── metrics/                          # 横向机制：进程级 Prometheus 注册表
│   ├── metrics.go
│   │   ├── Handler                   # 暴露采集入口
│   │   ├── MustRegister              # 进程初始化时接入宿主的指标收集器
│   │   ├── RegisterMailboxMetrics    # 登记 SID 目录计数和可选预算读数
│   │   ├── SetMsgQPublishTiming      # 只控制发布耗时统计
│   │   └── Record*                   # 记录 SID 邮箱发布、耗时及回收，使用有界标签
│   ├── fusion.go                     # 读取进程内 Save 与 Dirty 统计
│   ├── health.go                     # 读取已装配的存储准入与服务发现状态
│   ├── unary.go                      # 业务 Unary 两端指标
│   ├── actor.go                      # 静态方法与通道的分段耗时、失败和通信 Actor 生命周期
│   └── listen.go                     # Listen / Listener.Close：显式 HTTP 监听与关闭
├── tracing/                          # 可选的 OpenTelemetry API，宿主管理 SDK 和导出器
└── modules/control/                  # 进程控制协议
    └── lifecycle.go                  # 排水状态及等待
```

```text
会话发布 / 角色广播 → 入队条数、错误次数、可选耗时 → 进程独立注册表
业务 Unary 调用 → 客户端 / 服务端分别记录接口、状态与耗时 → 同一注册表
三路 Actor 投递 → 生成分派 → Handler 实际返回 → 各入口按原语义提交响应
已采样上下文 → 同步业务调用 → gRPC 元数据 → 目标 Actor → 宿主异步批量导出
抓取 /metrics → 固定一代来源 → SessionCount 短读锁取目录长度 → 逻辑 SID 估算
                           → ReplayBudgetUsed 原子读取    → 已用计费字节
                           → 分别输出目录、预算来源标记
框架错误/排水失败 → 结构化日志 → 项目日志接收与告警
诊断控制请求 → 实例状态与排水进度
```

[邮箱服务](../modules/msgq/service/service.go)通过 `RegisterMailboxMetrics(sessions func() int, charge func() int64)` 登记进程级读数。后登记替换前登记，预算关闭时传入 `nil`。每次抓取在同一份登记上各调用一次可用回调，并发抓取不共享缓存。注销只移除自己的登记，不等待已开始的回调退出。

[SID 目录](../modules/msgq/mailbox.go)读取包含创建中的预登记和短断保留。预算按[回放记账](../modules/msgq/replay_budget.go)口径读取。两项均为 O(1)，不获取单邮箱锁、不联查 Redis。物理连接由 Gate 独立观测。`BacklogSnapshot()` 保留给专项测试逐邮箱核对已激活会话、未确认条数及载荷字节，跨会话不保证同一时刻。业务自身的超时清理和水位回收仍按原流程执行。

发布路径只用预绑定的 `kind=session|role`，不放 RoleID/SID。计时开关在发布入口读取一次，关闭后跳过观测用的起止读钟和直方图写入，租约检查、过期判断、发布和回收计数照常执行。直接取证需按[指标契约](api-reference.md#消息链路指标)核对来源，周期抓取不能证明本轮累计 Ack 已使 Gate 实际裁剪。

实例按需为业务 Unary 两端装配 [gRPC 一元调用指标](api-reference.md#unary-rpc)。客户端记录进入 gRPC 后到调用返回的时间，服务端记录进入拦截器后到服务方法返回的时间，包含准备工作和等待 Actor 结果。指标按接口聚合，无法单独推算邮箱等待或业务执行时间。

[Actor 分段指标](api-reference.md#actor-metrics)由生成方法共享，首次按通道绑定采集句柄。大厅在可信来源的同一次 `SetValue` 中携带时间。Actor Call 和直连由 [call.Do](../modules/actor/call/call.go) 随请求传递入队时间及采样上下文，结果交给本次调用的单槽通道。生成代码在[分派入口](../modules/actor/call/observe.go)截取等待终点，校验和解码通过后才包围真实业务调用。关闭排水仍由原执行边界负责，指标不持有实体或延长等待。

[Fusion 低频观测](api-reference.md#fusion-save-metrics)复用业务已经得到的结果。每个索引式运行时拥有一组原子计数。发布时沿用本地队列锁更新待发数，后台按轮询、结算和补漏事件更新统计。抓取只读这些数值，不占队列锁，不遍历桶或槽，不查询 Redis 和 Mongo。固定标签只表达结果和候选年龄，记录身份留给既有异常日志。

```text
数据 Redis 确认 Dirty → 本地去重提示 → 异步发布（短时重投）→ Redis Save
Dirty 分页 → 按首次应回写时间分组 → 仅补缺项 → Redis Save

领取租约 → 普通回写 → Mongo 条件写 → Redis 修订确认 ─┐
        └→ 空任务、删除、超期回收或失败 ──────────────┴→ 结算当前租约
```

[组件](../internal/framework/cmod_fusion.go)在调度启动成功后登记来源，停止时先等后台工作退出再注销。排水超时保留来源供定位，旧登记的释放不会清掉新登记。各项读数独立采集，不作跨阶段事务快照。

排查队列是否消费滞后时，用进程外的 [Save 排期快照](api-reference.md#fusion-save-inspect)。一个队列只采集一份，各桶共用到期截止时间。它不推进领取游标，也不检查数据 Redis、Mongo 或 Dirty Index。排期退避会降低当前超时读数，持久化风险仍需对照 Dirty 年龄和确认结果。

[Trace](api-reference.md#trace) 与聚合指标独立。大厅沿同一个来源键传递入口 Span 和采样决定，入箱成功后由邮箱负责结束根 Span。正常执行或入箱拒绝在响应提交后结束，未开工清队时按中止收尾。Actor Call 和 KCP 沿调用上下文传递采样决定。生成分派只在业务调用时提供带子 Span 的 `c.Context()`，业务继续用原有操作入口传播取消、期限和服务能力。未携带父上下文的异步工作不补造因果关系。

公开错误区分未接纳、执行失败与结果未知；RPC 超时不能解释为业务未执行。恢复 panic 不应吞掉错误，更不能兜住 Go map 并发访问的 runtime fatal；共享数据必须遵守记录锁和快照契约。

## 部署要求与基础设施边界

本节集中维护通用部署要求；应用负责选择 Pod 拓扑、公开地址、配置与发布策略。腾讯云 TKE 的 Gate 独立入口示例见 [txgame 部署章节](https://github.com/ngnl47/txgame/blob/master/docs/design.md#部署要求)。部署方案不等于已经完成云端验收。

<a id="node-time"></a>
### 节点时间与业务时区

- 跨节点传递绝对时刻时，新增协议和持久化字段默认使用 Unix 毫秒并注明单位。Go 内部用 `time.Time` 表示时刻，`time.Duration` 表示间隔。测量进程内耗时优先用 `time.Since(start)`，不依赖跨进程时钟。
- 回写按实际经过的时间排期。Game 按 `now.Add(delay)` 算出到期时刻，Fusion 消费者按自身时钟计算领取时间、租约期限和重试排期。Lua 比较调用方传入的毫秒值，不解析当地时间，也不额外请求 Redis 时间。
- 不同时区或夏令时切换不会移动同一个 Unix 时间戳。宿主机时钟偏差仍可能提前或推迟领取，甚至提前回收租约。部署侧应启用 NTP 或 chrony 并监测时钟偏差，宿主机、容器和日志推荐使用 UTC，便于跨区排查。
- 游戏日切等日历规则由业务按区服显式选择 IANA 时区，例如 `Europe/Berlin`，不取决于服务实例所在国家或容器的默认时区。

```text
2026-03-29 柏林 01:55 CET 登记 → 延迟 600 秒
    → 同一到期时刻  01:05 UTC = 03:05 柏林 CEST = 02:05 伦敦 BST
```

### 实例身份、地址与网络

```text
部署平台
├── 对外接入地址       # 客户端可达；应用登记，Login 返回所选 Gate 的地址
├── 内部通信地址       # 节点间可达；集群通信与启用时的 JetStream 按既定路径使用
└── 进程启停与资源     # 调度、网络绑定、终止宽限期；不代替框架排水

tx
├── InstanceID        # 每次启动重新生成；同进程子服务共用，不绑定 Pod 名或 IP
├── Discovery         # 租约下登记实例及端点，不分配公网地址
└── Locator       # UID + 服务名到 NID 的实体归属，不分配 Gate 对外地址
```

不再存在运行身份 work slot。固定 IP、端口或 Pod 名不会使替换进程沿用旧 InstanceID；旧 Actor 逻辑槽位已删除。监听地址与登记地址要分开：`0.0.0.0` 是监听通配地址，不能作为客户端或其他节点的目标地址。

txgame 的首次票据绑定目标 Gate 实例，因此 Login 公布的客户端地址必须能到达该 Gate。若部署多个 Gate，平台须能定向到指定实例。

Gate 原址重启后取得新 InstanceID，原进程的回放队列随进程退出。客户端持旧 SID 恢复会收到 SessionEnded，再向 Login 取新票、选角并重建订阅。只有原 Gate 仍持有有效 SID 时才支持短断原会话回放。

### Redis 代理与集群能力

每个具名 Redis 存储选择一个 backend，框架使用普通 `go-redis.Client` 连接单端点；本地可用单节点，生产集群使用兼容该访问方式的代理。tx 不负责应用分片、扩容搬迁或原生 Redis Cluster 的节点发现，不能把任意分片节点地址当作代理地址。

- **跨槽原生 MGET**：批量 GD 读取及排行榜共享资料可能涉及不同 Hash Tag。代理须完成跨槽分发，并按输入 Key 顺序返回结果；单机测试不能证明此能力。
- **同槽 Lua**：脚本涉及的多个 Key 必须按当前 Key/Hash Tag 规则落在同槽。支持跨槽 MGET 不等于支持跨槽 Lua，也不提供跨槽事务。
- **主节点读写**：当前读取路径依赖主节点可见性，不默认接入可能返回旧值的只读副本端点。
- **扩容与恢复**：由 Redis 服务及运维负责分片迁移、持久化和故障恢复。修改 URI 不会迁移数据；Pipeline 只组织命令发送，不能补齐跨槽路由或原子性。

选用腾讯云或其他云 Redis 时，需要核对实际产品版本、代理模式和上述命令支持，不以“Redis Cluster”名称推断兼容。生产配置的 DB 编号也须符合所选产品能力；本地验收使用的隔离 DB 编号不是云产品支持承诺。连接配置、底层装配与 Hash Tag 示例见 [Redis 具名存储](api-reference.md#redis-具名存储)。

### etcd、持久化与关闭

- **etcd**：存储成员租约，并以写入 revision 发 SessionID；实体归属由配置的 Locator 保存。ACL 须覆盖目录及独立的精确发号键；备份恢复须保持发号安全边界。运维配置自动 compaction、容量告警和按需 defrag；业务不清理 MVCC 历史。配置与恢复规则统一见 [etcd 使用与维护](api-reference.md#etcd-使用与维护)。
- **NATS / JetStream**：普通 Actor 通信、激活和定位均由 tx 内核处理；旧 Core NATS 归属通知已删除。仅启用可靠任务时需要 JetStream 的流、durable、恢复资源和持久化配置，持久发布、消费 ACK 与最终落盘是不同保证。
- **Mongo / Fusion** 按应用路由和索引要求部署 Mongo。索引式 Fusion 的[热写提交](#storage-overview)与 Mongo 回写分别确认。若验收要求最终 Mongo 一致，须在关停所有消费者前独立等待并回读。
- **容器关闭**：部署终止流程应让程序执行正常关闸、排水、必要写回和退出，并留足终止宽限期。强杀不属于正常关闭成功证据；收尾失败不能登记正常退出确认。宽限期按应用关闭期限与实测收尾耗时设置，不在 tx 中固定 K8s 参数。

具体停服、滚动发布与玩法容量策略由应用维护。应用 YAML、外部 JSON 快照与密钥由部署侧提供；存储与控制端口不作为玩家接入地址暴露。

### 验证范围

本地验收证明代码路径与已记录场景，不证明 TKE 的 EIP 重绑定、云 Redis 跨槽代理、终止宽限期或生产容量。云部署仍需分别验证网络定向、存储命令兼容和正常退出，不能用单机成功代替。

## 如何扩展与验收

新增业务节点通常只需要应用 ServiceRegistration、生成 cmd 类型、共享 Handler 与 Kind 装配，复用现有 CMod；不修改 tx 的 Origin 枚举或增加专用连接管理。新增业务模块只依赖项目公开模块入口；模块单例不负责 Actor 投递与分布式锁。

新增存储后端、公共协议或运行时行为时，更新实际契约、生成器和相应验证，不能仅替换 README 示例。测试职责：tx 保留可靠性和并发边界，txgen 保留生成契约，应用/客户端负责真实集群接入与吞吐。功能通过不等于 race 通过，有限本地请求不等于云端容量。

- 当前任务与验收索引：[IMPLEMENTATION_PLAN](IMPLEMENTATION_PLAN.md)。
- 应用边界：[txgame 设计](https://github.com/ngnl47/txgame/blob/master/docs/design.md)。
- 开发约束：[工程约定](engineering-conventions.md)；问题分级：[审计标准](architecture_audit_standard.md)。
- 专项量化：[实体访问](entity-access-acceptance.md)、[缓存管理](entity-cache-management-acceptance.md)、[当前能力与证据](acceptance/due-n2-capability-evidence.md)。

现行契约见上文，决策依据见各专项 ADR，阶段与待办见实施计划。有日期的报告保留当时条件和限制。

<a id="model-evolution"></a>
## 目标模型 · 服务实例独立装配（分批实施）

**SA2-A～SA2-C 已切换服务声明、实例依赖图、资源所有权与入口绑定。** 项目可用 `tx/cmod` 声明模组、强类型参数与工厂，用 `server.Project{CMods: ...}` 汇集定义。[图解析](#assembly-graph)和[能力交付](#assembly-delivery)已用于五服务和 txgen 宿主夹具。[现行宿主](#runtime-ownership)按实例装配存储、事务、定位与通信。[接收入口](#instance-provider)按目标实例绑定 Provider。

下图按[统一术语表](domain-model.md)展示目标关系。[服务装配计划](IMPLEMENTATION_PLAN.md#service-assembly)先解决实例内资源和权限，再按[分批计划](IMPLEMENTATION_PLAN.md#cutover-order)切换集群通信与标准玩家接入。

<a id="deployment-parity"></a>
### 为什么组合启动也要各装一份

以 Gate 和 Game 为例。两种部署使用同一套服务声明，变动的是进程分组。

```text
IDE · debug 组合启动           Linux · test / release 分进程启动
Process                       Process A
├── Gate 实例                 └── Gate 实例
│   ├── 发现、Redis、通信         ├── 发现、Redis、通信
│   └── 玩家接入                  └── 玩家接入
│                             Process B
└── Game 实例                 └── Game 实例
    ├── 发现、Redis、通信         ├── 发现、Redis、通信
    └── Actor、事务、存储         └── Actor、事务、存储

两边沿相同路径通信
Gate ── OneWay ─────→ Game     玩家上行
Gate ── RPC ────────→ Game     登录准备 Role.Enter
```

两套客户端可以访问同一个 Redis 集群。组合运行多出连接与订阅，换来相同的授权和调用路径。例如 Game 直接使用 Redis 命令却未声明这项能力，即便 Gate 已有连接或 Fusion 已启用底层 Redis，Game 也不能取得命令客户端。调试环境仍共用调度器、内存和故障边界，独立重启与跨机故障需分进程验证。见 [EC-02 部署一致性](engineering-conventions.md#ec-02)。

<a id="instance-assembly"></a>
### 谁管理 CMod，谁可以使用它

下图以 [Game 选择任务消费](../../txgame/server/services/game/registration.go)为例。任务消费依赖任务流，服务只需绑定自己的处理方法。发布与消费的分工见[可靠任务](#可靠任务)。

```text
Project.CMods                Build 中的 Service 清单
内置与项目模组的定义             Login、Gate、Game、Pvp、Sched
       │                               │
       │                       Run 选择本次服务
       └───────────────┬───────────────┘
                宿主逐实例解析
                       │
               Game 实例依赖图（节选）
               ├── Procedure → Fusion → Redis、Mongo
               ├── Fusion
               ├── Redis
               └── TaskConsumer → TaskStream

Game 的直接依赖 ─┬─→ s.CMods.Redis       静态借用
                 ├─→ runtime.Provider   GD 操作按需取得 Fusion、Procedure
                 └─→ TaskConsumer       只启用消费，无须持有实例
```

项目清单只登记定义。每次以服务为根沿 `Requires` 展开，在一个实例内只构造一份同名模组。`Options` 可直接传入配置和实例方法，`Defaults` 只为选中的依赖提供参数。`Before`、`After` 只调整已选模组的顺序。

图中的两条 Fusion 路径有不同含义。Procedure 依赖 Fusion 使它随事务能力启用。Game 直接声明 Fusion 才能在 GD 操作中使用它。移除这条直接声明，即使 Fusion 仍在运行，Game 的 Provider 也必须拒绝该访问。静态字段与动态授权取自同一份直接依赖。

宿主统一协调内置和项目 CMod 的生命周期。存储模组持有驱动客户端，上报模组持有内部队列，这些 Component 只由直接所有者管理。服务只借用已授权的能力。

<a id="assembly-graph"></a>
### 怎样读一个实例的依赖图

[解析器](../internal/assembly/graph.go)先沿直接依赖收齐启用集合，按声明顺序深度优先处理先决项。对已启用模组的排序声明，名称未登记时报错，已登记但未选中时跳过。参数依次采用显式 Options、实例 Defaults、框架缺省。只要求生效层的来源唯一且类型匹配。胜出的参数有误会直接报错，不能用下一层掩盖。

下面是[日志用例](../internal/framework/cmod_graph_log_test.go)中演示排序与授权的[文本输出](../internal/assembly/describe.go)。示例使用虚构的 Reader 导出和排序边，真实任务模组使用包内 Source 视图，见[项目模组接入](api-reference.md#task-cmods)。控制台和 JSON 各写一条记录，图中的换行在解码日志字段后还原。正式启动时每个选中实例输出一份依赖图，编号表示该实例的拓扑顺序。组合部署还在启动成功日志的 `cmods` 字段列出实际物理顺序，公共配置选择只看到去重后的模组名。

在 tx 根目录执行 `go test -v -count=1 -run '^TestCModGraphLog$' ./internal/framework` 可以查看此示例。

```text
Service game  Requires [task-consumer, analytics, rpc]
  1. task-stream  Exports [Reader]  Options ← game.Defaults[0]
  2. rpc  Before [analytics]
  3. task-consumer  Requires [task-stream]  After [rpc]  Options ← game.Requires[0]
  4. analytics  Options ← game.FrameworkDefaults[0]
```

首行标出服务直接选择的模组。编号是模组启动顺序。Game 提供了任务流的默认参数，却没有取得任务流访问权。只有直接声明 `Requires [task-stream]` 的消费者可以申请借用 Reader。`Exports` 列出声明的能力，实际注入另行核验。消费者在 RPC 后启动，单凭 `After` 不能使用 RPC。图中只显示参数来源，方括号内的下标对应原声明位置。

若 a 依赖 b，又要求自己先于 b，预检会定位冲突。例如 `game.Requires[0] → a 存在依赖环 a ←[a.Requires[0]] b ←[a.Before[0]] a`。环中箭头从先启动的模组指向需要等待它的模组，括号标出约束的声明位置。

<a id="assembly-delivery"></a>
### 一条直接依赖如何控制两种访问

下面以 Game 借用 Fusion 为例。[联合用例](../internal/framework/runtime_access_plan_test.go)将同一个实例计划交给[字段匹配](../internal/assembly/inject.go)和[运行时授权](../internal/framework/runtime_access.go)。前者在启动时交付视图，后者在生成的数据操作确定存储模式后检查权限。

```text
Game.Requires ──→ Plan.Direct()
                    ├── 静态字段  CMods.Fusion
                    │     预检名称与声明类型 → Fusion.Start 成功 → 导出一次 → Game.Init 前注入
                    └── 动态访问  Provider
                          启动时生成授权索引 → 操作时按存储模式核对

Procedure.Requires ──→ Fusion    只授予 Procedure 使用权
```

删掉 Game 对 Fusion 的直接声明，Procedure 仍可使用 Fusion。Game 若保留该字段，会在预检时得到缺少直接依赖的错误。即使删掉字段，动态读取和提交时的写入也会被拒绝。

[装配内核](../internal/assembly/prepare.go)为每个实例分别构造所有者，先检查整批字段，再由 [Host](../component/host.go) 统一 Validate。只有实际借用的视图才调用导出方法。若返回空值或暴露资源管理权，宿主在交给使用者前停止启动，连同当前提供者逆序回滚。模组只能登记本身的后台任务，释放资源前须等待这些任务退出。服务准入和业务排水仍由服务宿主协调。

### 一个实例如何组合框架能力

下图按业务需要选择职责，每一行都可以单独判断是否需要。具体由几个 CMod 实现，取决于哪些资源需要宿主单独协调。

```text
ServiceInstance
├── Discovery     发布本实例，发现其他实例
│   ├── Registry  内部登记职责，租约按进程协调
│   └── Directory 查询成员和端点，通知变化
├── Locator       查询与维护实体归属
├── OneWay        单向投递
├── EntityHost    实体承载、条件绑定与退出交接
├── RPC           需要确认或结果的调用
├── ActorRuntime  本地激活、邮箱与串行执行
├── Gateway       标准玩家接入与会话恢复
├── Procedure     事务执行与排水
└── Storage       存储访问与必要写回
```

**五种服务如何裁剪。** 下表按目标列出主要依赖，可与[现行声明](api-reference.md#服务组合示例)逐行对照。按具体工作选择能力，调用远端和承载本地执行可以分开。

| 服务 | 为哪些工作装配能力 | 保留的边界 |
| --- | --- | --- |
| [Login](../../txgame/server/services/login/registration.go) | HTTP 登录、MongoDB 账号与开服目录、发现 Gate、分配 TicketOrder | 无需本地 Actor 或集群业务 RPC 宿主 |
| [Gate](../../txgame/server/services/gate/registration.go) | WebSocket、Gateway、SID 发号与 Redis 会话记录、发现与定位、OneWay 与 RPC | 可以调用 Game Actor。接入服务自身无需 ActorRuntime |
| [Game](../../txgame/server/services/game/binding.go) | 发现与定位、OneWay 与 RPC、EntityHost、ActorRuntime、Redis、MongoDB、Fusion、Procedure，按需启用任务队列 | Role 等五类 Actor 共用本实例执行设施。任务消费者访问同一实例的业务能力 |
| [Pvp](../../txgame/server/services/pvp/service.go) | 发现与定位、OneWay 与 RPC、EntityHost、ActorRuntime、Redis，可选战斗 KCP | 大厅路由和玩法直连可并存。房间、Tick 和最终通知由玩法管理 |
| [Sched](../../txgame/server/services/sched/service.go) | 发现与定位、RPC、EntityHost、固定 UID 的调度 Actor、Redis 记账，可选管理 HTTP | 按现有 Call 链路无需额外启用 OneWay |

<a id="project-input"></a>

### 依赖顺序与工作阶段如何配合

[项目审核与上报](../tests/assembly_extensions_test.go)和[真实任务队列](../tests/assembly_tasks_test.go)都使用常规 `cmod.Define`。每个箭头表示直接依赖。两个服务即使指向同一个 JetStream 流，也各自持有连接。

```text
服务 A                                        服务 B
├─→ ContentReview ─→ Analytics               └─→ TaskConsumer ─→ TaskStream
├─────────────────→ Analytics                     │             实例 B 的连接
└─→ TaskPublisher ─→ TaskStream                    └─→ 实例 B 的业务处理方法
                     实例 A 的连接
```

审核模组可以上报审核结果。服务 A 若要在 Flush 中上报，还要直接声明 Analytics。TaskPublisher 只导出 `tasks.Publisher`，TaskConsumer 只启用输入。两个模组在同一个服务内启用时，通过包内视图借用同一份 TaskStream。

```text
启动   CMod.Start → Service.Init → Open → Service.Start → 放行业务
         → OpenInput 打开订阅 → 公布 Work → StartInput 开始领取
              │                    │
回滚          └── 准备或公布失败 ──┴──→ 清理已尝试打开的所有输入

关闭   停止外部准入
         → 主动输入全部 Quiesce（含普通消费、耗尽补漏）
         → WaitQuiesced 等实际退出 ──未完成──→ 保留 Actor 和依赖，重试未完成步骤
         → 关闭执行入口，等已接纳工作与后台任务退出
         → 等 Procedure → Service.Flush → 逆序 CMod.Drain（含 Analytics 排空）
         → 后续交接与物理释放
```

[输入阶段](../internal/framework/cmod_input.go)只调度已尝试开放的输入。整批服务尚未开放时也可能已有监听，启动回滚同样要[在最终写回前排水](../internal/framework/service_flush_test.go)。未尝试开放的输入只按资源启动进度收尾。通信准备、打开主动输入资源与启动领取分别由 `Open`、`OpenInput` 和 `StartInput` 承担。图中只描述工作与资源的顺序，[SA4-C](IMPLEMENTATION_PLAN.md#sa4-c) 的业务交接与直接终止测试分开验收。

<a id="shutdown-progress"></a>

**多个入口如何共用一次排水。** [Server 登记执行者](../internal/framework/drain.go)，[完整关闭](../internal/framework/shutdown.go)接续同一进度。每次调用等待加入时的结果，后续显式重试不能覆盖该结果。

```text
Control.Drain ──┐
Server.Drain ───┼─→ 停领、封闭准入、等待已接纳工作
Run / Stop ─────┘     → 等业务 RPC 响应、Procedure 与 Submit
                      → Service.Flush → CMod.Drain
                      → 逐实例确认退出并撤销登记 → 撤销进程业务登记
                         ├── 未完成 → Failed，保留依赖，显式续做
                         └── 全部完成 → Drained ← Status / WaitDrained
                                          │
                      Run / Stop 继续 ────┘
                         → Service.Stop → 等控制口响应
                         → 取消根任务并等退出 → 清理与逆序释放

运行信号取消  → 发起或加入关闭，保留进程根
本轮期限到达  → 通知取消，等原回调返回，未完成则保留依赖
观察者超时    → 结束该次等待，原执行者继续
显式续做      → 取得新预算，跳过已成功的步骤，保留已完成清理的错误
```

[独立进程验收](../tests/kernel_handoff_test.go)只在收到真实控制响应后分支，观察者不参与业务写入。

```text
旧 Game 处理角色 → 控制客户端 Drain → WaitDrained 成功
                                            ├── 正常 Stop，记录物理清理结果
                                            └── 立即终止，跳过 Service.Stop 和 CMod.Stop
                两条路径均保留旧角色归属、退出证明、最终快照和未到期 Save
                                      ↓
新 Game 核对旧成员缺席与证明 → 按旧 NID 条件解绑 → 取得角色归属
            ├── 新 Role Actor 读取上代快照与角色数据
            └── 调度器领取遗留 Save → MongoDB 落盘 → 清脏并结算
```

`Drained` 固定本轮业务交接的结果。完整 Stop 单独记录物理释放结果，服务全部结束后只移交一次最终错误。即使后续控制响应、根任务或模组清理跨轮续做，也不重复关闭服务。

例如，TaskConsumer 已停领但 Handler 仍在执行时，短等待的控制客户端可以先离开。Handler 仍可使用本实例的 Actor 和存储。待本地工作实际结束后再关闭执行入口。若有 `Stop` 加入这轮排水，[关闭总期限](api-reference.md)不会从 Handler 返回时重新计时。

<a id="instance-provider"></a>

**谁决定一次调用能用哪些资源。** 每个 ServiceInstance 从直接依赖得到一份固定的 Provider。接收入口选择这份授权，协议不携带 Provider。

```text
Gate 上行、Tell、连接事件 ──→ 目标实例的接收上下文 ─┐
本地 Actor 调用 ───────────→ 目标实例核验、提交 ──────┤
实例 Unary RPC ────────────→ 登记方法的实例 ──────────┤
受管任务 ──────────────────→ 启动任务的实例 ──────────┤
JetStream 回调直接操作 GD ─→ 业务入口显式绑定本实例 ──┘
                                      ↓
                          目标 Provider → 已直接授权的资源
```

- [本地调用](../modules/actor/lifecycle/entities.go)在冷激活核验前就切到目标实例。[同实例](../internal/framework/runtime_access.go)沿用当前事务。跨实例保留取消、期限、Trace 和调用来源，隔离调用方的事务、显式缓存与对象使用期。原使用期仍由发起方结束。
- [实例 Unary](../internal/framework/cmod_rpc.go)只登记本实例授权的方法，核验目标后绑定接收方 Provider。独立运维 Control RPC 不参与业务授权。
- [单向投递](../internal/actorruntime/request.go)使用接收侧已有的上下文。[队列消费](../modules/taskqueue/catalog.go)只传递任务处理上下文。[Game 回调](../../txgame/server/services/game/tasks.go)调用 Role 时由目标 Actor 接收入口绑定 Provider。若在回调内直接操作 GD，所属服务须[自行绑定](runtime-access.md)本实例的 Provider。

**从组合部署反查隐藏依赖。** 以下按实际切换进度区分所有权和入口绑定。

| 现行接线 | 验证边界 |
| --- | --- |
| [Game 操作入口](../../txgame/server/internal/operation/operation.go)只派生最长十秒的期限和对象使用期 | 缺少 Provider 时不能借用进程能力。榜单构造时取得本次 Game 的目录，旧引用不能跟随下一次启动切换目录 |
| Login 和 Game 各自[打开业务目录](../../txgame/server/services/directory.go) | 可读同一配置快照和 MongoDB 权威记录，不共享运行中的目录或客户端 |
| [Locator](../../txgame/server/internal/config/model.go) 独立选择 Redis 路由 | Game 单启不依赖 Gate 私有配置。迁移时须继续访问原权威位置数据 |
| [存储健康](../metrics/health.go)与 [Fusion](../metrics/fusion.go) 按实例登记，按进程聚合 | 任一实例阻断即报告阻断。待发和在途分别求和，最后成功轮询取最早值。详见[指标口径](api-reference.md#runtime-health-metrics) |

<a id="gd-identity"></a>
### GD · 如何从进程找到实例并核对就绪

[单向通道](#oneway-messaging)使用 Go net，[业务 Unary](#instance-unary)使用 gRPC。进程负责租约、观测与运维控制。每个服务实例按自己的用途公布端点。下面以普通 test 包的组合部署为例。

```text
进程身份 P   启动日志 instance_id = txgame_process_info.instance_id = 登记 processID
    ├── Control RPC                 进程级，单独监听
    ├── Game 登记 id=A              services=[game]，entityHost=true，endpoint、oneway、routes
    └── Pvp  登记 id=B              services=[pvp]，entityHost=true，独立端点与路由

Sched 进程   一条服务登记            entityHost=true，state=work，仅 endpoint
Gate 进程    一条服务登记            endpoint、oneway、endpoints["gate.websocket"]
Login 进程   一条服务登记            使用部署的 HTTP 地址，无业务 Unary 或单向端点
```

[clusterctl](../../txgame/cmd/clusterctl/clusterctl.py) 从启动成功日志定位本轮进程，在独占发现前缀下核对每个服务恰有一条 `running` 登记。[就绪探针](../../txgame/cmd/clusterctl/cluster_probe.py)按服务分别核验 `entityHost`、`work` 及端点。Sched 提供业务 Unary，不应公布单向接收的 `kind`、`alias` 或 `oneway`。核对实际监听的玩家入口与完整拓扑后才交付就绪结果。启动日志仅作本机和跨机验收工具的取证依据，运行期选址使用[实例目录](#member-identities)。业务执行与退出交接各有[独立的完成证据](acceptance/cluster-communication-gd5-d4-20261227.md)。

```text
原目标 A → 地址 X → 实际应答 A → 继续核验来源、方法与业务准入
                  → 实际应答 B → 拒绝发给 A 的工作，即使 B 已接管该角色
```

OneWay 在初次建连与重连时检查对端实例。所有业务 Unary 都在方法分派前核对目标实例，跨 Gate 控制沿用同一约束。Login 只从 Running、Work 且公布 WebSocket 的 Gate 中选址。地址可被下一代复用，旧票、旧目标与旧连接不能授权新一代处理请求。

<a id="instance-routing"></a>
### 如何从角色 ID 找到对应的 Actor 邮箱

```text
发送方持有 (game, RoleID)
  ├── 已有归属 → Locator 按需缓存，未命中读权威目录
  └── 获准首次分配 → 选择允许新增的实例 → 原子条件绑定，以实际胜者为准
                         ↓
              Discovery 按目标实例和用途取端点
                ├── 玩家上行、Actor Tell → 单向通道
                └── Actor Call           → 业务 Unary
                         ↓
              接收方核验本代目标、来源、方法与身份
                ├── 按稳定实体 ID 访问 → 本代 Lookup → 入邮箱时复核停止状态
                ├── 按可变玩家关联访问 → 本代 LookupBound → 入邮箱时复核停止状态
                └── 获准冷激活       → 核验权威归属后激活
                         ↓
                 同一 Actor 邮箱 → 串行执行
```

[本地准入](adr/0004-cluster-communication.md#ownership)要求执行期间不能强制换主。普通上行和 Tell 不冷建。已有实例可以服务存量访问时，仍可拒绝新增归属。定向业务 RPC 若无实体，直接核验实例与方法。旧实例失联不授权接管，处理旧归属仍要求[正常退出证明](#exit-proof)及有效目录确认旧实例缺席。

**旧 Game 注销后，Gate 如何处理连续上行**（[GD2 第 3 项](IMPLEMENTATION_PLAN.md#gd2-locator)）。以下仅描述发送前的目标选择。Gate 不为玩家分配新宿主。

```text
缓存指向 A，路由已无 A 的端点 → 同键并发共享一次 Redis 查询
  ├── 已变为 B → 最新路由包含 B → 首次发送给 B
  ├── 仍为 A   → 短期保留 A，每包只核对最新端点，缺席则拒绝
  │               ├── 收到换绑通知 → 失效，下包重新定位
  │               └── 漏收通知     → 写入到期后，下包重新定位
  └── 已无归属 → 沿用未绑定处理，不缓存空值
```

<a id="binding-publication"></a>
**可变关联的公布与撤销**（[GD2 第 4 项](IMPLEMENTATION_PLAN.md#gd2-binding)）。服务归属决定发送目标，目标本地的关联决定能否找到 Actor。应用在同一实例内串行协调同一 UID 的关系变更。

```text
申请 → 已公布且 Work → 登记本次工作 → Redis 条件写 → 必要通知 → 结束本次工作
                         ├── 他人持有或结果未知 → 不公布，不盲目解绑
                         └── 确认归属本机 → 应用复核资格 → Actor.Bind 开放查找
                                                    └── 失败仅可撤销仍持有的本次新增

撤销 → 应用停止使用 → Actor.Unbind 阻止新查找 → 按本实例 ID 条件释放 Redis 归属
```

申请期间进入 Hang，ActorRuntime 会等此次操作和通知结束。应用的后续准备与收尾由所属 Actor、Task 或服务等待。退出不等待归属本身。撤销不能追回已取得的句柄或已入箱的工作。需要持续资格的操作由应用在执行时复核。具体房间规则见 [txgame 接入示例](../../txgame/docs/runtime.md)。

<a id="gd-delivery"></a>
### 一条通知何时算送到

```text
普通下行 → 本地提交成功 → 有界队列 → 单写者即时发送 ─┐
确认下行 → 业务 Unary ──────────────────────────────┘
                                    ↓
                        Gate 交给目标 SID 邮箱
                          ├── 确认下行返回接纳结果
                          └── 客户端处理后推进 Ack
```

[单向通道](#oneway-messaging)按目标限制条数和字节，将总预算静态分摊到各连接槽。写完或退役后，确认不再访问缓冲才归还额度。首条可写即发，只合并已经就绪的帧。通信头携带投递信息，业务正文按字节转交。普通下行与确认下行共用 Gate 本地投递，客户端 Ack 独立推进。提交后结果未知时不自动重投。见[完成条件](adr/0004-cluster-communication.md#completion)与[发送顺序](adr/0004-cluster-communication.md#send-scheduling)。

以[大厅链路](../../txbot/scenarios/lobby/lobby.go)为例，客户端等订阅成功，再请求[确认发布](../../txgame/server/services/game/handler/role_system.go)，确认这个专用频道的唯一订阅者已接纳后才发 Ping。此时通知已进入该 SID 邮箱，因此先收到通知再收到 Pong。多人频道只知道接纳总数，不能据此认定某个玩家已收到。不同通道本身不保证这个顺序。

<a id="gateway-boundary"></a>
### 玩家换连接时，哪些对象保持不变

```text
接入前
  ├── 新登录 → 项目验票、选角、给出准入策略 → 新 SID
  └── 恢复   → 项目验证恢复凭据 → 原 Gate 核对原 SID

两条路径共用
  Gateway 接纳邮箱，绑定本次 CID
    → 项目准备 · txgame 调用 Game 的 Role.Enter
    → 准备成功后，Gateway 复核该 SID 和本次 CID 仍有效
    → 发送 Ready → 开始下行与必要回放

同一 SID    连接 CID 1 ── 断开 ── 短断保留 ── 连接 CID 2
            └────────────── 同一份 SID 邮箱 ────────────┘
```

项目决定准入策略。txgame 的 [Role.Enter](../../txgame/server/services/game/handler/role.go) 核验角色并更新下行绑定。准备期间可能发生断开或顶号，Gateway 需要承接现行的[会话检查](../../txgame/server/services/gate/registration.go)和[连接检查](../../txgame/server/services/gate/control.go)。准备失败或本次接入已失效，不能发送 Ready。

Ready 前允许下行先入邮箱，Ready 只承诺接入与准备完成。旧 CID 的[迟到响应](../../txgame/server/services/gate/downlink.go)可回到仍有效的原 SID，旧连接不能裁剪新连接的回放。[跨 Gate 接管](../../txgame/server/services/gate/sessions.go)可撤销旧会话，不转移未确认下行。

同一角色有几种不同的查找路径。换 CID 只需更新接入和下行相关的绑定，不能据此改派 Game 的执行归属。

```text
角色上行   (game, RoleID) → Game 实例 → Role Actor 邮箱
角色推送   RoleID → 接入 Gate 实例 → 有效 SID 的下行邮箱
原会话恢复 SID → 核对原 Gate、角色及会话 → 绑定新 CID
```

另一款游戏复用标准接入时，只需定义身份、策略与业务准备。也可沿 [Pvp KCP](../../txgame/server/services/pvp/network/server.go)独立验票、恢复与追帧，直接访问已有房间，不经过大厅 Gateway 或 SID 邮箱。

<a id="role-residency"></a>
### 后续研判 · SID 结束后何时可以回收 Role

[Actor 自动回收专项](IMPLEMENTATION_PLAN.md#actor-residency)单独验证下图。当前 Role 激活后驻留至所属 ActorRuntime 关闭，GD 不引入回收协议。

```text
连接断开 → 原 SID 仍可恢复 → 换 CID，保留 Role
本地 SID 邮箱移除 → SessionDone → 仅提示已有的 Game 宿主 ─┐
无 SID 的激活或通知遗漏 → Game 本地 Otter 到期 ──────────┘
                                ↓ 两种信号共用一次资格判断
              核验当前会话、Actor 代次、新准入和已接纳工作
                ├── 已有新会话、仍在使用或无法判定 → 保留
                └── 确认可回收 → 安全退出，后续按授权重新激活
```

旧 SID 结束时，新登录可能已复用同一个 Actor。[IsOnline](adr/0004-cluster-communication.md#completion)只观察物理连接。任何单一信号都不足以授权销毁。回收不删除角色数据，也不自动改变 Game 归属。

<a id="instance-lifetime"></a>
### 资源独占后如何协调关闭

依赖图确定使用者与提供者的先后关系。跨实例的就绪、停领与等待由宿主分阶段协调。进程统一关闭，组合部署中不单独停用某个服务。

```text
启动
  选择服务 → 逐实例解析依赖和参数 → 纯构造与统一预检
  → 按依赖启动 CMod，向使用方注入能力 → Service.Init 登记方法
  → 准备通信 → 完成业务启动 → 开放业务准入 → OpenInput → 公布首次分配资格 → StartInput

正常收尾
  关闭外部新工作准入 → 通知消费入口停领，等待已领取的本地工作
  → 封闭 Actor 新准入，通知各服务后台任务退出
  → 等已开工 Handler、任务与关闭钩子实际结束，结算调用并等在途业务 RPC 响应
  → 关闭 Procedure 新根准入，等待已接纳事务与异步提交
  → 服务 Flush（含 Gate 会话退役、Login HTTP 响应）→ CMod 排水与必要写回
  → 等所需后台工作实际退出 → 正常退出确认与本代业务登记撤销
  → 全部实例完成后发布进程 Drained，Control 仍能交付确认
       ├── 外部直接终止 → 新宿主核验正常退出和旧成员缺席 → 条件接管
       └── 正常关闭 → Service.Stop → 结束宿主任务 → 逆序 CMod.Stop
```

- **终止边界**以跳过全部后续释放仍能安全接管为验收条件。Gate 的角色资格释放和 SID 退役、Game 的必要收尾都应在 `Drained` 前完成。索引式 Fusion 保留可恢复的回写责任即可，无需等待每条记录写入 MongoDB。
- **上下文**按职责分开。退出信号触发关闭，宿主为整轮工作建立独立的总期限。模组后台任务退出时，宿主根仍维持 Control。单个调用者停止等待不会取消整轮交接。
- **启动失败**时，连同已部分启动的资源一起逆序回滚。已接纳工作先结束，不能在回滚中签发正常退出确认。
- **等待与释放**按最后一次使用排序。任务处理仍需 Actor，写回仍需存储，正常退出确认仍需定位依赖。在途 RPC 保留所需资源并在正常关闭期限内完成响应交付，随后才能关闭对应传输。
- **失败与超时**沿用 [EC-08](engineering-conventions.md#ec-08)。停领、回调返回或期限到达都不能单独证明本地工作已退出。未完成时保留必要依赖并按既有预算重试。排水或持久化失败、致命退出均不确认正常交接。已发生的登记错误单独上报，不阻断必要写回。

以上为目标流程。正式切换前，运维仍按[现行退出证明](#exit-proof)判断关闭结果。

<a id="gd-cutover"></a>
### 同版换代时如何确认实体可以接管

服务与探针从同一个部署根取得不同用途的目录。以[本地制品工具](../../txgame/cmd/clusterctl/clusterctl.py)生成的 `/clusterctl/<runId>` 为例。

```text
部署根
  ├─ etcd   /instances/  → Discovery 查询本代服务实例与承载资格
  └─ Redis  /locator     → Locator 读取实体归属、Gate 绑定和正常退出证明

前一代完成排水与写回 → 签发退出证明 → 撤销登记 → Drained → 停止
                                                            ↓
同版后继实例读取原归属 ←──────────── 保留同一份定位和业务数据
  ├─ 目录有效、原实例缺席且有证明 → 按旧值解绑 → 允许首次分配的请求可重新绑定
  └─ 交接条件不满足               → 保留归属，不强制换主
```

有效目录中看不到原实例，仍须核验它的退出证明。更换前缀会绕过这一步。[新版验收](IMPLEMENTATION_PLAN.md#gd5-d4)使用同一定位空间，核对接管前的原值和接管后的业务读写，范围见 [ADR 0004](adr/0004-cluster-communication.md#cutover)。
