# tx 运行时设计

`tx` 是基于 Due 的游戏后端增强库。Due 管理原生 Gate/Node、Actor 邮箱、路由与通信；tx 补充进程能力装配、SID 邮箱、GD 存取、事务和关闭协调；游戏如何登录、怎样建角、何时结算、如何合服，由应用工程实现。本文从首次接入者的视角解释当前结构，示例使用方式见 [README](../README.md)，具体参数和低层 API 见 [参考手册](api-reference.md)。

阅读时先看“工程边界、整体链路、启动”，再按业务选择“无缓存存储”或“共享实体与事务”；部署接入统一看 [部署要求与基础设施边界](#部署要求与基础设施边界)。不要把一次发送、内存提交、Redis 热写和 Mongo 落盘理解为同一个成功边界。

Actor 寻址与正常关闭归属见 [Actor 放置](actor-placement.md)，通信 Actor 与业务对象边界见 [生命周期](service-actor-lifecycle.md)。[条件路由修正](actor-placement.md)和正常退出后的按需条件清理已接入；失联或收尾失败不触发自动改派。

## 工程与运行单位

以下工程在工作区中同级放置；树表示目录归属，不表示互相 import：

```text
workspace/
├── due-for-tx/     # tx 自主维护的 Due 主线，负责接入、Node、Actor、Registry/Locator 与通信
├── tx/             # Due 增强、SID 邮箱、事务、存储及进程装配；不实现玩法
├── txgen/          # GD/Store、cmd/调用器及配置生成；不承接运行中的存储和集群
├── txconfig/       # 策划 Excel 与组织规则；不保存运行时合服状态或部署连接信息
├── txgame/         # 活动应用范本：Login/Gate/Game/PVP/Sched、受管 GD 与 Room 玩法
├── txclient/       # 配套客户端：协议用法、业务展示与有限验收
└── txbot/          # Go 玩家核心、WS/KCP 功能验收与独立 txbench 入口
```

应用不访问 tx 私有实现；tx 不反向依赖示例工程。业务身份、合服、赛季和世界规则留在应用。客户端不维护服务端归属权威或业务存储。

应用的 `gen/` 与 `server/` 是独立 Go module；根 `cmd/` 是外部运维入口，命令的 Go 实现位于 `server/cmd/`。框架不读取 YAML、环境变量或命令行，应用将它们转换成强类型配置。

| 名称 | 生命周期与身份 |
| --- | --- |
| Server / Runtime | 一次应用启动拥有的进程运行时；正常进程运行一个统一 Server，由 Due Container 驱动进程关闭组 |
| Service | Login、Gate、Game 等子服务；同进程可组合多个，能力按声明授权 |
| CMod | 按需装配的能力模组；共享资源按进程复用，CModNode 按服务独立；不是独立部署单位 |
| Actor | 所属 Node 上按实体 ID 创建的原生通信实体；全局 UID 不重复，定位使用 UID＋服务名，有独立邮箱 |
| Session / Connection | 一次登录会话 / 该会话下的一次物理连接 |
| GD / Store | 业务数据 / 对同一数据的变更追踪视图，不是两份数据 |

服务 Context 是声明能力的视图，不代表每个子服务各建一个 Runtime。业务 Module 单例由项目管理；它可以保存配置缓存与自己拥有的资源，不因此获得分布式唯一性。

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
│   ├── runtime/          # [L2] 共享存储能力装配
│   └── fusion/           # [L2] Redis 热写与延迟 Mongo 回写
├── etcd/                 # [L1] 客户端、租约、revision、快照、Watch 和 CAS
├── sessionid/            # 独立写入发号；借用写入器，不拥有连接或成员租约
├── modules/              # 通用组件；service 子包另承接标准服务
│   ├── discovery/        # [L2] 进程成员、公开端点与租约
│   ├── rpc/              # [L2] 共享 gRPC 控制端点注册与生命周期
│   ├── actor/            # [L2] Due 原生 Call、实体生命周期与定位增强
│   ├── agent/            # [L2] 账号验票、身份契约与 Origin 策略
│   ├── msgq/             # [L2] 会话绑定、内嵌下行邮箱、Ack 裁剪与回放
│   │   └── service/      # [L4] 内嵌邮箱的生命周期与控制服务
│   ├── tasks/            # [L2] 可靠任务公开契约
│   ├── txn/              # [L2] Lockey、Procedure、Undo、同步/异步执行
│   ├── entitycache/      # [L2] 唯一实体对象、使用期、快照与回收
│   ├── writeback/        # [L2] 脏根登记、周期写回与最终持久化
│   └── control/          # 状态查询与排水协议
├── server/               # [L3] 统一服务声明、CMod 能力视图与服务级 due Node
│   └── services/msgq/    # [L4] Gate 内嵌邮箱的统一注册适配
├── runtime/              # [L3] Provider 与执行期能力，不持有第二套连接
├── internal/             # 私有实现；不是单独一个层级
│   ├── framework/        # [L3] CMod 依赖、进程装配、资源所有权与关闭编排
│   ├── instanceconn/     # [L2] 实例连接缓存与退役回收
│   └── taskqueue/        # [L2] JetStream 消费与完成语义适配
├── component/            # 横向机制：依赖图与组件生命周期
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

以 txgame 为例，先看业务流量走哪条连接。图中的 KCP 接入由应用在 Pvp node 装配。虚线为内部调用，箭头不表示全局串行或事务。

```mermaid
flowchart LR
    C[客户端] -->|HTTP 认证与选服| L[Login 服务]
    L -->|票据与 Gate 地址| C
    C <-->|大厅 WS| A[Gate node · SID 邮箱]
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
│   ├── context.go                # 服务直接声明的 CMod 能力视图
│   ├── service.go                # 各服务自己的规格、工厂与生命周期
│   ├── cmod_node.go              # 每服务独立 due Node，准备、开放与关闭
│   ├── cmod_procedure.go         # 显式选择 Procedure 及写回组件
│   ├── server.go                # Start / Run / Drain / Stop
│   └── services/msgq/            # [L4] Gate 内嵌邮箱注册，资源归统一 CMod
├── component/                    # 横向机制：通用组件依赖图及生命周期
│   └── host.go
│       └── Host                  # 按依赖启动，逆序排水和关闭
├── internal/framework/           # [L3] 共享资源与装配实现
│   ├── assembly.go               # 连接发现、存储、事务等运行时
│   ├── cmod_*.go                 # CMod 依赖与能力装配
│   ├── due_shutdown.go           # Container 只登记进程有序关闭组
│   └── server.go
│       └── Server.Start / Run    # 启动阶段、失败回滚与退出编排
└── runtime/                      # [L3] 执行期能力视图
    └── access.go                 # Provider：从操作上下文访问已绑定能力
```

`server` 统一有状态与无状态服务的声明，各服务通过 `ServiceSpec.Requires` 选择直接使用的 CMod。进程清单只登记 `ServiceRegistration`，运行参数选择本次启动的服务。未选中服务的工厂和专属能力工厂不会执行。生成数据的存储注解继续选择读写模式。

各服务自行装配服务级 CModNode，组合与拆分部署均使用独立 Due Node；关闭以进程为单位，共享资源在收尾完成后释放。当前结果见 [N3 总表](../../txgame/docs/acceptance/n3-entry-map.md)。

各服务的 `ServiceRegistration.Node` 声明 `NodeSpec{Factory, Requires, ConfirmExit}`，同时在 `ServiceSpec.Requires` 声明 `CModNode`。`NodeFactory(Context, NodeIdentity)` 接收框架分配的 NID 和逻辑服务名，原样传给 due；业务不拼接身份。工厂只创建 Node，Registry、Locator 等借用资源仍由所属 CMod 关闭。`Context.CModNode()` 只返回当前服务的 Proxy，不授予生命周期控制权。原进程级 `Builder.CModNode` 已移除。

```text
登记服务清单 → 选择服务 → 解析 CMod 依赖
  → 每个选中服务的 Node 工厂 + Init（尚未监听）
  → 各服务 Factory / Init（只绑定自己的路由）
  → 各 Node Open / Start（各自监听，均只执行一次）
  → 每个服务 Start → 开放服务业务准入

Login 单启       → 只启动 HTTP，无 Node
Game + PVP       → due-node:game 与 due-node:pvp → 两个独立端点
绑定失败         → 启动回滚 → 销毁已准备的 Node → 返回原错误
```

每个逻辑服务拥有独立 NID。实体归属由 Due Locator 保存，不再从 Slot owner 推导；注册、路由与位置缓存由 Due 管理。同 Node 可进入本地原生邮箱，跨 Node 的 Tell/Call 统一经过 Due，包括同进程组合部署。

```text
Role actor Handler / Game node → UID + PVP 服务名定位 NID
  → 生成 Client / Due 调用 → 目标 Node → 原生 Room actor
  ← Call 结果             ← 业务处理
```

没有 Node 的 Gate 使用真实 Gate 的原生 Route/Linker；Call-only 调用方仅借 Transporter，不创建隐藏 Node。发送前旧端点缺失可有限重新定位，发送后不重投。

`CModOpener.Open` 为通信模组提供绑定后的开放阶段。Node 在此发布完整路由集合，服务的 Start 可使用已启动的 Node。服务需要在开放通信后执行必备加载时，Handler 仍应通过本服务 Admission 拒绝未就绪请求。单个 Actor 可由本代句柄请求停止。Node 关闭时统一停止其余实例并等待实际退出。

统一装配复用 `internal/framework` 的依赖顺序和启动回滚。`Run` 等待退出触发后，将整个进程的有序资源组交给 due Container 关闭；不会再次启动服务，也不会将同一 Node 和存储单独登记给 Container 并行销毁。txgame 使用统一 `server/` 和服务级 Node，组合与拆分部署沿用相同通信路径。

### Container 关闭与数据所有者

```text
进程 Run          due Container        tx 进程关闭组         服务与共享资源
   │                    │                    │                      │
   ├─退出触发──────────→│                    │                      │
   │                    ├─Close 一次────────→│                      │
   │                    │                    ├─关全部服务新准入─────→│
   │                    │                    ├─等可靠任务、Actor────→│
   │                    │                    ├─取消任务、等原 Hook──→│
   │                    │                    ├─等共享 Procedure────→│
   │                    │                    ├─服务 Flush、WriteBack→│
   │                    │                    ├─成功后关闭资源───────→│
   │←───────────────────具体结果，最终失败由入口非零退出──────────────┤
```

停服以进程为单位，同进程所有服务一起停止准入和收尾；需要单独启停则分进程部署。服务级 Node 仍保留各自身份和端点，但不提供 `StopService` 或按 Actor 类型独立排水。Container 只登记一个进程关闭组，不登记裸 Node 与存储让其并行销毁。

先停止并排空已领取的可靠任务，保留其 Actor 投递能力；再等待 Actor 工作、服务后台任务与原 Hook。全部服务复用进程 Procedure Runtime 的受限 Executor，不设服务级 `txn.Scope`。共享事务排空后才允许任一服务最终 Flush，再排空 WriteBack，最后按依赖顺序释放资源。各服务仍自行维护业务数据收尾逻辑，Mongo CMod 只管理存储连接。

旧交接入口已删除。进程关闭按完整 Node.Close、Procedure、最终写回、正常退出确认和注销的顺序执行；失败阶段保留依赖，启动回滚仍使用依赖图。

`CModQuiescer` 将关准入和等待分开：`Quiesce` 确认 Node 已 Hang，`WaitQuiesced` 等原 Close Hook 和已开始任务结束。中间允许各服务及 Actor 释放自己的执行资源，避免 Node 等 Actor、Actor 又等 Node 的关闭环。Node 原 Close 只调用一次；之后才执行服务 Flush、Procedure 写回及逆依赖 Stop。

due 的 Node/Gate Destroy 不返回注销错误。txgame 由共享 Registry 适配记录 `Deregister` 的原始错误与节点身份，CModCluster 实现 `CModShutdownReporter.ShutdownError()` 供 tx 在本次关闭或回滚返回前汇总。该接口只读已发生的结果，不等待、不做 I/O、不触发注销或重试。即使业务 Flush 失败而没有进入 CMod.Stop，也保留已经发生的注销错误；尚未调用的注销不伪造结果。

一次 `Stop` 的所有阶段共用 `runtime.lifecycle.drainTimeout` 与调用方期限中较早的绝对截止时间。WriteBack 最多三轮、间隔沿用 `FlushInterval`，且还受 `ShutdownFlushTimeout` 限制；已确认记录移出 pending，失败记录保留。应用独占数据的重试属于其 Flush，Mongo CMod 只管理连接。最终错误包含组件、记录、尝试次数和底层原因；Fusion 成功仍只表示 Redis 写入及延迟任务发布，不表示 Mongo 投影完成。

Container 的 `etc.shutdownMaxWaitTime` 是它自己的等待上限，不能替代上述工作期限。Container 先到期并调用 Destroy 时，进程关闭适配器只等原 Close，不能再次排水或提前销毁存储。即使 Container 返回，Run 也等待原 Close 的结果再交还入口。Run 与外部或致命退出触发的 Stop 共用同一轮关闭；加入已有关闭时，等待不因工作期限到达而提前结束，原工作仍使用自己的总期限。这里保证的是 tx 持有的存储与依赖；due 自身的全局模块仍遵守 Container 的清理契约，不把该保证扩展为延后 due 全局清理。期限是协作取消，不是强杀协程；下层 I/O 必须响应期限，已经进行的调用实际返回前不释放依赖。最终失败的未确认数据和依赖保留到失败退出，进程退出后内存数据可能丢失，不提供 WAL 或无限重试。

普通 Tell 在停服时不保证尚未开始执行的消息继续执行，也不自动重投；已开始 Handler、已接纳 Procedure 和待写数据保持排水边界。会话控制、可靠任务的确认契约不因此改变。应用自己的后台任务与业务实例收尾由服务 Flush 负责。

`GeneratedData(data.DefaultTypeRegistry())` 只登记类型元数据，供 Mongo 索引和 Fusion 变更解码等能力使用；通用接口是 `meta.TypeRegistry`。它不绑定 Reader，不启用存储 CMod，也不在关闭时清理生成包全局变量。默认 `Find/Snapshot` 从显式 ctx 的 Provider 取得存储能力；独立工具需要自选资源时使用显式 `Load*(ctx, reader, ...)`。

| CMod | 强依赖 | 说明 |
| --- | --- | --- |
| RPC、RedisStorage、MongoStorage | 无 | 连接与资源只创建一次 |
| Discovery | 无 | RPC 已启用时在其后启动 |
| SessionID | Discovery | 借用共享 etcd 连接发号，由框架核对准入与身份有效性 |
| Actor | RPC、Discovery | 本地宿主及远端通信、归属接线 |
| TaskQueue | Actor | 任务消费复用 Actor 完成语义 |
| FusionStorage | RedisStorage、MongoStorage | 内部组合热写与延迟任务 |
| Node | 工厂显式声明 | 全部服务绑定完成后统一开放；每进程创建一次 |
| Procedure | 无内置存储强依赖 | 事务执行器及提交参与者；存储仍由服务显式选择 |

`Requires` 递归启用依赖；`After` 只约束已选能力的顺序。间接启用不授予当前服务直接访问权，例如只声明 Fusion 不代表可以自行取得 Redis 命令客户端。完整服务注册表保留远端 Actor 类型，`RunOptions.Services` 只决定本进程启用哪些服务。

内建 Fusion 分发器、回写调度器及 Redis/Mongo 健康探测均登记到所属 `CModContext.Tasks()`。启动失败的逆序回滚先取消并等待当前组件工作实际退出，再关闭其依赖；等待超时保留组件与连接供后续有限重试清理，不能因为进程根任务稍后才取消，就提前关闭后台工作正在使用的存储。

Procedure 对 Redis、Mongo、Fusion 都声明弱顺序依赖，保证已选存储先于写回组件启动；不会因此启用未选择的后端。共享 GD 的生成描述在查询、快照和创建/删除前检查调用服务声明的存储能力，缓存命中与冷加载遵循同一规则；检查只读进程内能力，不创建 Reader 或访问存储。

```text
应用解析配置、选择服务
  → Builder：生成类型目录 + ServiceRegistration + Setup
  → 校验配置/依赖图 → 启动选中 CMod 与共享连接、校验消费者静态契约
  → Setup 绑定应用入口 → 服务 Factory / Init：模块与 Handler 装配
  → RPC/控制监听、进程发现 Running
  → 可选 Service.Start：必备 Actor 加载与就绪等待
  → 检查启动错误 → 开放业务准入，子服务 Running
  → 启动可靠任务消费 → 再确认无启动错误，Start 成功
```

`Start` 负责启动并返回，`Run` 等待调用方取消或框架致命错误，再由 due Container 执行一次进程有序关闭。数据所有者负责有限写回重试，入口不重新执行整轮排水。直接使用 `Start` 的调用方需要自行安排 `Stop`，包括启动失败但回滚尚未完成的情况。

启动阶段的致命错误会取消启动操作并阻止成功收尾；RPC/控制面 Serve 非预期退出交给 Server 处理。失败只清理已取得资源，不恢复部分服务。准备消费者不领取任务，消费保持在业务就绪之后。

txgame 的 Gate node 持有 due 监听器和玩家连接。Gate 排水取消连接上下文，等待 due Gate 关闭及会话协程实际退出，再释放会话路由、发送器和内嵌邮箱。等待超时保留资源供重试。

进程发现 Running、子服务 Running 和实体已激活分别判断。服务 Init 完成 Kind 与共享方法装配，Start 不能等待尚未开放的普通业务入口。

Setup 将 `Context.Runtime()` Provider 绑定到项目 `db`、Actor 调用等入口；Handler 不保存装配 Context。Handler 外的应用适配层创建操作范围，业务 GD 查询显式沿用 ctx，Procedure 内使用 `tx.Context()`。取消和期限是执行边界，不是“传了 ctx 就自动进入事务”。

```text
Handler 边界：消息 Context → 有期限的操作 ctx
  → Module：沿用 ctx → 生成 Find / Snapshot 或远端调用
  → Procedure：派生事务 ctx → 共享锁与对象登记
  → 返回响应 → 结束操作范围
```

纯计算无需无用途 ctx；后台工作不能保存已结束的请求 ctx。完整用法见 [运行时访问](runtime-access.md)。

## 服务发现与 Actor 放置

```text
tx/
├── modules/actor/                  # [L2] Due 增强，不维护第二套邮箱或成员目录
│   ├── location/location.go        # 首次绑定、正常退出确认、旧绑定条件清理
│   ├── lifecycle/entities.go       # 原生 Actor 按需创建与显式销毁
│   └── call/call.go                # 内部 Call 的完成关联
├── server/cmod_node.go             # [L3] 服务级 Node 装配、完整关闭与退出登记
└── modules/discovery/              # [L2] 进程成员、公开端点与发号依赖

Due Registry                       # Node 的 NID、地址、状态
Due Locator                        # UID + 服务名 → NID；绑定与成员租约分离
Due Node / Actor                   # Route 分派、串行执行与原生生命周期
```

### 运行身份与 SessionID

每次启动生成 `AppID-UUID` 形式的 InstanceID，同进程组合子服务共用，业务按不透明身份使用。Discovery 为成员登记保留独立租约；不再分配 work slot。新 Session 由完成选角的 Gate 调用原有 `CModSessionID().AllocateSessionID(ctx)`，每次独立 Put 并使用成功响应的 etcd revision；编号不编码 InstanceID、时间或逻辑槽位。

SessionID 保持 `0 < id <= 2^53-1`，可由 JavaScript 安全整数表示；它不是连续业务序号，也不保证并发响应按编号顺序到达。取消、错误、范围越界或返回前身份失效均不返回成功编号，允许已写入但未返回的编号形成空号；不预取、不自动重试或降级发号。单次写入失败不代表 Discovery 已失去租约。同 Session 断线恢复沿用原编号和既有 Seq/Ack 契约。

框架持有进程级 etcd 客户端，Discovery 通过 `NewRuntimeWithClient` 借用，发号器通过最小 `RevisionWriter` 借用。先停止借用者再关闭连接；独立使用 `discovery.NewRuntime` 时仍由该 Runtime 创建并关闭自己的客户端。

将规范化的 Discovery `Prefix` 去掉 `/instances` 后记为 `R`，同一环境全部 Login 覆盖固定短值到 `R + "-session-ids/issuer"`，不为每个 Session 建键、不挂成员租约。例如 `/txgame/local/instances` 派生 `/txgame/local-session-ids/issuer`；该键位于 `/txgame/local/` 的成员 Watch 域之外，发号不会触发目录刷新。

```text
进程启动 → AppID-UUID → 成员租约注册 → 服务启动钩子成功 → 开放 Login 发号
新 Session → 核对准入与身份 → 独立 Put → 检查 revision、取消和身份 → 返回编号
正常关闭 → 关闭准入并取消在途发号 → 完成排水与必要写回 → 登记正常退出确认
         → 注销成员并 Revoke → 关闭共享 etcd 连接
```

首次从旧拼号算法切换须统一停止旧 Login 发号、结束旧会话并使旧票据失效后重新登录，不承诺两种算法混部互斥。此后同一算法下重启不重置 revision。保留有效 Session 的 etcd 快照恢复或集群重建必须保证 revision 高于此前发号上界；无法证明时先使旧会话/票据失效。删除发号键不会重置集群 revision，也不能充当恢复安全证明。ACL 和备份要求见 [API 参考](api-reference.md#服务发现)。MVCC 历史由 etcd 运维策略管理，tx 负责目录 Watch 的失效与快照恢复，业务不参与清理；配置与维护边界见 [etcd 使用与维护](api-reference.md#etcd-使用与维护)。

### Actor 归属与目录

Due Registry 保存服务级 NID、端点与状态，Locator 保存 UID + 服务名到 NID 的绑定。首次绑定、正常退出确认和条件清理见 [归属契约](actor-placement.md)。不再维护 Slot、Generation 或 MainServerID 共节点策略；容量筛选后置。

```text
应用装配授予定位权限 → 生成引用按实体 ID 调用 → Resolver 解析本次 NID
  ├─ Authority 直接查 Locator 和 Registry
  └─ Resources 借用本地 Node 视图
```

[定位接口](../modules/actor/location/resolver.go)只向生成代码暴露本次请求需要的信息。是否允许首次绑定由传入的函数决定。两条路径在仅查询时的旧绑定清理规则不同，见[权威定位决策与代码](actor-placement.md#权威定位如何判断能否换宿主)。

```go
type Resolver func(ctx context.Context, uid int64, service string) (string, error)
```

## Actor 创建与明确回收

```text
tx/modules/actor/
├── lifecycle/entities.go   # 宿主核验与冷访问权限
│   ├── Lookup              # 只查已有实例，冷路径核验后复查
│   └── Activate            # 授权入口按需激活，返回本代句柄和新建标记
├── call/call.go            # 单次调用完成与等待取消
└── location/location.go    # 借用 Due 目录，不另建缓存

due-for-tx/cluster/node/
├── actor_kind.go           # 静态方法、实例表和显式玩家绑定
└── actor.go                # 本代邮箱、执行、停止与退出确认
```

[Actor 内核与实例生命周期](adr/0003-actor-runtime.md)约定启动前装配共享方法。`Context.Next` 按已认证 UID 查 Role，或按玩家绑定查本代 Room。普通上行和内部 Tell 不冷建。内部 Call 按实体 ID 定位，由应用决定只查或允许激活。房间只有内部 Create 能冷建。停止使用本代 `RequestStop`，外部可等待 `Done` 确认实际退出。

Role 按需创建并驻留至 Node 关闭；离线操作完成或 SID 结束不自动回收。Gate 本地邮箱与绑定清理不依赖 Game。Room 正常结束在 KCP 终局发送与连接回收完成后显式请求销毁；PVP 进程关闭则先等待 Actor，再由业务 Flush 结束对局。不保留 idle/timer/pending、资源引用计数或旧 Closing 状态机。回收允许丢弃未开始普通消息；已开始 Handler、Procedure 和写回边界保持。

Actor.Destroy 不销毁业务实例、不清 GD 缓存或实体归属；后续由明确准备入口校验业务状态并取得激活。完整契约见[服务与 Actor 生命周期](service-actor-lifecycle.md)。

## RPC 与内部调用

```text
tx/
├── modules/rpc/host.go              # [L2] 共享 gRPC 控制端点
│   ├── Registrar                   # 服务只借协议注册与端点读取
│   └── Host                        # 装配层拥有监听、启动与关闭
├── modules/msgq/control_client.go  # [L2] 仅撤销/检查已有 Gate 会话
└── internal/instanceconn/          # 控制连接缓存、实例轮换及关闭
```

业务调用使用生成 Client/Ref 和 Due 原生 Node/Transporter。旧通用 Delivery/Result、TellStream/CallStream、发送队列与池化客户端已退役；CModRPC 不再暴露 Client 或自动创建 Sender。共享 Host 仍承载跨 Gate 会话控制，不与 Due 业务收发并行维护一套协议。

| 入口 | 同 Node 目标 | 跨 Node（含同进程） | 等待到哪一步 |
| --- | --- | --- | --- |
| Tell | 本地邮箱 | due Node 定向投递 | 不等业务执行，不证明远端接纳 |
| Call | 本地邮箱并等待结果 | due Transporter 的 gRPC Call | 同步等待 Handler 结果 |

大厅上行经 Due Gate 原生 Route 到目标 Node，战斗上行经应用装配的 KCP 入口直达 Pvp node。两者通过生成分派进入 Entities 管理的原生 Actor。内部 Tell 使用 Proxy.Deliver，Call 使用生成 Client 和共享 Transporter；无 Node 的 Gate 不创建隐藏 Node。普通请求失败不重投，取消只结束调用方等待。旧 CModActorRouting/CModActorReceiver 接口已删除。

```text
生成引用的方法调用 → 校验目标 UID，按 ID 解析宿主或使用显式 NID
  ├─ 目标解析失败 → ResolveError，未发送
  └─ 已确定宿主 → 编码请求，按接口模式执行
       ├─ Tell → Proxy.Deliver → 目标 Actor 邮箱，不等业务结果
       └─ Call → Transporter → 目标服务 → Actor Handler → 返回结果
                    └─ 发送后等待超时 → 执行结果未知，不自动重投
```

**定位失败的识别。** 在返回 `error` 的业务方法中，用 `errors.As` 区分生成引用的定位错误，再用 `errors.Is` 检查取消等底层原因。其他错误可能发生在编码、传输或业务处理阶段，仅凭超时无法判断能否撤销占位。参见[建房清理示例](../../txgame/docs/design.md#示例的实体归属与启动边界)。

```go
var target *location.ResolveError
if errors.As(err, &target) {
	return fmt.Errorf("定位 %s/%d 失败: %w", target.Service, target.UID, err)
}
return err
```

当前原生装配中，共享 CMod 持有 Registry、Locator 与 Transporter；NodeSpec.Factory 直接借用资源，生成代码登记业务 Route 和服务方法。
CModActorRPC、CModActorLocation、BindActorNode 和旧宿主的服务级传输视图已经删除。原生 Node 不再自动挂接旧 ActorRPC 封套与宿主控制端点。

```text
tx/
├── server/cmod_node.go              # 服务级 Node 生命周期与退出确认
└── modules/actor/
    ├── lifecycle/                  # 原生 Actor 按需创建与显式销毁
    ├── call/                       # 原生邮箱内执行与单次 Call 结果关联
    └── location/                   # Locator 首次绑定与正常退出后的条件清理
```

应用通过 NodeSpec.ConfirmExit 登记退出；完整 Node.Close、必要写回和服务收尾先完成，失败保留依赖。
旧 Slot/actorhost、激活控制和归属失效通知已删除；成员发现、发号、通用排水控制及 JetStream 保留。有效断言迁至原生 Node、成员 Watch 和可靠任务入口，见 [N2 当前能力证据](acceptance/due-n2-capability-evidence.md)。

普通业务 RPC 仅保留 Tell 与 Call，生成方法通过注释标明模式。Call 的取消或超时只结束等待，不撤销已接纳业务，也不证明没有执行；结果契约见 [内部 Call](../modules/actor/call/call.go)。会话控制确认和可靠任务属于各自协议，不因业务接口收敛而删除。

正式内部传输已使用 due 的节点投递与服务 Call，再由接收适配交给同一 due Actor。due 的 Tell/Call 使用不同入口，不承诺混发全序；存在业务依赖时等待前一次 Call 完成，不新增跨入口排序器。

接收准入包装只登记到 `next.Deliver` / `next.Call` 返回。如果实现入队或启动后台工作后返回，后续工作由接收队列或目标宿主管理排水，不由包装器自动追踪。长流的单向提交在读取循环内顺序调用，独立结果调用可并发；具体 SPI 不能被统一理解为串行业务执行。

客户端、内部 Call 与可靠任务分别通过原生 Route、生成 Client 和任务 Handler 接入；响应与确认由对应入口负责，不使用旧 Actor Delivery/Result 封套。

等待超时不能证明远端未执行；不自动重投。Handler 内同步等待会占用当前 Actor 处理，后台任务应由业务模块独立管理，完成后投递独立事件。框架不保证不同 Actor 产生的 Accepted 与完成通知的全局先后。

## 客户端协议与 Gate node

```text
workspace/
├── tx/
│   ├── protocol/           # [L0] CommandHash、不透明 SessionIdentity
│   └── modules/agent/      # [L2] 账号/恢复身份与 Origin 契约
└── txgame/
    └── server/gen/cmd/     # 活动示例生成 DTO 与描述表
```

命令标识是消息名的固定 32 位哈希，由 txgen 生成完整描述表并检查本次输入碰撞；不使用人工消息号池或服务号段。Gate node 根据原生 Route、已认证 UID 和 Due 绑定转发；目标 Node 通过 `Context.Next` 查本地实例或显式玩家绑定。Gate 不从业务正文提取 RoomID 来定位，也不解析业务 BON；命令名不在 BON 正文重复传输。

### 签票、接入与业务初始化时序

txgame 的 Gate 复用 Due 原生连接和 Route，应用只增强账号控制与 SID 生命周期。图中 Gate 和本地 SID 邮箱同进程。Ready 等待本地接纳和内部角色准备成功。其后的大厅业务响应经邮箱下行。

```mermaid
sequenceDiagram
    participant C as 客户端
    participant L as Login 服务
    participant A as Gate node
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
    A-)G: Due Route、Context.Next 按 UID 查已有 Role
    G-)A: Due Response / Push / 频道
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
    ├── control_client.go           # 跨 Gate 撤销控制，不持有业务发送队列
    ├── admission.go                # 角色准入、票据水位和撤销协调
    ├── admission_client.go         # 角色级查询/退出，不为离线退出分配新 owner
    ├── role_lifecycle.go           # 替换期间保留归属，正常关闭后条件释放
    └── session_redis.go            # 准入 CAS 与角色、会话归属存储
```

项目接入 SPI 见 [agent/types.go](../modules/agent/types.go)。Gate 通过本地客户端取得已接纳的单会话句柄，使用它读取、确认、续期、解绑或终止当前接入。[会话客户端](../modules/msgq/client.go) · [本地接入句柄](../modules/msgq/local_session.go)

`Server.SessionDone(sid)` 供 SID 资源所有者观察本地邮箱移除：同 SID 短断/换 CID 沿用同一信号，退出、过期、淘汰和 Stop 时关闭。信号不代表 Redis 清理成功或物理连接退出；正式 Gate 按 SID 生命周期清理订阅与 Due 绑定资格，关闭依赖前等待本地收尾。Role actor 的驻留不依赖此信号。

txgame 的 `services/gate/Network` 接入 Due 原生连接回调：控制 Route 处理账号、恢复、Ack 和退出，已就绪连接的普通帧交还 Due 分派。每个接入持有本地邮箱句柄并启动下行读取；断链解除 CID，保留有效 SID，主动退出终止 SID。

账号握手先返回 AccountReady；RoleLogin 或恢复握手的接入结果为 Ready、HandshakeRejected 或 SessionEnded。它们由 Due 控制 Route 表达。拒绝响应不携带内部错误文本；Ready 前断开而没有明确控制响应时结果未知，客户端不据此自动重投。具体 Route 值由应用协议维护。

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
        B->>A: 精确终止旧 RoleID/SID
        A->>A: 关闭旧接入并结束旧邮箱
        A-->>B: 终止完成
        B->>R: 为当前 Gate 建立新归属与绑定
        B->>B: 本地接纳，等待 Role.Enter 成功
        B-->>C: Ready 返回新 SID
    end
```

此图描述旧 Gate 在线时的跨实例替换。旧进程崩溃、角色归属租约到期后，新票据可按准入记录的原值条件认领角色；旧 SID 的缓冲随旧进程结束。

签票不占位。较新票据被接纳后，较早票据不能首次接入或抢回；非强制拒绝不推进水位、不改变旧会话。`TicketOrder` 是应用签入票据的独立顺序字段，txgame 在 Login 签票时单独取 etcd 发号值；通用 SessionID 仍是不透明身份。首次接入受 `ExpiresAt` 限制，恢复受当前许可和原邮箱约束。逻辑退出清除当前 SID，但保留已接纳水位，不能随邮箱删除让旧票复活。

### SID 邮箱的核心收益与恢复边界

保留 SID 邮箱、客户端累计 Ack 和原 SID 短断回放。它们共同提供独立于物理连接的增量消息连续性，不只是省去一次登录：例如玩家从 5G 切换到 Wi-Fi 后，在原 SID 仍有效的前提下，客户端可以接续已处理的消息进度，减少每个功能单独查询状态、重建订阅和拉取快照的恢复代码。该能力是明确保留的框架职责，不因减少 Due fork 差异文件数而取消。

SID 邮箱与 WebSocket 发送缓冲是两层不同的缓冲。业务消息进入 SID 邮箱后获得下行序号；写入 WebSocket 成功只表示传输侧接纳，不表示客户端已经处理，也不触发邮箱裁剪。

```text
Gate node 内嵌 SID 邮箱：保留未被客户端累计 Ack 确认的消息
    └─发送 → 当前 WebSocket 缓冲 → 网络 → 客户端完成按序处理
                                                   └─累计 Ack → 校验当前 SID/CID → 裁剪邮箱

旧连接失效 → 新 CID 恢复原 SID → 从有效 Ack 之后按序回放
```

新连接不能读取旧 WebSocket 缓冲。消息即使已经进入旧连接缓冲但未到客户端，仍可从 SID 邮箱重新发送；客户端已经处理而 Ack 尚未到达服务器时，消息仍可能被重复发送，客户端须按同一 SID 的下行序号去重。累计 Ack 表示已完成处理的连续进度，不能只因收到字节或最高序号就提前确认。

恢复保证受以下边界约束：

- 消息须已成功进入 SID 邮箱；进入邮箱前的发布失败或投递结果未知不由回放补救，也不据此重投业务请求。
- 原 Gate node 仍持有有效 SID 和未确认积压；单 SID 的 1024 条／1 MiB 上限、实例预算及淘汰规则保持不变。
- 恢复须通过原会话授权，使用当前有效接入；旧 CID 的迟到 Ack 不得裁剪新接入的积压。跨 Gate 顶号产生新 SID，不继承旧邮箱。
- 客户端须保留与 Ack 对应的本地状态和处理序号。服务器已裁剪的消息不能靠回退 Ack 取回；客户端进程重启或本地状态丢失后，应重新登录并恢复业务状态。
- Gate node 重启、SID 过期或结束、缓冲溢出及预算淘汰后，旧 SID 不再可恢复，客户端走新登录与业务快照、历史查询或订阅重建。

因此，业务恢复能力仍须存在，但普通短断不必总走完整状态重建。SID 回放不替代持久化、Procedure 或可靠任务，也不承诺业务请求恰好执行一次、Gate 崩溃后消息不丢失；已发送上行的执行结果未知时，仍由业务状态查询或既定幂等流程确认。

### 断线与恢复时序

```mermaid
sequenceDiagram
    participant C as 客户端
    participant A as Gate node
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
    participant A as Gate node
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


恢复后的 Ready 只表示原会话重新绑定连接，之后继续接收邮箱内未确认下行；txclient 不会因重连再次自动发起建角或进入角色请求。业务需要重新拉取状态时由应用显式发起，不能把结果未知的旧上行当作恢复任务重投。强制借号或本人顶号建立的是新 SID，Ready 后沿各自应用的新登录初始化流程执行。

离线退出只查询既有归属。`LoggedOut` 只能在精确 SID 终止成功后发送；通信错误或未收到该帧时结果未知。

Gate 内嵌邮箱关闭先封住 Init/Restore，撤销有效接入并等待精确关闭确认，之后按完整 owner 身份条件释放角色归属，并清理成功释放项的邮箱；释放失败项保留供重试。撤销未确认时返回错误并保留必要状态，沿现有有界关闭规则处理，不增加自动故障接管。低层 MsgQ 多 Session 能力独立保留，示例通过验票后的 `AuthResult.Admission` 选用独占策略。

| 值 | 权威位置与用途 |
| --- | --- |
| 请求 Seq | 客户端分配，Due 原样关联请求与响应；不作为业务幂等键 |
| DownSeq | Gate SID 邮箱分配，标识该 Session 的下行顺序 |
| 客户端 Ack | 已处理的最大 DownSeq，经当前 SID/CID 校验后裁剪邮箱 |
| 内部 Call 关联标识 | 关联相应调用结果，不用于 SID 下行排序或裁剪 |

正式 Gate 不维护上行重投队列或按请求 Seq 去重的第二套执行器。回放信封保存独立 DownSeq 和完整原业务帧（含 Route/Seq）；不同 Node 的下行按实际进入 SID 邮箱的顺序编号，不承诺跨实体响应按上行发起顺序返回。

## Gate 内嵌邮箱与业务下行

每个有效 SID 在归属 Gate 的内存中维护独立的 DownSeq、累计 Ack 和未确认队列。Redis 保存短期会话绑定、角色归属和准入记录。新登录经独占裁决后在接入 Gate 建立新 SID；恢复要求原 Gate 仍持有原 SID，校验角色与最后 Ack 后绑定新 CID。Gate 完成本地接入后才发送 Ready。

```text
Game / PVP
  → Due Response / Push / 频道或组播 → Gate 下行委托 → 本地 SID 邮箱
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

业务发送、用户定位与连接由 Due 管理；Gate 委托在查找物理连接前将托管下行交给 SID 邮箱，无 SID 的集群单播及订阅拒绝，批量收件跳过且不回退 socket；Gate 本地登录控制响应独立直写当前连接。借用编码缓冲在入邮箱时复制，不能持有 Due 缓冲的释放权。频道订阅随 SID 保留到会话结束，短断不退订；批量部分溢出仅结束受影响 SID，不重投健康会话。

普通断线仅解除 CID 绑定。新 CID 恢复时若旧句柄刚被移除，Gate 会复核接入记录。只有记录明确显示该旧 CID 已解绑，才按已完成解绑继续；记录仍显示在线时，恢复返回错误。在线退出由本地句柄精确终止当前接入；跨 Gate 顶号和离线退出按已有角色 owner 与指定 SID 调用 `TerminateLogicalSession`。原 Gate 撤销匹配接入后确认，新 Gate 才能继续顶号。结果未知时保留原有错误语义。

远端开邮箱、MailboxStream、Downlink 及 PublishBatchStream/Sender 已退役。当前远端仅保留已有会话撤销/检查的 SessionControlService；订阅、广播、频道和组播均走 Due 到本地邮箱。旧容量和性能结果保留在日期化报告，不能直接代表当前方案。活动示例单 SID 上限为 1024 条 / 1 MiB，另有实例预算和回收水位。

## 可靠任务

```text
tx/
├── modules/tasks/                         # [L2] 应用可见的可靠任务契约
│   └── tasks.go
│       ├── Publisher.Publish              # 等待持久发布确认，不等待业务完成
│       ├── Message / Handler              # UID、业务名、载荷与应用执行回调
│       └── Config                         # 绑定预建的流、durable 与恢复资源
└── internal/
    ├── taskqueue/                         # [L2] JetStream 消费适配
    │   ├── worker.go
        │   │   ├── Prepare                    # 静态校验，不领取任务
    │   │   ├── PreparedConsumer.Start     # 业务准入开放后开始领取任务
    │   │   ├── Processor.Process          # 应用回调、续期、成功 ACK 或永久拒绝转死信
    │   │   └── Worker.Drain               # 停止领取并等待回调，不代表全部业务成功
    │   └── recovery.go
    │       └── Recovery.Process           # 耗尽通知：转死信、删源残留、确认通知
    └── framework/cmod_tasks.go            # [L3] 发布连接、消费启停与 Actor 关闭顺序
```

```text
业务发布 → JetStream 持久确认
  → durable 消费 → 调用应用 Handler（应用按需执行原生 Actor Call）
  → 业务成功返回 → ACK
  → 失败 / 未知 → 不伪装成功；按队列策略重投或转死信
```

发布超时或连接错误可能发生在持久写入之后，不能据此推断任务未发布。`Publisher` 不自动按业务身份去重；业务主动重发和消费重投都需要幂等约束。

同实例任务仍先进入 JetStream，不绕过持久入口。ACK 表示消费业务返回成功，不证明 Fusion 已写 Mongo；业务幂等、补偿与跨记录一致性仍由应用定义。队列不自动创建或修改生产共享流。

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
    ├── runtime/                        # [L2] 共享存储资源装配，区别于顶层 runtime/
    │   ├── runtime.go
    │   │   └── Runtime
    │   │       ├── StartRedis / StartMongo / StartFusion # 建立连接与组合策略
    │   │       ├── ChangeWriter         # 按元数据选后端并检查健康状态
    │   │       └── CloseRedis / CloseMongo # 由宿主在依赖工作退出后关闭连接
    │   └── workers.go                  # 启动 Fusion 后台工作、排空本地待发布登记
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
| Fusion 保存 | Redis 热写 + 本地延迟发布登记；不等任务持久发布或 Mongo 回写 |
| Procedure/WriteBack | 内存提交 + 待写登记；随后才经过所选存储路径 |

应用 `txruntime.Create/Save/Remove` 与底层 `storage.Create/Save` 不是两套可互换的业务入口：前者按执行上下文和共享对象约束选择路径，后者只操作显式传入的 Store/Writer，不建立 Procedure、缓存或记录锁。

```text
应用 GD 写入口
  ├─ 同步 Fusion 根 → Procedure 内 Find + Store / 条件 Create → 提交到数据 Redis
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

写回关闭由宿主按依赖关系编排，不由 `Manager.Shutdown` 包办：

```text
业务入口关闭、已接纳业务与独占数据收尾
  → Procedure.Drain：关闭新根准入，等待已接纳事务及后续工作
  → WriteBack.Shutdown：反复 Flush，直到 pending 为空
  → 使用 Fusion 时：DrainDelayTaskDispatcher 发布完本地待发登记
  → 宿主停止并等待所属后台任务实际退出
  → 关闭存储连接
```

单次 `Flush` 成功不保证并发新增的 pending 已刷空；`Shutdown` 成功也只达到所选 Writer 的完成边界。失败保留待写对象及依赖，沿用宿主有限重试；取消或超时不强制终止底层 I/O，不能提前释放资源。完整关闭阶段见下节，接口见 [WriteBack Runtime/Manager](../modules/writeback/manager.go)与 [Fusion 后台入口](../storage/runtime/workers.go)。

## 排水、正常退出与故障

```text
tx/
├── internal/framework/shutdown.go   # [L3] 进程级排水、最终写回和依赖关闭
├── server/cmod_node.go              # [L3] 原生 Node.Close、正常退出确认与 Destroy
├── lifecycle/                      # 准入、任务计数和取消等待
└── modules/control/                # 状态查询与排水控制
```

```text
关闭服务外部准入 → 排空已领取 JetStream 回调（保留 Actor 调用能力）
  → 通知 Node 关闭、服务任务退出 → 等完整 Node.Close
  → 排空已接纳 Procedure → 服务 Flush → CMod 最终写回
  → 服务 Stop → 正常退出确认 → 注销成员、关闭共享连接与存储
```

停服允许丢弃尚未开始的普通 Tell；已开始 Handler、Procedure 和待写数据必须完成。独立节点排水不承诺整个跨节点调用链成功；可靠任务仍依赖业务幂等与 JetStream，不增加普通请求重投。

总期限到达不证明原 Hook 已退出。未完成阶段保留数据、任务和存储依赖；写回有限重试，最终具体错误传回入口并非零退出。完整 Node.Close、最终写回与服务收尾成功前不登记正常退出确认。

控制面 drained 只表示入口排水，不代表最终写回和完整 Stop 成功。旧槽位创建、交接与晋升入口已经删除。启动回滚、致命身份丢失不登记正常退出；没有正常退出确认的旧绑定不自动改派。


### Due 服务级 Node 的关闭接线

```text
tx/server/cmod_node.go                 # 服务级 CModNode，仅持有一次原生 Close
├── Quiesce                           # 启动 Close，确认 Hang
├── WaitQuiesced                      # 释放本地绑定等待，等完整 Close
├── ConfirmExit                       # 整个进程正常收尾后登记 NID 退出
└── Stop                              # 完整 Close 后 Destroy

tx/internal/framework/
├── shutdown.go                       # 进程准入、任务、最终写回和资源释放排序
└── cmod_host.go                       # 正常收尾成功后转交 Node 的退出确认
```

```text
关业务准入 → Node.Close / Hang → 服务任务退出
  → ReleaseNodeBindings（Redis 绑定仍保留）
  → 等所有 Node.Close 返回（原 Hook / 原生 Actor / Task 已结束）
  → Procedure.Drain → Service.Flush → CMod.WriteBack 排水
  → 服务资源收尾 → NID 正常退出确认 → Destroy / 注销 → 关闭共享依赖
```

不再增加 WaitCloseHooks 观察阶段。释放绑定等待只解决 Due Close 的计数，不意味着可以接管旧数据。原 Close 未结束时保留依赖；最终写回失败不登记退出确认，确认失败不 Destroy。有限重试沿用同一个 Close，继续未完成阶段；最终失败向进程入口返回具体错误。未加入 Due Task 或 tx 任务管理的业务 goroutine，仍须由所属服务等待退出。原生 Close 不等待普通 Route/Event 队列清空，dispatcher 到 Destroy 才结束；自定义 Route/Event 若直接访问持久数据，必须纳入 tx 准入/排水或由所属服务显式等待。不能将 Close 返回解释成所有普通回调都已退出。

服务级 Node 的计数释放不再依赖 `CModActorLocation`。txgame 在 `NodeSpec.ConfirmExit(ctx, nid)` 中借用共享 CMod 的退出记录；回调只在整个进程正常收尾成功后调用，失败保留依赖，不在 Node Close Hook 内提前确认。N2/N3 已收口，具体构建、验证边界与后续事项见 [交付基线](acceptance/due-v268-delivery-baseline-20261128.md)和[实施计划](IMPLEMENTATION_PLAN.md)。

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

[进程身份交付](api-reference.md#observe-instance)沿用 Discovery 本次登记结果，依赖组件启动前一次性交给进程入口。框架不解析部署标签或安装导出器。[日志出口](api-reference.md#log-fields)共用预绑定的资源字段，Due 只经原生 Syncer 接入。请求关联只读已有上下文，采样和传播仍由 Trace 链路决定。

正式日志按事件的独立处置价值选择。日志量过大时先审视是否应当输出，仅需了解规模和趋势的重复操作用指标计数。需要核查具体对象的事件逐次保留，优先精简字段，不对正式日志静默抽样。允许故障期间日志增加。共享存储复用准入闸门，[服务发现和准入指标](api-reference.md#runtime-health-metrics)直接读取现有状态。日志检索、聚合和通知交给部署侧，框架不维护独立的故障事件生命周期。详见[取证边界](api-reference.md#fusion-failure-logs)。

[框架后台操作](api-reference.md#background-metrics)只统计本进程能确认的尝试。TaskQueue 可以确认一次消费回调报错，无法由此确认任务永久失败。PVP 广播、Rank 成绩、合服归属和业务调度结果归应用解释，框架不预设业务指标。

新增观测点先写清要支持的判断、统计对象、单位、起止点和结果含义。计算比例时分子与分母须来自同一阶段、范围和窗口。例如 [Mesh](api-reference.md#mesh-rpc) 的非 OK 比例按同一端完成的 RPC 计算，正常响应仍可能包含业务拒绝。[Actor](api-reference.md#actor-metrics) 的一次请求可在多个阶段失败，不能将各阶段失败次数相加当作失败请求数，也不能相减两段 P99 推算网络耗时。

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
│   ├── mesh.go                       # 按进程复用 Mesh 客户端与服务端一元拦截器
│   ├── actor.go                      # 静态方法与通道的分段耗时、失败和通信 Actor 生命周期
│   └── listen.go                     # Listen / Listener.Close：显式 HTTP 监听与关闭
├── tracing/                          # 可选的 OpenTelemetry API，宿主管理 SDK 和导出器
└── modules/control/                  # 进程控制协议
    └── lifecycle.go                  # 排水状态及等待
```

```text
会话发布 / 角色广播 → 入队条数、错误次数、可选耗时 → 进程独立注册表
Mesh 一元调用 → 客户端 / 服务端分别记录接口、状态与耗时 → 同一注册表
三路 Actor 投递 → 生成分派 → Handler 实际返回 → 各入口按原语义提交响应
已采样上下文 → 同步业务调用 → Mesh 元数据 → 目标 Actor → 宿主异步批量导出
抓取 /metrics → 固定一代来源 → SessionCount 短读锁取目录长度 → 逻辑 SID 估算
                           → ReplayBudgetUsed 原子读取    → 已用计费字节
                           → 分别输出目录、预算来源标记
框架错误/排水失败 → 结构化日志 → 项目日志接收与告警
诊断控制请求 → 实例状态与排水进度
```

[邮箱服务](../modules/msgq/service/service.go)通过 `RegisterMailboxMetrics(sessions func() int, charge func() int64)` 登记进程级读数。后登记替换前登记，预算关闭时传入 `nil`。每次抓取在同一份登记上各调用一次可用回调，并发抓取不共享缓存。注销只移除自己的登记，不等待已开始的回调退出。

[SID 目录](../modules/msgq/mailbox.go)读取包含创建中的预登记和短断保留。预算按[回放记账](../modules/msgq/replay_budget.go)口径读取。两项均为 O(1)，不获取单邮箱锁、不联查 Redis。物理连接由 Gate 独立观测。`BacklogSnapshot()` 保留给专项测试逐邮箱核对已激活会话、未确认条数及载荷字节，跨会话不保证同一时刻。业务自身的超时清理和水位回收仍按原流程执行。

发布路径只用预绑定的 `kind=session|role`，不放 RoleID/SID。计时开关在发布入口读取一次，关闭后跳过观测用的起止读钟和直方图写入，租约检查、过期判断、发布和回收计数照常执行。直接取证需按[指标契约](api-reference.md#消息链路指标)核对来源，周期抓取不能证明本轮累计 Ack 已使 Gate 实际裁剪。

宿主在共享 Transporter 上按需装配 [Mesh 一元 RPC 指标](api-reference.md#mesh-rpc)。客户端记录进入 gRPC 后到调用返回的时间，服务端记录进入拦截器后到服务方法返回的时间，包含 Prepare 和等待 Actor 结果。指标按接口聚合，不在 Handler 内埋点，也无法单独推算邮箱等待或业务执行时间。

[Actor 分段指标](api-reference.md#actor-metrics)由生成方法共享，首次按通道绑定采集句柄。大厅在可信来源的同一次 `SetValue` 中携带时间。Mesh 和直连由 [call.Do](../modules/actor/call/call.go) 随请求传递入队时间及采样上下文，结果交给本次调用的单槽通道。生成代码在[分派入口](../modules/actor/call/observe.go)截取等待终点，校验和解码通过后才包围真实业务调用。关闭排水仍由原执行边界负责，指标不持有实体或延长等待。

[Fusion 低频观测](api-reference.md#fusion-save-metrics)复用业务已经得到的结果。每个索引式运行时拥有一组原子计数。发布时沿用本地队列锁更新待发数，后台按轮询、结算和补漏事件更新统计。抓取只读这些数值，不占队列锁，不遍历桶或槽，不查询 Redis 和 Mongo。固定标签只表达结果和候选年龄，记录身份留给既有异常日志。

```text
数据 Redis 确认 Dirty → 本地去重提示 → 异步发布（短时重投）→ Redis Save
Dirty 分页 → 按首次应回写时间分组 → 仅补缺项 → Redis Save

领取租约 → 普通回写 → Mongo 条件写 → Redis 修订确认 ─┐
        └→ 空任务、删除、超期回收或失败 ──────────────┴→ 结算当前租约
```

[组件](../internal/framework/cmod_fusion.go)在调度启动成功后登记来源，停止时先等后台工作退出再注销。排水超时保留来源供定位，旧登记的释放不会清掉新登记。各项读数独立采集，不作跨阶段事务快照。

排查队列是否消费滞后时，用进程外的 [Save 排期快照](api-reference.md#fusion-save-inspect)。一个队列只采集一份，各桶共用到期截止时间。它不推进领取游标，也不检查数据 Redis、Mongo 或 Dirty Index。排期退避会降低当前超时读数，持久化风险仍需对照 Dirty 年龄和确认结果。

[Trace](api-reference.md#trace) 与聚合指标独立。大厅沿同一个来源键传递入口 Span 和采样决定，Next 成功就交出 Context，原路响应后才结束。Mesh 和 KCP 沿已有 pending 传递标准上下文。生成分派只在业务调用时提供带子 Span 的 `c.Context()`，业务继续用原有操作入口传播取消、期限和服务能力。未携带父上下文的异步工作不补造因果关系。

公开错误区分未接纳、执行失败与结果未知；RPC 超时不能解释为业务未执行。恢复 panic 不应吞掉错误，更不能兜住 Go map 并发访问的 runtime fatal；共享数据必须遵守记录锁和快照契约。

## 部署要求与基础设施边界

本节集中维护通用部署要求；应用负责选择 Pod 拓扑、公开地址、配置与发布策略。腾讯云 TKE 的 Gate 独立入口示例见 [txgame 部署章节](https://github.com/ngnl47/txgame/blob/master/docs/design.md#部署要求)。部署方案不等于已经完成云端验收。

<a id="node-time"></a>
### 节点时间与业务时区

- 跨节点传递绝对时刻时，新增协议和持久化字段默认使用 Unix 毫秒并注明单位。Go 内部用 `time.Time` 表示时刻，`time.Duration` 表示间隔。测量进程内耗时优先用 `time.Since(start)`，不依赖跨进程时钟。
- 回写按实际经过的时间排期。Game 按 `now.Add(delay)` 算出到期时刻，Fusion 消费者按自身时钟计算领取时间、租约期限和重试排期。Lua 比较调用方传入的毫秒值，不解析当地时间，也不额外请求 Redis 时间。
- 不同时区或夏令时切换不会移动同一个 Unix 时间戳。宿主机时钟偏差仍可能提前或推迟领取，甚至提前回收租约。部署侧应启用 NTP 或 chrony 并监测时钟偏差，宿主机、容器和日志推荐使用 UTC，便于跨区排查。
- 游戏日切等日历规则由业务按区服显式选择 IANA 时区，例如 `Europe/Berlin`，不取决于运行 Node 所在国家或容器的默认时区。

```text
2026-03-29 柏林 01:55 CET 登记 → 延迟 600 秒
    → 同一到期时刻  01:05 UTC = 03:05 柏林 CEST = 02:05 伦敦 BST
```

### 实例身份、地址与网络

```text
部署平台
├── 对外接入地址       # 客户端可达；应用登记，Login 返回所选 Gate 的地址
├── 内部通信地址       # 节点间可达；Due 通信与启用时的 JetStream 按既定路径使用
└── 进程启停与资源     # 调度、网络绑定、终止宽限期；不代替框架排水

tx
├── InstanceID        # 每次启动重新生成；同进程子服务共用，不绑定 Pod 名或 IP
├── Discovery         # 租约下登记实例及端点，不分配公网地址
└── Due Locator       # UID + 服务名到 NID 的实体归属，不分配 Gate 对外地址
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

- **etcd**：存储成员租约，并以写入 revision 发 SessionID；实体归属由配置的 Due Locator 保存。ACL 须覆盖目录及独立的精确发号键；备份恢复须保持发号安全边界。运维配置自动 compaction、容量告警和按需 defrag；业务不清理 MVCC 历史。配置与恢复规则统一见 [etcd 使用与维护](api-reference.md#etcd-使用与维护)。
- **NATS / JetStream**：普通 Actor 通信、激活和定位均复用 Due；旧 Core NATS 归属通知已删除。仅启用可靠任务时需要 JetStream 的流、durable、恢复资源和持久化配置，持久发布、消费 ACK 与最终落盘是不同保证。
- **Mongo / Fusion**：Mongo 按应用路由和索引要求部署；Fusion 成功热写 Redis 并登记延迟任务，不等于已回写 Mongo。关停所有消费者前，若发布验收要求最终 Mongo 一致，必须独立等待并回读；Redis 队列与 Mongo 均属于持久化边界。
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

设计文档描述现行契约；实施计划只列当前待办；有日期的报告保留当时条件和限制。已完成施工步骤由 Git 历史追溯，不要求读者先读多轮计划才能理解当前系统。
