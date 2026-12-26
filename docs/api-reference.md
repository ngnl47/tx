# tx API 与配置参考

本文是按需查阅的详细 API 手册。首次接入先读 [README](../README.md) 和 [模块设计](design.md)，再按下表定位具体接口。示例中的 `data`、`db`、服务名与业务 ID 是项目定义；低层 adapter 示例不要求业务逐次重建连接。生成接口以配套 txgen 产物为准。

| 需求 | 章节 |
| --- | --- |
| 服务装配、CMod 依赖 | [快速接入](#快速接入流程)、[能力模组](#能力模组与服务装配) |
| 实例发现与运行身份 | [服务发现](#服务发现) |
| 客户端接入和下行邮箱 | [Gate](#gate-玩家接入)、[SID 邮箱](#msgq-会话绑定) |
| 内部通信和 Actor | [gRPC](#内部调用与-grpc-控制端点)、[Actor](#actor-实体与-gate-邮箱) |
| JetStream 可靠任务 | [独立装配发布与消费](#task-cmods) |
| 启停、排水与交接 | [Lifecycle](#lifecycle-与运维排水) |
| 类型、Store 与字段追踪 | [类型注解](#类型注解)、[变更追踪](#变更追踪与同步遍历) |
| 存储适配 | [Redis](#redis-存储模型)、[Mongo](#mongo-存储模型)、[Fusion](#fusion-流程)、[同槽提交](#fusion-hot-commit)、[索引回写](#fusion-indexed) |
| 日志与排查 | [日志](#日志)、[排查清单](#排查清单) |

Procedure、共享实体与执行上下文分别以 [调用契约](procedure-calls.md)、[Submit](procedure-submit.md)、[GD 访问](runtime-access.md) 为完整说明，不把以下独立存储示例用于绕过受管对象的事务要求。

## 核心使用约定

- `server` 统一服务声明与 CMod 装配。每个服务实例可独立启用 [ActorRuntime](#actor-communication) 执行本地 Actor，按需再接入通信。项目读取配置并转换为强类型 Config，再注入生成包与业务服务。
- `GD*` 是业务数据对象，`GD*Store` 是绑定该数据的变更追踪结构，不保存第二份完整数据。
- Store 不是协议字段。cmd 和业务输入模型不得直接声明生成的 `*Store` 类型。
- handler 沿用请求 context。txgame 的同步根通过[根 Procedure](#fusion-procedure)修改，事务外使用 Snapshot 或字段投影。
- [独立对象](../../txgame/server/internal/db/README.md)可在事务外选择 Store 标脏后 `db.Save`，或使用快照差分 `BeginChange/SaveChange`。同一变更周期不要混用。
- `Set` 写入零值，`Replace` 整体覆盖复杂值，`Delete` 删除集合元素或存储路径，`Clear` 清空容器。
- 保存失败时 Store 保留变更状态。业务必须处理返回的 `error`，不能把外部服务异常当成成功。
- Fusion 同时要求 Redis 和 Mongo 健康；Redis 是热数据，Mongo 是持久化数据，Fusion 延迟任务队列只保存记录定位。
- `delaySaveTime` 表示回写 Mongo 的延迟；`delayDelTime` 表示已确认回写后的热数据保留时间；`runtime.cmods.fusionStorage.dirtyTTL` 是尚未确认回写时的安全 TTL。三者都不会删除 Mongo 数据。
- 单机事务只回滚通过 Store 受控 API 发生的修改；事务内子流程使用 `tx.Call` 动态复用或增加直接锁，不能嵌套启动根事务。
- `msgq` 管理客户端会话和下行邮箱；Actor 负责业务实体投递；普通 gRPC RPC 负责服务或实例调用，三者不是同一个中继层。
- 需要理解内部变更追踪、锁注册表、Fusion 状态机或分布式拓扑时，阅读 [设计文档](design.md)。

## 子服务初始化与启动

服务把直接依赖写进 [`ServiceRegistration.Spec.Requires`](../server/service.go)，把本次启动的业务对象放在 `Instance`。对象须为非空结构体指针。构造时只保存配置或绑定实例方法，资源操作留给宿主调度。以下以只需 Redis 和本地 Actor 的调度服务说明两种取用方式。txgame 的完整 Sched 还参与集群实体定位和业务调用。

```go
func Registration(cfg Config) server.ServiceRegistration {
    return server.ServiceRegistration{
        Spec: server.ServiceSpec{
            Name: "sched",
            Requires: []cmod.Requirement{
                cmod.Require("redis-storage"),
                cmod.Require("actor-runtime"),
            },
        },
        Instance: &Service{cfg: cfg},
    }
}

type Service struct {
    CMods struct {
        Redis        server.RedisStorage
        ActorRuntime *actor.Runtime
    }
    cfg Config
}

func (s *Service) Init(ctx context.Context) error {
    runtime := server.ServiceContext(ctx)
    return s.initScheduler(s.cfg, runtime.Tasks(), s.CMods.Redis, s.CMods.ActorRuntime)
}

func (s *Service) Start(ctx context.Context) error {
    return s.startScheduler(ctx)
}
```

- 静态能力通过 `s.CMods` 取得。服务在 `Init` 前已经完成字段注入。上例的 `Config` 和调度方法由项目定义，完整依赖见[五种服务](#服务组合示例)。
- [`server.ServiceContext(ctx)`](../server/service.go) 只在 `Service.Init` 中用该回调收到的上下文借用本实例的 `server.Context`，可读取身份、`Tasks()`、`Admission()` 与 `Runtime()`。需要长期使用时只传递对应能力。不要在 `Start`、普通 Handler 或后台任务中重新获取该视图。生成数据操作沿用当前操作或事务的上下文。
- 每个服务实现 `Init(context.Context) error`。只有需要在通信就绪后执行必备工作的服务才实现 `Start(context.Context) error`。启动钩子响应调用方的取消信号，长期后台任务登记到所属服务的 `Tasks()`。

```text
所选服务全部预检 → 按依赖启动 CMod → 项目 Setup → 全部服务 Init
    → 按装配开放本地 Actor 执行、准备单向监听 → 启动 RPC、运维入口 → 全部可选 Start 成功
    → 开放会话发号与业务准入 → OpenInput 准备资源
    → 整批公布实例与通信 Work → 启动接收循环 → StartInput 开始领取
```

`app.ServiceStatus(name)` 返回 `(lifecycle.ServiceStatus, bool)`。阶段包括 Created、Initializing、Initialized、Starting、Running、Draining、Stopped。发现状态和首次分配资格分别判断。服务状态在本轮启动提交完成后才报告 Running。组合启动的受管服务共用同一发现目录。启动钩子不应同步等待尚未开放的普通业务消息。Actor 的 Debug 标记 `ready` 仅表示本代消费循环启动。排水超时保留资源和 Draining，成功停止后仍保留故障信息。

## 定位

`tx` 是运行时基础库，负责：

- 解析和保存类型元数据。
- 追踪字段级变更。
- 将生成 Store 的同步变更遍历结果落地到 Redis、Mongo 或 Fusion 策略。
- 提供 Redis 延迟任务 backend 和 Fusion 后台回写所需组件。
- 通过 `server` 装配 Storage、实例业务 Unary、Discovery、Actor、健康探针、后台 worker 与服务生命周期；按需提供 CModProcedure、缓存运行时、实体承载与单向通信。

生成代码依赖 `tx`，`tx` 不依赖生成器工程。

## 快速接入流程

业务工程通常按下面顺序接入运行时：

1. 由生成工程输出 `server/gen/data` 和 `server/gen/cmd`。
2. 项目读取本地 yml，严格解析后转换为只含 Go 值的 `server.Config`；tx 不读取 yml、环境变量或命令行。
3. 项目登记生成数据的元数据和子服务。服务在 `Init` 中借用实例能力，执行时显式传递当前操作或事务上下文。
4. 项目先决定本进程服务及启动顺序，再通过 `server.RunOptions` 传入明确名称清单，并提供版本、监听和发布地址；选择 Discovery 的节点由运行时自动取得实例身份。
5. `server.Server` 为选中服务解析依赖图，冻结直接授权与资源清单。整批预检通过后才启动实际需要的外部连接、共享 Host 和后台任务。
6. handler 调用项目事务入口，独立对象可用 `db.Save(ctx, record)`，由服务装配存储依赖。

项目负责解析 `*`、`!name` 等命令行语法，`RunOptions.Services` 只接收选定服务的名称。项目在服务 `Init` 中登记生成的路由与 Actor Handler。txgame 的 [Gate](../../txgame/server/services/gate/registration.go) 在自己的生命周期内管理本地 SID 邮箱与 WebSocket 接入。

一个简化的项目组合根如下：

```go
func NewApplication(config server.Config, services ...server.ServiceRegistration) (*server.Server, error) {
	return server.New(config).
		GeneratedData(data.DefaultTypeRegistry()).
		Services(services...).
		Build()
}

func Run(ctx context.Context, app *server.Server) error {
	return app.Run(ctx, server.RunOptions{
		Services:          []string{"gate", "game"},
		InstanceVersion:   "20260823.1",
		InstanceEndpoint:  "10.0.1.21:9000",
		ServiceEndpoints: map[string]map[string]string{"gate": {"gate.websocket": "wss://gate.example.com/"}},
		RPCListen:         "0.0.0.0:9000",
	})
}
```

`RunOptions` 不接受人工 `InstanceID`。服务装配时生成独立的 `<AppID>-<UUID>`。启用 Discovery 后，进程另有独立的 ProcessID 和续租责任。业务只比较完整身份，Locator 保存实体归属。未启用 Discovery 时服务仍有实例身份，无进程发现登记。
`RPCListen` 指定各业务宿主的监听地址。组合部署可使用动态端口，或留空按实例地址监听。`InstanceEndpoint` 是默认公布地址，`ServiceEndpoints[服务名]["rpc"]` 可覆盖。最终业务地址只写入 `Instance.Endpoint`，本批不同宿主不得公布同一地址。未启用宿主的实例不公布 RPC 地址。Gate 直连地址和内部 RPC 地址可用 `host:0` 取得实际监听端口，反向代理的固定公布地址保持不变。

<a id="observe-instance"></a>
进程入口可以通过 [`RunOptions.ObserveInstance`](../server/config.go) 接收本次进程 ID 和服务名副本。仅在选用 Discovery 且登记成功后同步调用一次，此时依赖 Discovery 的组件尚未开始启动。回调只做本地观测装配，不参与身份分配或业务初始化。回调报错会触发启动回滚。成功绑定的进程资源由入口在 `Run` 返回后释放，包含后续启动失败的路径。没有此需求时留空。

`Setup` 在模组启动后、服务 `Init` 前执行，供项目登记进程级逻辑和对应的清理函数。它能读取进程身份、登记根任务，按需借用已启用的进程能力。即使只启动一个服务，`Setup` 也不能借用该实例的存储、缓存、事务、任务发布、ActorRuntime 或通信资源。其 [`Runtime()`](../internal/framework/runtime_access.go) 不包含服务授权。实例能力通过 `CMods` 注入或在 [`Init` 中借用](#子服务初始化与启动)。

[直接依赖](#cmod-依赖与服务能力声明)决定服务能借用的能力。静态字段不匹配在预检时报错。`Setup`、`Service.Init` 等受控启动入口内的框架能力错误会转为启动失败，已取得的资源按启动进度回滚。普通业务 panic 保留原值向上传播。`Context.ReportFatal(error)` 只报告不可恢复的服务错误，由宿主协调终止与清理，报告方不能同步等待服务关闭。

`CModSessionID` 保留对 Discovery 的依赖，由框架核对发号准入与运行身份有效性，并借用进程共享 etcd 客户端。
Login 签票时取准入代际，Gate 选角成功后取 SessionID，分别声明该能力并调用 `AllocateSessionID(ctx) (int64, error)`。

三类存储 CMod 返回不同的窄接口：Redis 暴露 `RedisReader` 和具名 Redis 命令客户端，MongoDB 暴露 `MongoReader`、`FindDocument`、条件回填和原子
`CounterStore`，Fusion 暴露 `FusionReader`；对应 `ChangeWriter` 也只接受相同 `TypeSpec.Storage.Mode`。这些接口不返回底层
客户端或连接关闭权。即使同一进程中的其他服务启用了更多后端，当前服务仍只能取得自己直接选用的存储。

高级查询使用 `txruntime.MongoCollection(ctx, spec, routeValue)` 返回官方集合，或通过 `s.CMods.Mongo.MongoDatabase` 取得路由数据库。两种方式均复用现有连接。原生操作不自动加入 EntityCache/Procedure，连接与游标边界见 [运行时访问说明](runtime-access.md#mongo-原生查询)。

`MongoStorage.FindDocument(ctx, spec, shardKey, filter, fields...)` 使用显式路由键选择唯一 Mongo 目标，
再按 `mongo.Filter` 中的 BSON 字段等值条件查询。联合查询使用 `Conditions`，例如平台与平台用户标识；
查询经过 Mongo 健康准入，返回公共 JSON 字段名文档。该接口不扫描其他分片，也不更改记录主键；
调用方必须保证该路由目标与记录写入位置一致，不能把查询字段自行当成另一套分片规则。

`Init` 中的 `runtime.Instance()` 返回本服务实例的只读快照，包含 `ID`、`ProcessID`、当前状态和仅含本服务的 `Services` 副本。此时进程仍在启动，后续阶段变化不会改写已取得的快照。实例发现状态、子服务状态和业务准入各有时点。入口在 `Start` 成功后可用 [`ServiceStatus`](../server/server.go) 查看服务阶段。

```go
status, ok := app.ServiceStatus("game")
if !ok || status.State != lifecycle.ServiceRunning {
    return fmt.Errorf("game 未就绪")
}

if err := app.Drain(ctx); err != nil {
    return err
}
// Drain 成功时必要写回与业务交接已完成，入口继续调用 Stop 释放物理资源。
```

按数据声明选择写入边界。仅关闭 EntityCache 不会让同步根变成独立对象。

| 对象 | 读取与修改 | 成功边界 |
| --- | --- | --- |
| txgame 的 GDRole、GDLegion | 在 Procedure 内通过生成 Find 取得对象，用 Store 标脏 | 根提交等待[数据 Redis 和 Dirty 确认](#fusion-procedure)，无需再调 `db.Save` |
| 非受管、独占的独立对象 | 事务外使用 [db 便利入口](../../txgame/server/internal/db/README.md) | 由所选写入策略决定，成功后清理本轮变更 |
| 显式共享缓存根 | 在 Procedure 内修改，按宿主契约登记 WriteBack | 内存提交和最终刷写分别确认 |

```go
// 事务外，record 为调用方独占的非受管对象
record.Store().SetName(name)
return db.Save(ctx, record)
```

独立对象的框架层写入入口为 `storage.Save(ctx, writer, record.Store())`。失败时保留本轮变更。索引式与无索引 Fusion 的发布和退出边界见 [Fusion 流程](#fusion-流程)。

## 能力模组与服务装配

能力模组（Capability Module，简称 CMod）管理自身资源。宿主负责按顺序驱动生命周期。Transaction Runtime、WriteBack 和 Delay Scheduler 由父级管理，不单独登记。

### CMod 依赖与服务能力声明

服务的 `Spec.Requires` 声明启用哪些模组。模组自己的 `cmod.Spec.Requires` 说明它需要哪些前置能力。框架沿依赖展开，**每个使用者只获得自己的直接依赖**。`CMods` 字段只列需要持有的接口，既不启用模组，也不扩大授权。

| 直接声明 | 自动启用 | 使用时的边界 |
| --- | --- | --- |
| `cmod.Require("fusion-storage")` | Redis、MongoDB | 要单独访问 Redis 命令或 MongoDB，另声明对应存储 |
| `cmod.Require("procedure")` | 默认同步 Fusion 及其后端 | 生成数据访问还要直接声明实际使用的存储模式 |
| `cmod.Require("session-id")` | Discovery | 读取目录需另声明 `discovery` |
| `cmod.Require("actor-runtime")` | 无 | 注入 `ActorRuntime *actor.Runtime`，本地执行无需发现、定位或监听 |
| `cmod.Require("locator")` | 无 | 注入 `Locator *cluster.Locations`，使用本实例的定位 Redis |
| `cmod.Require("oneway")` | 无 | 注入 `OneWay *cluster.OneWay`。只发定向 Tell 不准备接收端点。Gate 用它和 Locator 接入玩家 |
| `server.OneWayOptions{ReceiveActors: true}` | 无 | 代替无参数的 `oneway`。接收 Actor 消息须另行直接声明 `actor-runtime`、`locator`、`entity-host` |
| `cmod.Require("entity-host")` | Locator、ActorRuntime | 承担实体归属与退出交接。没有 Actor 接收入口时还须启用 Discovery。需要条件绑定才注入 `EntityHost *server.EntityHost` |
| `cmod.Require("discovery")` | 无 | 按需注入 `Discovery server.InstanceDirectory` 或只要求实体资格的 `Discovery location.Discovery` |
| `cmod.Require("rpc")` | 无 | 借用本实例的 Registrar 登记 Unary 服务，包括生成的 Actor 服务 |
| `cmod.Require("rpc-client")` | Discovery | 借用实例定向调用能力，不取得宿主、目录或连接的关闭权 |

`Before`、`After` 在双方均已启用时调整启动次序，不启用对方，也不授予借用权。`Requires` 中的显式 Options 优先，其次是本服务的 `Spec.Defaults`，最后是框架缺省。默认参数不单独启用模组。`cmod.When(false, …)` 省略一项声明，但 Go 仍会先求值参数，构造声明时不要打开资源。

```text
Build            检查项目清单和服务登记，保留纯业务实例
Start / Run      只为本轮选中的服务解析图、构造模组、检查字段和服务配置
ConfigProvider   按服务启动顺序逐实例转换配置，每次只传入当前服务的模组闭包
宿主             整批核对模组配置，按依赖启动资源、导出能力并注入使用者
```

[实例装配](../server/assembly.go)与[宿主](../internal/framework/cmod_assembly.go)使用同一份已解析的实例计划。未选服务的模组工厂、`Validate` 和 `Init` 不执行。项目仍负责公共配置和显式调用的 `Registration` 函数。业务配置中可能报错的转换应留给所选服务的 `Validate() error` 或配置提供者。启动日志中的依赖图说明各实例的依赖和参数来源，不包含参数值。组合部署时，宿主保留各实例的依赖顺序，统一协调进程所有者的启动与关闭。

**可选 RPC。** `rpc`、`discovery` 与 `cluster` 可以独立选择。共同选中时先初始化发现，实例在 `Init` 中登记方法，整批提交后开放调用。仅出站时声明 `rpc-client`，它依赖发现并独立于监听。直接读取目录仍需声明 `discovery`。参见[可选 RPC 用例](../server/assembly_test.go)和[跨服务预检用例](../server/declared_test.go)。

<a id="public-cmod"></a>
### 自定义 CMod

#### 登记项目可用的模组

使用 [`cmod.Define`](../cmod/cmod.go) 关联模组名、强类型工厂和能力导出。项目把可用定义集中在自己的模组包，服务按名称或 Options 选用。下面将 [内容审核示例](../cmod/example_test.go)的 Options 公开给业务包。`newReview` 接收 `Options`，返回 `(*review, error)`。`(*review).Checker` 返回 `func(string) bool`。

```go
// 项目的 review 包
type Options struct{ Pattern string }

func (Options) CModName() string { return "content-review" }

func Definition() cmod.Registration {
    return cmod.Define(
        cmod.Spec{Name: "content-review"},
        newReview,
        cmod.Export("Blocked", (*review).Checker),
    )
}
```

```go
// 项目的模组清单包
func Project() server.Project {
    return server.Project{
        CMods: []cmod.Registration{review.Definition()},
    }
}
```

`Project().New(cfg)` 取得清单快照，后续 `Services(...).Build()` 只列服务。只用内置模组时可直接使用 `server.New(cfg)`。`Build` 校验模组名称、重复登记、工厂类型和导出声明，配置中的引用按只读约定使用。同一份定义可供多个服务选择，工厂为每个选中实例返回独立的结构体指针。无参数模组使用 `cmod.Unit`。

#### 按直接依赖借用能力

```go
// 项目的业务服务包
func Registration(cfg Config) server.ServiceRegistration {
    return server.ServiceRegistration{
        Spec: server.ServiceSpec{
            Name: "chat",
            Requires: []cmod.Requirement{
                review.Options{Pattern: cfg.Pattern},
            },
        },
        Instance: &Service{},
    }
}

type Service struct {
    CMods struct {
        Blocked func(string) bool
    }
}

func (s *Service) Init(ctx context.Context) error {
    return s.bindChat(ctx, s.CMods.Blocked)
}
```

`CMods` 须为使用者直接声明的结构体字段，内部字段公开、可写、初值为零。框架按 `Export` 的名称和声明返回类型查找唯一可赋值的直接提供者，无需标签。提供者成功启动后才调用所需的导出方法。使用者为模组时，在 `Start` 前注入。使用者为服务时，在 `Init` 前注入。只需启用的模组无需对应字段。

模组间组合也使用 `Requires` 与 `CMods`。例如审核模组需要 Redis，就在审核模组自己的 `cmod.Spec.Requires` 加入 `cmod.Require("redis-storage")`，在模组的 `CMods` 中声明 `Redis server.RedisStorage`。`chat` 只取得审核方法。私有具名能力只供同包模组按原类型借用，服务不能取得它。[交付检查](../internal/assembly/ownership_test.go)拒绝通过窄接口泄露关闭权。自定义能力内部的句柄和回调由提供者负责隔离。参见[能力交付流程](design.md#assembly-delivery)。

#### 模组生命周期

- 可选的 `Validate() error` 只检查配置，不打开连接或登记任务。`Start(cmod.Context) error` 是必需方法。启动操作使用传入的上下文，长期任务使用 `ctx.Tasks()`。
- 通信入口可以实现 `cmod.Opener`，在全部服务 `Init` 后、`Service.Start` 前执行 `Open`。需要主动领取工作的模组实现 [`cmod.Input`](../cmod/cmod.go)。`OpenInput(ctx) error` 只准备输入资源，不能领工作。所有可能失败的检查与订阅都在此阶段或更早完成。提交后宿主调用一次 `StartInput()`，只启动已准备好的循环，立即返回。即使某项准备失败，已尝试打开的输入也须支持 `Quiesce` 和 `WaitQuiesced`。项目可用 `var _ cmod.Input = (*consumer)(nil)` 在编译时核对这组回调。
- 宿主先登记再开放输入，失败也参与回滚。同组先全部通知停领，再等待已领取工作退出。等待失败时保留执行入口，重试只续做未完成的步骤。输入不再重复参加普通通信入口的停服回调。参见[阶段图](design.md#project-input)和[部分启动回滚](../server/declared_input_test.go)。
- 有待冲刷数据时实现 `Drain(context.Context) error`。持有资源时实现幂等的 `Stop(context.Context) error`，包括清理 `Start` 失败前已取得的资源。尚未退出且必须保留依赖时，返回包装 `component.ErrStopDeferred` 的错误。
- [组件宿主](../component/host.go)在进入 `Start` 前登记当前所有者，启动失败时先取消并等待该所有者的任务，再调用其 `Stop`，随后逆序回滚此前启动的所有者。共同启停的内部组件由其直接所有者管理。

参见[外部包接入测试](../server/cmod_owner_test.go)与[服务启动回滚测试](../server/capability_contract_test.go)。服务的 `Stop` 也要能清理 `Init` 或 `Start` 失败前取得的资源。`Init` 未完成时走初始化回滚，不执行该服务的最终 `Flush`。并发 `Stop` 与启动流程协调，等待本轮启动结束。

### 服务组合示例

[txgame 清单](../../txgame/server/internal/app/registrations.go)登记五种服务。[组合根](../../txgame/server/internal/app/app.go)统一调用 `Services(catalog.Services...)`。表中最后一列是各服务实际持有的字段，省略字段不撤销直接声明。

| 服务 | `Spec.Requires` 直接声明 | `s.CMods` 注入字段 |
| --- | --- | --- |
| [login](../../txgame/server/services/login/registration.go) | `mongo-storage`、`discovery`、`session-id` | `Mongo`、`Discovery`、`SessionID` |
| [gate](../../txgame/server/services/gate/registration.go) | `rpc`、`rpc-client`、`redis-storage`、`discovery`、`oneway`、`locator`、`session-id` | `OneWay`、`Locator`、`RPC`、`RPCClient`、`Redis`、`Discovery`、`SessionID` |
| [game](../../txgame/server/services/game/registration.go) | `discovery`、`OneWayOptions{ReceiveActors: true}`、`locator`、`actor-runtime`、`entity-host`、`rpc`、`rpc-client`、`mongo-storage`、`redis-storage`、`fusion-storage`、`procedure`，按[项目配置](#task-cmods)选择 `task-consumer` 或 `task-publisher` | [`Locator`、`OneWay`、`Discovery`、`ActorRuntime`、`RPC`、`RPCClient`、`Mongo`、`Redis`](../../txgame/server/services/game/service.go) |
| [pvp](../../txgame/server/services/pvp/registration.go) | `discovery`、`OneWayOptions{ReceiveActors: true}`、`locator`、`actor-runtime`、`entity-host`、`rpc`、`redis-storage` | [`Locator`、`OneWay`、`EntityHost`、`ActorRuntime`、`RPC`、`Redis`](../../txgame/server/services/pvp/service.go) |
| [sched](../../txgame/server/services/sched/registration.go) | `discovery`、`locator`、`actor-runtime`、`entity-host`、`rpc`、`rpc-client`、`redis-storage`、`sched-trigger` | [`Locator`、`Discovery`、`ActorRuntime`、`RPC`、`RPCClient`、`Redis`、`PrepareTrigger`](../../txgame/server/services/sched/service.go) |

Game 通过操作上下文访问生成数据与事务，仍需直接声明 `fusion-storage` 和 `procedure`。`Context.Runtime()` 和服务后台任务沿用该实例的直接授权，按类型选后端时再核对存储模式。Actor 由目标实例绑定 Provider。[Game](../../txgame/server/services/game/resources.go) 在构造榜单时传入本实例的区服目录。参见[运行时访问](runtime-access.md)。

Gate 直接内嵌 [`modules/msgq/service`](../modules/msgq/service/service.go)，向它传入已授权的 RPC、会话存储和本服务的准入、任务与身份。Login 和 Gate 都不装配 ActorRuntime。

#### 独立 WriteBack

将 [`NewCModProcedureBuilder`](../server/cmod_procedure.go) 的结果作为 `procedure` 的显式参数。以下片段为使用 Redis 的独立写回服务构造声明。

```go
func Registration(wb server.CModProcedureWriteBack) (server.ServiceRegistration, error) {
    procedure, err := server.NewCModProcedureBuilder().WriteBack(wb).Build()
    if err != nil {
        return server.ServiceRegistration{}, err
    }
    return server.ServiceRegistration{
        Spec: server.ServiceSpec{
            Name: "world",
            Requires: []cmod.Requirement{
                procedure,
                cmod.Require("redis-storage"),
            },
        },
        Instance: &Service{},
    }, nil
}
```

独立 WriteBack 不强制启用 Fusion。`CModProcedureContext.Storage()` [按使用者汇总](../internal/framework/procedure.go)写回权限。每种模式都要求**同一个服务或同一个模组直接声明 Procedure 和该存储**。例如 `consumer` 直接声明写回与 MongoDB 时，其写回可用 MongoDB。如果 `consumer` 只声明写回，外层服务单独声明 MongoDB，则该声明不给写回授权。Fusion 的间接后端同样不授权。没有符合条件的模式时返回 `nil`。

同一服务实例内的使用者共用一个事务执行器。同步 Fusion 要求设置 `Runtime.Fusion.DirtyNamespace`，同一实例不能混用索引式 Fusion 和独立 WriteBack。不同服务可各选一种提交方式。写回组件须为非空结构体指针，跨实例复用同一个有状态写回对象会在预检时被拒绝。参见[事务权限用例](../internal/framework/procedure_access_test.go)及[实例隔离用例](../server/instance_resources_test.go)。

#### 按选择转换配置

```go
base, err := config.FrameworkBase()
if err != nil {
    return nil, err
}
return server.New(base).
    ConfigProvider(config.Framework).
    GeneratedData(data.DefaultTypeRegistry()).
    Services(gameService, gateService).
    Build()
```

整批装配声明冻结后，宿主按 `RunOptions.Services` 的顺序为每个所选实例调用一次 [`ConfigProvider`](../server/builder.go)。每次的 `AssemblySelection` 只包含一个服务及其依赖闭包。`ServiceNames()` 只返回当前服务名，`HasService("game")` 用于判断当前是否在配置 Game。`CModIDs()` 按本实例的依赖顺序列出逻辑名，`HasCMod("oneway")`、`HasCMod("content-review")` 均按逻辑名判断，包含间接依赖。借用权限仍只看直接声明。

例如组合启动 Gate 和 Game，两次选择都能看到 `redis-storage`，只有 Game 能看到 `procedure`。只选 RPC 的实例无需解析其他实例的存储或事务参数。参见 txgame 的[框架配置转换](../../txgame/server/internal/config/framework.go)。[任务回调](../../txgame/server/services/game/registration.go)由 Game 在模组参数中直接绑定。

提供者返回当前实例的完整 `server.Config`，省略提供者时各实例使用基础配置。[配置预检](../internal/framework/assembly.go)要求 `AppID` 与基础配置一致、日志和关闭期限在全进程一致。启用 Discovery 的实例之间须使用一致的发现配置，启用 Procedure 的实例之间须使用一致的事务 Debug 设置。任一实例配置失败，整批都不会启动模组。

#### 当前交付边界

[SA2-A～SA2-C](IMPLEMENTATION_PLAN.md#sa-cutover) 已按服务实例解析声明、转换配置、授权和注入。组合部署时，即使多个服务使用相同的配置值，也各自持有实例资源。

| 作用域 | 所有权与生命周期 |
| --- | --- |
| [进程宿主](../internal/framework/cmod_builtin.go) | 管理根生命周期、日志和进程身份。按需持有 Discovery 和 SessionID，借用能力的服务仍须直接声明 |
| [服务实例](../internal/framework/runtime.go) | 按需独占项目模组、业务 Unary 宿主与客户端、ActorRuntime、Locator、[EntityHost](../server/cmod_entity_host.go)、[OneWay](../server/cmod_oneway.go)、存储运行时与连接池、Fusion 后台任务、Procedure 及提交参与者、JetStream 连接。仅在本实例内复用同一模组 |
| [EntityCache](../internal/framework/entity_cache.go) | 按实例惰性创建，按需与本实例的 WriteBack 协作。缓存对象的身份和管理操作只在该实例内有效，同进程也不能跨服务借用 |

[业务接收入口](design.md#instance-provider)按方法登记、Actor 或受管任务归属绑定目标实例。跨实例调用不能沿用来源的事务和缓存，也不能借用进程默认 Provider。[项目任务模组](#task-cmods)通过公开输入契约接入，具体回调按需绑定服务授权。

SA4 处理启动准入、统一关闭、持久化交接与物理释放。[SA4-C](IMPLEMENTATION_PLAN.md#sa4-c) 已将必要写回与业务登记撤销纳入 `Drained`，物理释放仍由 `Stop` 负责。

## 服务发现

`tx/etcd` 是 L1 外部后端适配层，只提供客户端、租约、原子键、快照、Watch 和 CAS 等通用能力；它不知道
`InstanceID`、SessionID 或逻辑槽位。`modules/discovery` 是组合该适配层的 L2 运行时，维护服务实例目录、
成员租约和自动 `InstanceID`。两层都只接收已经解析完成的配置，不读取项目 yml 或环境变量，也不启动 RPC、Actor 或消息队列。

Discovery 创建登记时不覆盖已有键。同一宿主的服务实例共用进程租约。
使用 `server.Server` 时，进程先以 `starting` 登记。[启动流程](design.md#cmod-lifecycle)按以下顺序推进。

```text
全部 Service.Start 成功 → 检查启动错误 → 开放发号和本地业务准入
  → OpenInput 准备资源 → 复核启动错误
  → 一次事务撤下 starting 并公布实例 running 和通信 Work → StartInput 开始领取任务
```

普通服务路由按 `running` 选择服务实例。首次实体分配要求目标服务匹配、登记声明 `entityHost` 且处于 `Work`。本地 Actor 可执行不能证明已取得集群实体承载资格。

[同一份实例登记](../modules/discovery/publication.go)由本机提交与远端 Watch 按同一规则读取。`id` 标识服务实例，`processID` 标识进程，`endpoint` 是业务 Unary 地址，`oneway` 是单向接收地址，使用 `oneway://`。身份、工作状态和实体承载标识各写一次。[目录](../modules/discovery/directory.go)按用途提供普通服务选址、通信成员和实体宿主三种视图。Sched 可提供 Unary 并承载实体，检查它的就绪状态无需等待单向地址。

[正常排水](design.md#shutdown-progress)先关闭服务准入和发号，停领并等待主动输入退出，通知执行入口停止接收新工作，再发布 `draining`。此时普通路由排除已摘流的实例，精确查询仍可找到尚未注销的成员，能否接纳请求由目标入口决定。完成业务收尾、必要写回、在途响应交付并收齐实体宿主的退出证明后，宿主通过撤销进程租约统一注销受管登记，成功后才发布 `Drained`。后续 `Stop` 只在本地标记 `stopping`。启动失败也会清理已取得的登记和租约。

下面单独演示底层成员登记 API。在统一服务入口中，这些操作由宿主负责。

```go
registry, err := discovery.NewEtcdRegistry(appCtx, discovery.EtcdConfig{
    Endpoints: []string{"127.0.0.1:2379"},
    Prefix:    "/txgame/local",
    LeaseTTL:  10 * time.Second,
})
if err != nil {
    return err
}
defer registry.Close()

registration, err := registry.Register(appCtx, "txgame", discovery.Instance{
    Services: []string{"game"},
    Endpoint: "127.0.0.1:9000",
    Version:  "dev",
    Status:   discovery.StatusStarting,
})
if err != nil {
    return err
}
// 只演示登记状态变化，省略实际业务的启动、运行和排水。
err = registration.SetStatus(appCtx, discovery.StatusRunning)
if err == nil {
    err = registration.SetStatus(appCtx, discovery.StatusDraining)
}
return errors.Join(err, registration.Close(context.Background()))
```

`Prefix` 会规范化为以 `/instances` 结尾的目录；例如 `/txgame/local` 最终写入
`/txgame/local/instances/<instance-id>`。统一宿主启动期间的临时键以进程 ID 为后缀，提交成功后仅保留各服务实例键。Actor 归属使用 Locator，不再写入 `/slots`。
`LeaseTTL` 必须是至少一秒的整数秒。租约 keepalive 中断后 `registration.Done()` 会关闭，
`registration.Err()` 返回 `ErrEtcdLeaseLost`；宿主应把该状态视为当前实例已被摘除并停止接受新请求。

`discovery.NewRuntime(ctx, config, appID, descriptor)` 创建并持有客户端，`Close` 撤销自身租约后才关闭该连接。撤销失败保留重试能力，`Done` 只反映本地身份已结束。
`discovery.NewRuntimeWithClient(ctx, client, config, appID, descriptor)` 借用 `*etcd.Client`，正常关闭和构造失败清理均不关闭借用连接；调用方负责在所有借用者停止后关闭它。
统一服务入口由 `internal/framework` 持有一个进程级客户端，Discovery 和 SessionID 共用，业务能力视图不取得连接关闭权。

`etcd.Client.PutRevision(ctx, key, value, leaseID) (int64, error)` 返回一次成功 Put 的响应 revision，错误时返回 0；原 `Put` 保持签名并复用写入实现。
`sessionid.NewEtcdAllocator(writer, key)` 接收只要求 `PutRevision` 的 `RevisionWriter`，不管理连接或租约，也不暴露 Close。
每次 `AllocateSessionID` 覆盖一次固定短值，以成功响应 revision 发号，保持 `0 < id <= 2^53-1`，无需修改票据及 TCP/WebSocket 字段类型。
编号不要求连续，不保证并发响应按编号顺序到达；不使用 Get、失败 CAS 或共享同一 revision 的事务分配多个编号，也不提供号段、预取、自动重试或本地降级。

发号键由现有配置派生：规范化 Discovery 根 `R = TrimSuffix(Prefix, "/instances")`，键为 `R + "-session-ids/issuer"`。
例如 `/txgame/local/instances` 对应 `/txgame/local-session-ids/issuer`。同一环境的 Login 签票时分配 `TicketOrder`，Gate 选角成功后分配新 `SessionID`。两者各自写入同一个键，不挂成员租约，也不为每个 Session 新建键。
它位于 `/txgame/local/` 的成员 Watch 前缀之外，发号不会触发成员目录刷新；不新增业务配置项。

`CModSessionID` 在启动期注入尚未启用的分配器。全部 `Service.Start` 成功且启动检查通过后，框架同时开放发号和本地业务准入，此时进程尚未公布 `running`。
Server.Drain 关闭服务准入时即取消在途发号，再等待已接纳请求退出；身份失效同样取消发号。调用方取消、写入错误、结果未知、revision 越界或返回前身份失效都返回 0 与错误，允许已写入但未返回的编号成为空号。
单次发号失败不等于成员租约已失效。同 Session 断线恢复不发新号，普通上下行不写发号键，请求 Seq 与 SID 累计 Ack 的职责保持独立。

首次切换应停用所有旧算法发号入口，结束旧 Session 并使旧票据失效后重新登录。新旧算法混部时无法保证编号互斥。
此后正常进程重启不重置 etcd revision。revision 属于整个 etcd 集群，删除/重建发号键也不会归零；恢复旧快照或重建数据目录则可能回退。
若保留有效 Session，恢复后 revision 必须高于此前已发号上界；无法证明时先使旧 Session/票据失效，不由 tx 自动回拨、补发或重编号。

部署 ACL 需允许 Login 和 Gate 各自写入派生发号键。备份与恢复方案需覆盖该键及集群 revision 安全要求。
持续覆盖单键仍产生 MVCC 历史，自动压缩和容量维护由部署侧负责，具体见 [etcd 使用与维护](#etcd-使用与维护)。

需要消费全局实例目录时，使用 `Watch` 更新本地 `ServiceDirectory`。初始快照、任意 watch
事件或事件内容不合法都会直接返回错误；调用方必须重启 watch 或把依赖它的服务标记为不可用，
不能静默继续使用旧目录。

```go
directory := discovery.NewServiceDirectory()
go func() {
    if err := registry.Watch(appCtx, directory); err != nil && !errors.Is(err, context.Canceled) {
        reportDiscoveryFailure(err)
    }
}()

// 普通服务请求只选 running 实例，按稳定顺序轮转。
battle, ok := directory.NextInstance("battle")

// 业务需要自定义首次分配策略时，取得稳定排序的 running 候选快照。
// 仅用于自定义普通服务请求；Actor 房间使用 Locator 的实体归属，不使用此候选列表重算位置。
candidates := directory.RunningInstances("room")
if len(candidates) == 0 {
    return errors.New("no running room service")
}
roomOwner := candidates[uint64(roomID)%uint64(len(candidates))]

// 会话等精确路由可继续解析 draining/stopping 实例，用于连接排空。
msgq, ok := directory.LookupInstance(binding.InstanceID)
```

`Instance.Endpoint` 公布实例内部 RPC 地址，`Instance.Endpoints` 保存应用声明的公开端点。txgame 的 Login 从 Gate 登记的 `gate.websocket` 读取客户端接入地址。受管通信订阅借用同一份目录中的通信声明。实体承载资格由 `entityHost` 显式声明，按实体访问仍须先核对归属。

`NextInstance` 轮转选择可用服务副本；`RunningInstances` 返回隔离、稳定排序的副本快照，`LookupInstance` 查询指定实例。会话 SID、归属 Gate、Seq/Ack 和有界回放由内嵌邮箱维护；实体 UID + 服务名归属由 Locator 维护。实例、会话和实体是不同身份。

本机或 CI 已启动 etcd 时，可显式执行真实 lease/watch 回归；未设置环境变量时该集成用例会跳过，
不会要求所有开发机安装 etcd：

```bash
cd /Users/a47/workspace/tx
TX_ETCD_ENDPOINT=127.0.0.1:2379 \
  /Users/a47/sdk/go1.26.5/bin/go test ./tests \
  -run '^TestEtcdRegistryLifecycleIntegration$' -count=1
```

### etcd 使用与维护

MVCC 历史增长属于 etcd 的存储维护要求，不能仅凭未压缩时数据库文件增长认定 tx 存在性能漏洞。发号只有一个当前有效键，但每次 Put 仍产生历史版本和实时写入成本。压缩历史不消除 Raft 复制、磁盘持久化及其延迟。评估发号写入负载时应同时计入 Login 签票和 Gate 新建 Session。普通上下行和同 Session 恢复不额外发号。

| 层级 | 职责 |
| --- | --- |
| etcd 部署与运维 | 配置历史保留、容量告警、按需碎片整理及备份恢复 |
| tx 框架 | 维护目录 Watch；历史失效或监听中断后重建快照并续接监听 |
| 业务服务 | 按需使用发号和路由 API，不清理历史，不定期调用 Compact/Defrag |

以下是 **etcd 服务自身配置文件的片段**，不是应用 `app.yml` 或 `runtime.yml` 的配置：

```yaml
# 示例：按时间保留约一小时历史，不是 tx 的生产默认值。
auto-compaction-mode: periodic
auto-compaction-retention: "1h"
```

部署侧将片段合入 etcd 配置文件，并通过 `etcd --config-file <配置文件>` 加载。保留窗口需结合峰值写入量、容量和 Watch 恢复时间选择；按时间保留便于理解恢复窗口，按 revision 数保留时，高登录率会缩短对应的时间跨度。这里不设统一生产保留时长。[官方配置说明](https://etcd.io/docs/v3.5/op-guide/configuration/)

历史压缩作用于整个 etcd 集群的旧版本，不只作用于发号键；它不删除当前有效记录、不重置 revision，也不要求保留已发 SessionID 对应的历史。发号键虽在目录 Watch 前缀外，仍推进集群 revision。落后到保留窗口之外的 Watch 会被取消，不能只重试原历史版本。[官方 Watch 契约](https://etcd.io/docs/v3.5/learning/api/#watch-streams)

```text
目录 Watch 出错或关闭 → tx 将目录标为不可用
  → 重新读取完整快照及 revision R → 从 R+1 开始监听
  → 完成该轮初始化后恢复目录可用性 → 继续处理变化
```

统一服务入口 使用 Discovery Runtime 管理上述恢复；直接使用底层 Registry Watch 的调用方需自行处理返回错误。恢复目录不等于重新分配 Actor，也不授权接管失联 owner。

容量维护需要区分两件事：compaction 清理旧版本，让空间可被 etcd 后续写入复用；defrag 整理后端文件，才将空闲空间归还文件系统。删除测试键不能代替历史压缩。监控后端实际使用量、文件总大小、配额余量及写入延迟；不能只观察有效 key 数量。在线 defrag 会阻塞被整理成员的读写，由运维按成员和维护窗口安排，不放入 Login 或业务定时任务。[官方维护说明](https://etcd.io/docs/v3.5/op-guide/maintenance/)

短测数据库增量不代表压缩后的长期稳定占用，生产保留窗口和稳态容量需在实际部署条件下核验。压缩不等于备份恢复，恢复旧快照时仍须满足上述 revision 不回退到已发编号范围的要求。

## msgq 会话绑定

`modules/msgq.Server` 是 Gate 内嵌的 SID 邮箱，负责未确认下行、序号、Ack 裁剪、订阅及接入撤销。通信内核负责节点间业务下行，tx 不再维护独立 Sender、RoleRouter、SessionRouter 或发布流。

Redis 的 `<prefix>:session:v2:{SessionID}` 保存完整 RoleID/SID/CID/InstanceID；`<prefix>:role:{RoleID}` 保存 Gate 与代次；准入记录维护票据水位及独占接入。它们不保存下行载荷。Gate 重启或邮箱溢出后旧 SID 不恢复，客户端重新登录并按业务快照恢复；只有原 Gate 仍有原 SID 时才支持短断回放。

```go
bindings, err := msgq.NewRedisSessionStore(redisCommands, msgq.SessionRedisOptions{
    Prefix: "txgame:local", TTL: time.Hour,
})
if err != nil { return err }
mailbox, err := msgq.NewServer(msgq.ServerOptions{
    InstanceID: instance.ID, Store: bindings,
    MaxBacklogMessages: 1024, MaxBacklogBytes: 1 << 20,
})
if err != nil { return err }
local, err := msgq.NewLocalSessionClient(mailbox)
if err != nil { return err }
// local 交给 Gate 接入；业务通过 Response/Push/频道发送。
_ = local
```

会话归属与实体 UID 到服务实例的绑定相互独立。接入 Gate 用条件写建立/恢复 SID，换 CID 不替换未确认队列；旧 CID 不得续期、解绑或裁剪新接入。跨 Gate 顶号按旧角色/SID 撤销，不靠广播寻找连接。

### 进程内会话邮箱

`Server` 是 Gate 本地邮箱。Gate 的单播/批量下行委托调用本地 PubSession、BroadcastRole 或 BroadcastTopic；客户端累计 Ack 驱动裁剪。不要从其他服务直接调用这些本地接口或自行创建第二条远端发布通道。

```go
// Gate 本地邮箱只接收当前 SID/CID 已校验的累计下行 Ack。
err := mailbox.Confirm(ctx, msgq.ConfirmRequest{Header: header, Ack: 41})
if err != nil {
    return err
}

// Gate 下行委托把完整 业务帧交给确定的 SID；这是低层示例。
published, err := mailbox.PubSession(ctx, header.SessionID, encodedPacket)
if err != nil {
    return err // 队列到达 MaxBacklogMessages 时返回 msgq.ErrDownMsgOverflow。
}
_ = published.Seq

// Gate 以当前接入 context 读取邮箱；取消结束本次 Fetch。
downMsg, err := mailbox.Fetch(ctx, msgq.FetchRequest{Header: header})
if err != nil {
    return err
}
writeProtocolPacket(downMsg.Seq, downMsg.Payload)

// 同一 SessionID 重连：重置发送游标并丢弃已经 Ack 的前缀，未确认消息会重发。
nextHeader := msgq.SessionHeader{RoleID: 470001, SessionID: 99, ConnectionID: 8}
err = mailbox.Init(ctx, msgq.InitRequest{Header: nextHeader, Restore: true, Ack: 41})
if err != nil {
    return err
}
```

会话绑定使用 Redis `PX` 毫秒 TTL，`TTL` 因此必须至少为 `1ms`。例如
`TTL: 500 * time.Microsecond` 会在创建 `RedisSessionStore` 时返回
`msgq.ErrInvalidSessionOptions`，不会把截断后的 `0` 发送给 Redis。

`Fetch` 不在持有会话锁时等待，因此同一会话的 `PubSession` 不会被长轮询阻塞。`PubSession` 成功后，传入的
编码载荷的所有权移交给 msgq。`BroadcastTopic` 从调用开始即交接只读载荷，因为错误返回也可能已经部分入队。
调用方不得再修改、`append`、复用或归还该 `[]byte`，直至所有引用它的消息被确认或会话关闭；
`Fetch`/`FetchSome` 返回的 `Message` 同样只读。这样本地 topic 广播只保留一份已编码 BON 正文，多个会话条目共享它；
跨进程 gRPC 调用会在传输边界自然得到独立字节副本。`MaxBacklogMessages` 与 `MaxBacklogBytes` 分别限制未确认消息数量与
编码载荷总字节数；任一上限触发时当前会话会被移除并返回
`ErrDownMsgOverflow`，避免持续不确认的客户端无限占用 msgq 内存。客户端重连后由业务重同步恢复状态。

确认前缀后，msgq 会解除队列条目对编码载荷的引用；确认全部积压时直接释放条目数组，部分确认时按低水位整理剩余
条目，避免一次广播高峰长期保留过大的条目数组。正文不会在本地广播时按会话复制。

广播部分成功时不回滚健康邮箱，`ErrDownMsgOverflow` 与 `BroadcastResult` 同时返回。
gRPC 错误通过状态详情保留服务端投递统计；发送方不能因错误而向整组重发。
网络断开或超时可能无法收到统计，此时零值结果表示未知，不表示所有目标都未入队。

### 批量下行与本地 Topic

`Server.BroadcastRole(ctx, roleID, payload)` 向当前 MsgQ 内绑定该角色的邮箱分发，返回通用 `BroadcastResult`。
它与 `BroadcastTopic` 共用分发循环，不访问 Redis 寻址、不向其他 MsgQ 广播，不涉及上行序号。
角色索引只在 Session 初始化成功后加入；重连沿用邮箱，终止、溢出和失活清理移除订阅，最后一个邮箱移除后删除空索引。
新 Session 不复制已有邮箱的历史消息，已有 Session 恢复只重放自己的未确认消息。

`Server.PubRole(ctx, binding, payload)` 是本地版本校验入口：在同一个本地读锁内核对有效租期、RoleID、InstanceID、Generation 并取得邮箱快照，不访问 Redis。缺失或过期归属、错误实例、旧版本返回 `ErrSessionChanged`，不会投递到后续换代的新邮箱。

正式业务通过 Response、Push、Multicast/Broadcast/Publish 发送，由 Gate 委托写入本地 SID 邮箱；不再有 `msgq.Sender` 或独立业务发布 RPC。`System_PublishNotifyResp` 仅返回 InstanceId 和 Delivered，Delivered 表示成功接纳，不表示客户端收到；完整统计留在 Gate 本地验收。

`FetchSome` 与 `Fetch` 的确认语义完全相同：批量读取只前进发送游标，不会删除队列内容；客户端 Ack 后必须调用
`Confirm`，消息才会从重连恢复队列释放。

```go
batch, err := mailbox.FetchSome(ctx, msgq.FetchSomeRequest{
    Header: header,
    Max:    32, // 0 表示取出当前所有可发送消息。
})
if err != nil {
    return err
}
for _, message := range batch.Messages {
    writeProtocolPacket(message.Seq, message.Payload)
}

// 客户端实际收到整个批次后，再确认其中最大 Seq。
if err := mailbox.Confirm(ctx, msgq.ConfirmRequest{Header: header, Ack: batch.Messages[len(batch.Messages)-1].Seq}); err != nil {
    return err
}
```

Topic 是 **单个 msgq 实例的内存索引**，适合该实例已经承载的会话分组，例如同一个在线军团分片。它不是 Redis
Pub/Sub，也不自动跨 msgq 实例传播；全服或跨实例广播必须先由业务分发到各实例，再在各实例调用本地广播。

跨进程订阅与频道分发使用 原生 Subscribe/Unsubscribe/Publish；Gate 的订阅与批量下行委托映射到本地 SID/topic 索引。有效短断 SID 保留订阅，会话结束后清理，新 SID 不继承旧订阅。这里的本地 Topic API 不再提供单独的远端代理。

```go
import "errors"

if err := mailbox.JoinTopics(ctx, msgq.TopicRequest{
    Header: header,
    Topics: []string{"guild:9", "world:1001"},
}); err != nil {
    return err
}

result, err := mailbox.BroadcastTopic(ctx, msgq.BroadcastTopicRequest{
    Topic:   "guild:9",
    Payload: bonNotify,
})
if err != nil {
    // 已投递的会话不会回滚。检查统计后决定是否记录、重试或触发业务重同步。
    if errors.Is(err, msgq.ErrDownMsgOverflow) {
        reportSlowSessions(result.Overflowed, result.Skipped)
    }
    return err
}
_ = result.Delivered
```

`BroadcastResult` 中 `Attempted` 是接收者快照中的会话数，`Delivered` 是实际入队数，`Skipped` 表示快照后已关闭的
会话，`Overflowed` 表示因条数或字节积压无法入队的会话数。广播出现积压返回 `ErrDownMsgOverflow`，对应会话会被移除，
但结果保留已经成功投递的数量；框架不会伪造全量成功，也不会尝试回滚其他会话。

### 失活 Session 终止

`Server.Start` 使用服务全局 `WaitGroupContext` 启动后台终止循环。`OfflineTimeout` 是“最后一次客户端会话活动”到
终止 Session 的时长，默认 `180s`，采用既定的生产实践值；`TerminateDeadSessionInterval` 是检查本实例内存 Session
的间隔，默认 `2s`。该任务不读取、遍历或扫描 Redis key。经过当前 ConnectionID 校验的 `Init`、`Fetch`、
`FetchSome`、`Confirm`、`Touch` 和 Topic 管理等连接活动会更新本地活动时间；业务
`PubSession`、`PubRole` 和 Router 读取不会让已经断开的会话常驻内存。即使客户端持续发送心跳，只要最早一条
未确认下行已超过 `OfflineTimeout`，终止循环同样会移除会话，防止只收不确认的连接绕开积压保护。

Redis binding 的 TTL 仍由合法客户端活动续期，但生产 `RedisSessionStore` 会在本地合并续期请求：`Init`、`Rebind`
或一次成功续期后，只有达到 `TTL / 2` 的第一条活动才执行下一次精确续期，不会让每条心跳、上行、Ack 或 Fetch 都产生
Redis I/O。

标准项目通过 YAML 的 `services.msgq.offlineTimeout` 配置该时长。TCP 与 WebSocket 客户端必须主动发送心跳；建议
相邻两次 `System_Ping` 不超过 `15s`，使默认 `180s` 清理窗口能够容忍电梯等短时弱网和少量心跳丢失。`System_Ping`
仍是普通 UpMsg，携带的下行 Ack 由 Gate 本地会话句柄确认并刷新活动时间；服务端不会在没有客户端消息时替客户端续期。

```go
mailbox, err := msgq.NewServer(msgq.ServerOptions{
    InstanceID:                   serviceContext.Instance().ID,
    Store:                        bindings,
    MaxBacklogMessages:           1024,
    MaxBacklogBytes:              8 << 20,
    OfflineTimeout:               180 * time.Second,
    TerminateDeadSessionInterval: 2 * time.Second,
})
if err != nil {
    return err
}
if err := mailbox.Start(appContext); err != nil { // appContext 是 lifecycle.WaitGroupContext。
    return err
}
```

服务关闭时取消 `appContext` 并等待 `WaitDoneAndWaitGroupWait()`，终止循环会自然退出。需要测试或由项目自定义调度时，
可直接调用 `TerminateDeadSessions(ctx, now)`。终止会按完整 `(roleID, sessionID, connectionID, instanceID)` 条件解绑精确
binding、释放本地邮箱和 Topic 关系，最后一个邮箱退出后由维护循环协调释放角色归属。Redis 暂时不可用时该方法返回错误并记录日志，但仍
删除本机失活会话；精确 binding 由 Redis TTL 兜底过期。

<a id="gate-commands"></a>
### Gate 命令与下行结果

[Gate 服务](../../txgame/server/services/gate/registration.go)在 Init 将本实例的 `OneWay`、`Locator` 和 `rpc.Registrar` 传给 [gate.Options](../modules/gate/gate.go)，在业务端点登记[命令](../internal/cluster/gatecmd/commands.proto)。独立接入只提供单向投递时可省略 `RPC`。

调用方通过 [`s.CMods.OneWay.Gates()`](../modules/cluster/resources.go) 取得下行能力，绑定可调用 `s.CMods.OneWay.BindGate(ctx, gateID, cid, uid)`。这两类操作依赖 Actor 接收入口，仅启用定向 Tell 时返回 `lifecycle.ErrNotReady`。发起确认命令还须在 `Spec.Requires` 中直接声明 `rpc-client`。仅通过其他模组间接引入客户端不会获得调用权，缺少授权不会自动改走单向通道。

| 调用 | 成功条件 |
| --- | --- |
| `BindGate` | 原 Gate 核验 CID，绑定 UID 并写入 Locator。成功后调用方可立即按 UID 下行，不等待连接事件执行 |
| `Subscription` | 在指定物理连接或受管 SID 上完成订阅或退订。退订不撤回已入箱消息。多目标失败可部分生效 |
| `IsOnline` | 观察目标 Gate 当时的物理映射。无映射返回 `false, nil`。无法定位或通信失败返回错误。短断期间仍可能有有效 SID |
| `Push`、`Multicast`、`Broadcast`、`Publish`，末参为 `false` | 只报告本地提交结果，批量返回数为 0。接收方自行处理失效和拒绝 |
| 上述四项末参为 `true` | 等待 Gate 邮箱或原生连接接纳。批量返回已知接纳数和错误。只有无错误时才是完整结果。客户端消费与累计 Ack 另行推进 |

[确认调用](../internal/cluster/link/gate_commands.go)沿用更早的调用方期限，默认 3 秒，定位、并发投递和一次允许的纠偏共用预算。只有间接 UID 单播收到目标缺失且零接纳的专用回执，才可条件失效旧位置，改向不同 Gate 再发一次。委托必须原样返回 `gate.ErrNotFoundSession` 才能给出该证明。指定 Gate、原 CID、组合错误、裸 `NotFound`、取消或断链均不改投。

组播按目标去重，未指定 Gate 的 UID 组播逐个执行单播。广播和频道发布选择 Work、Busy 的 Gate。单个失败不取消其他目标，不重投整批。部分接纳时保留已知数量，超时目标的实际结果可能未知。普通与确认路径的频道名均为 1～255 字节，指定 Gate 的单批目标数为 1～65,535。确认请求的完整序列化大小还受业务 Unary 宿主的接收上限约束。

### 跨 Gate 会话控制

[SessionControlService](../modules/msgq/proto/msgq.proto) 只开放 `TerminateLogicalSession`，调用方必须提供角色和原 SID。标准内嵌邮箱服务在 Gate 实例独占的 gRPC Host 上登记该服务，不为业务下行另开 listener。

```go
if err := msgq.RegisterSessionControlService(registrar, mailbox); err != nil {
    return err
}
control, err := msgq.NewSessionControlRouter("gate", s.CMods.Discovery, bindings, s.CMods.RPCClient)
if err != nil { return err }
err = control.TerminateLogicalSession(ctx, roleID, oldSID)
```

控制路由器只定位已有会话。[InspectSession](../modules/msgq/admission_client.go) 是本地只读入口，直接查询权威许可，无需请求目标 Gate。逻辑退出按角色归属核对运行中的 Gate，通过调用方实例的 [Unary 客户端](design.md#instance-unary)定向发往原实例。无归属时只允许条件清理已脱离接入的原 SID，不新建邮箱。路由器不拥有连接，无需关闭。

终止成功表示指定 SID 已失效，包含旧 SID 早已被替换的情况。请求只针对原 SID，不会撤销新登录。取消或超时不能证明远端执行结果，不自动重投。接入、短断回放与当前连接退出仍走本地邮箱句柄。见[跨 Gate 时序](design.md#gate-session-control)。

**跨 Gate 接管调试。** 使用 [Debug 日志](#log-fields)按 `attrs.roleID` 关联两端，再核对旧、新 SID 和实例 ID。test、release 的默认 Info 级别不输出这些明细。

- 旧 Gate 的 `msgq admission retired` 记录条件写成功时的 `previousSessionID`、`sessionID=0` 和 `attached=false`。这只证明本次许可变更，重复终止已失效的 SID 不会再次记录撤销。
- 新 Gate 的 `msgq terminate session RPC returned` 记录实际目标、gRPC 状态及返回时的调用方上下文错误。按 `targetInstanceID` 核对 `rpc connection retiring` 和 `rpc connection closed`，区分停止借用与物理关闭。不能仅凭取消推断旧 SID 仍有效。
- txgame 的 `gate takeover previous session termination` 关联旧 SID 和申请接管的 `requestedSessionID`。新 SID 的 `msgq session attached` 证明邮箱接入已登记，后续业务准备和客户端 Ready 仍需分别核对。
- 排水期间用 `rpc host drain started` 和 `rpc host drain returned` 核对宿主等待结果。`shutdown observer stopped waiting` 只表示某个等待者超时或取消。

`Server.Stop` 阻止新建和恢复，撤销接入并等待实际解除，随后条件释放会话归属；失败保留未完成资源供有限重试。客户端 Ack 仍是裁剪依据，网络发送成功不等于客户端确认。

真实 Redis 会话条件写回归：

```bash
TX_REDIS_ENDPOINT=127.0.0.1:6379 go test ./modules/msgq ./tests -count=1
```

## Gate 玩家接入

`modules/agent` 仅保留 AccountAccess、AccountCommands、RoleSelection、IdentityResolver 与 WebSocketOptions。它不再定义 Frame/Transport/Dispatcher，也不执行 Serve 循环；正式连接和业务收发由 Gate 管理。

```text
tx/modules/agent/
├── types.go              # 已验签账号的选角入口、可信身份与恢复凭据
└── websocket.go          # 同源/明确 Origin 白名单校验

txgame/server/services/gate/
├── network.go            # 原生 TCP/WS 接入及进程关闭
├── control.go            # 账号、恢复、Ready、Ack 和退出控制 Route
├── downlink.go           # 下行委托 → SID 邮箱 → 原生连接
└── sessions.go           # 本地邮箱接纳与跨 Gate 撤销协调
```

Login 返回账号票据与已确认角色列表。Gate 验票后建立连接私有 AccountCommands，客户端显式建角/选角；只有选角成功才分配 SID。Gate 完成本地邮箱接纳，向实际 Game 宿主调用内部 Role.Enter 并更新 Gate/CID 绑定，成功后发送 Ready。普通业务直接交给 原生 Route；不重复执行旧 Agent 寻址或转发循环。

短断向原 Gate 提交恢复凭据和最后 Ack。原 SID 仍有效时换绑新 CID、完成角色准备后回放；原 Gate 重启、会话结束或缓冲溢出则重新登录并恢复业务状态。旧 CID 的 Ack 不能裁剪新接入；跨 Gate 顶号仍通过显式会话控制确认旧 SID 撤销。

### 线上帧与累计 Ack

TCP 与 WebSocket 使用同一份 帧：长度 4 字节、标志 1 字节、Route 4 字节、请求 Seq 4 字节。业务 Route 由 txgen 生成。账号/恢复/退出由控制 Route 处理；ReplayRoute 的正文先写 8 字节 SID 下行序号，再包含完整业务 帧，原业务 Route/请求 Seq 不改写。

客户端处理完消息后发送 AckRoute 的累计 Ack；回放序号与业务请求 Seq 不混用。邮箱仅按当前 SID/CID 接受确认，不因传输接纳自动裁剪。TypeScript 的 FrameKind 只用于客户端状态表达，不是另一份线上帧头。具体编码见 txclient 的 `src/protocol/frame.ts`，原 SID 回放与旧 Ack 隔离由正式 Gate 回归验证。

## 内部调用与 gRPC 控制端点

业务 Tell/Call 使用 txgen 生成的 Client；不再提供 tx Delivery/Result、Sender、ServiceRoute 或 CModRPC.Client。普通业务取消/超时不意味着远端未执行，不自动重投。

[`modules/rpc.Host`](../modules/rpc/host.go) 负责实例独占的业务端点。每批仅接收 Unary 方法，登记失败整批不生效。服务直接声明 `cmod.Require("rpc")`，在 `CMods` 字段中接收 `RPC txrpc.Registrar`，其中 `txrpc` 指 `github.com/ngnl47/tx/modules/rpc`。在 `Init` 中登记方法，关闭权归宿主。

```go
err := s.CMods.RPC.Register(func(registrar grpc.ServiceRegistrar) error {
    return msgq.RegisterSessionControlService(registrar, mailbox)
})
```

这里展示的是邮箱内部的登记步骤。txgame 的 Gate 直接把 `s.CMods.RPC` 传给[内嵌邮箱](../modules/msgq/service/service.go)，由邮箱登记跨 Gate 的 SessionControlService，项目无需重复登记。出站会话控制与 Actor Call 借用同一实例的 `s.CMods.RPCClient`。

[实例定向客户端](../modules/rpc/client.go)单独声明 `cmod.Require("rpc-client")`，在 `CMods` 中接收 `RPCClient txrpc.Client`。只需要调用时无需声明 `rpc`。以生成的会话控制客户端为例，路由器确认原 Gate 实例后绑定目标。

```go
target := s.CMods.RPCClient.Target(instanceID)
client := msgqpb.NewSessionControlServiceClient(target)
_, err := client.TerminateLogicalSession(ctx, &msgqpb.LogicalSessionRequest{
    RoleId: roleID, SessionId: oldSID,
})
return err
```

上例说明路由器内部的接线。业务通过会话控制路由器操作，保留其归属核验与条件清理。传入服务实例 ID，保留调用方操作期限。框架每次调用解析地址、借用连接并附加一次目标身份。服务端拒绝缺失、多重或不匹配的目标。调用方不持有连接关闭权。超时或断连后不自动重投。参见[实例装配与排水](design.md#instance-unary)。

### 生成 proto

proto 源与生成脚本由 tx 维护。脚本按包名生成，发布流程可以只编译需要导出的 proto 包。
生成入口强制要求 `protoc --version` 输出 `libprotoc 36.0`，对应生成文件头的 `protoc v7.36.0`；
版本不匹配时，在调用 Go、插件及写入生成文件前失败退出，不能通过 `PROTOC` 绕过检查。

```bash
cd /Users/a47/workspace/tx

# 查看可生成包。
./cmd/protoc/run.sh --list

# 使用当前 PATH 中的 protoc，生成入口会自动校验 36.0 基线。
PROTOC="$(command -v protoc)"

# 仅生成 msgq 会话邮箱契约。
PROTOC="$PROTOC" \
GO_BIN=/Users/a47/sdk/go1.26.5/bin/go \
./cmd/protoc/run.sh msgq

# 仅生成运维控制面契约。
PROTOC="$PROTOC" \
GO_BIN=/Users/a47/sdk/go1.26.5/bin/go \
./cmd/protoc/run.sh control

# 仅生成 Gate 确认命令。
./cmd/protoc/run.sh gatecmd

# 一次生成 control、msgq、gatecmd。
PROTOC="$PROTOC" \
GO_BIN=/Users/a47/sdk/go1.26.5/bin/go \
./cmd/protoc/run.sh --all
```

脚本需要以下外部工具，且不会自动下载或修改开发环境：

```bash
# 安装官方 Protocol Buffers 发行版后，将 protoc 路径传给脚本。
# 当前生成基线为 protoc 36.0；生成前必须看到 libprotoc 36.0。

GOBIN="$HOME/go/bin" /Users/a47/sdk/go1.26.5/bin/go install \
  google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11
GOBIN="$HOME/go/bin" /Users/a47/sdk/go1.26.5/bin/go install \
  google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
```

将 `protoc`、`protoc-gen-go` 和 `protoc-gen-go-grpc` 放入 `PATH` 后，也可以不设置 `PROTOC` 与
`GO_BIN`。生成的 `modules/control/pb/*.pb.go`、`modules/msgq/pb/*.pb.go` 都属于版本化源文件，应与对应
`.proto` 一起提交。仅重生成协议源有变更的包，避免无关生成差异。

## Lifecycle 与运维排水

`lifecycle.WaitGroupContext` 是正常关闭的任务账本：`Go` 用于启动后台循环，`Enter` 用于登记已在当前 goroutine 中执行的工作。`Cancel` 后不再接受新任务，但仍会等待此前登记的任务；调用方不再直接操作 `sync.WaitGroup`。

```go
root := lifecycle.NewWaitGroupContext(context.Background())
if err := root.Go(func(ctx context.Context) {
    runPeriodicWorker(ctx)
}); err != nil {
    return err
}

ingress := lifecycle.NewIngress(root)
done, err := ingress.Enter() // 业务入口开始工作时登记。
if err != nil {
    return err
}
defer done()
handleRequest()

// 发布时先封口，等待已受理请求；最后才取消根 context。
ingress.BeginDrain()
if err := ingress.Wait(); err != nil {
    return err
}
root.Cancel()
root.WaitDoneAndWaitGroupWait()
```

`Ingress` 只属于网络入口或 Actor/RPC 接收器，不能被 `Procedure`、`db.Save`、`db.SaveChange` 或 Store 读取。排水中已受理的业务必须继续完成；存储可用性仍只由 Redis/Mongo 的实际 I/O 错误和项目健康闸门决定。

`lifecycle.Admission` 是服务入口的最小公共接口。生成的 Actor 接线登记已接纳的工作；关闭后拒绝新工作，已开始的 Handler、Procedure 与待写数据保持排水边界。Gate 停止接入后仍可凭已取得的资格解绑。[Gate.Shutdown(ctx)](../modules/gate/gate.go) 用剩余期限办理登记，物理接入仍须实际退出。返回 `component.ErrStopDeferred` 时保留成员登记资源，后续调用只补做未完成的注销。

`ingress.BeginDrain()` 封闭当前入口，此后该入口拒绝新工作，不支持按命令名或 `CommandHash` 放行。服务外部入口和 Actor 执行入口分阶段关闭。充值回调、发奖等需要可靠投递的任务可先写入[持久队列](#task-cmods)，队列按策略重投，业务负责幂等。`CommandHash` 只负责协议身份和路由。

`modules/control` 是独立的运维 gRPC 契约。生命周期面提供 `Status`、`Drain`、`WaitDrained`。项目只需适配 `control.LifecycleController`；控制面不依赖 GD、Store、Procedure、Redis 或 Mongo：

```go
grpcServer := grpc.NewServer()
if err := control.RegisterLifecycleService(grpcServer, coordinator); err != nil {
    return err
}
```

[`Drain`](../internal/framework/drain.go) 先关闭服务外部准入，通知主动输入停领，等已领取的本地工作实际结束后才关闭 Actor 执行入口并将目录标记为 `draining`。在此之前，[已领取任务仍可调用 Actor](../server/declared_input_test.go)。`WaitDrained` 等待全部实例完成业务交接。已接纳工作与业务 RPC 在途响应结束后，宿主等待事务、服务 Flush 和模组排水，再逐实例确认正常退出并撤销业务登记。进程业务租约撤销成功后发布 `drained`。此时仍保留 Control 与根上下文。

控制端口可能早于服务启动完成就开始监听。宿主仍在启动时，本地 `Server.Drain` 返回 `lifecycle.ErrNotReady`。通过控制面发起时，该轮状态为 `failed`，`WaitDrained` 返回错误。等待服务启动成功后须重新发起，不能依据进程发现的 `Running` 判定服务已开放或已排空。

Control、本地 `Server.Drain`、`Stop` 和 `Run` 共用[业务交接进度](design.md#shutdown-progress)。`Status` 也能看到本地发起的排水。每次等待绑定加入时的结果。控制面报告 `failed` 后可以显式重试，已经封闭的入口保持关闭。模组的停领与等待、服务的排水回调与在途请求等待分别记账。只重试未完成步骤，回调返回失败时须允许再次调用。

| 上下文 | 谁持有，何时结束 |
| --- | --- |
| 运行信号 | `Run(ctx)` 在启动期将取消传给启动钩子。运行期收到取消后发起或加入完整关闭 |
| 进程根 | 宿主保留已接纳工作所需的环境，完成必要写回、服务收尾与正常退出确认后再取消根并等实际退出 |
| 本轮工作 | Control 异步排水使用独立期限。`Run` 发起关闭时也独立计时。本地 `Drain` 或 `Stop` 取得执行权时，调用方的取消和更早的期限同时生效 |
| 观察者 | `txctl --timeout`、`WaitDrained` 和并发加入的本地调用仅约束各自等待。控制 RPC 返回不会撤销工作。`Run` 加入时等待原执行者实际返回 |

`server.RuntimeConfig.Lifecycle.DrainTimeout` 零值默认 5 分钟。等待启动结束也计入 `Stop` 的预算，配置仍在解析时使用调用时可见的基础配置。接续**正在执行**的业务排水时，完整关闭沿用两者较早的绝对截止时间，后续阶段不重置期限。业务交接已经独立完成后才收到 `SIGTERM`，完整关闭取得自己的预算并跳过成功阶段。

工作期限到达会通知执行者取消。同步钩子尚未返回时，观察者可能已超时，控制状态仍可为 `draining`。控制面发起的排水失败后记录具体原因。在途请求未结束时日志包含服务名与 pending 数量。

```text
server drain failed timeout=5m0s err="framework: drain service \"game\" with pending 3: context deadline exceeded"
```

正常发布仍建议等 `WaitDrained` 返回 `drained` 后发送 `SIGTERM`，收集退出结果。[直接终止](IMPLEMENTATION_PLAN.md#sa4-d)验证业务交接是否独立于物理清理。仅发送 Drain、等待超时或返回 `failed` 均不能证明交接完成。工作超时保留原工作与依赖，执行者返回后可显式重试。并发 `Stop` 在取消根之前调用控制口的 `Shutdown(ctx)`，等待已接纳的控制响应发出。

正常 `Stop` 在入口排水或组件最终持久化失败时立即返回错误，保持入口关闭并保留服务、Actor、存储和运行身份资源；再次调用可继续尝试。组件按逆依赖顺序排水，失败处暂停，重试不重复已成功的组件。项目 Drain 回调必须可重试，后台任务不能在最终 Flush 后继续写入。

`Run` 在退出触发后发起或加入[进程关闭](../internal/framework/shutdown.go)。各服务的工作和各实例已接纳的事务全部排空后，才进行服务 Flush、最终写回及依赖释放。数据所有者在同一预算内有限重试未确认记录。即使唤醒 `Run` 的外部 `Stop` 已因根任务超时返回，`Run` 也只取该轮结果。最终具体错误返回入口并记录，入口必须非零退出。显式 `Stop` 仍保留失败阶段供调用方处置；运行身份失效沿用独立故障路径。

关闭仍以进程为单位。需要分别启停时部署为单进程单服务。服务声明 `procedure` 后，通过注入字段 `s.CMods.Procedure` 或 `txruntime.Procedure(ctx)` 借用本实例的 Executor。宿主等待全部实例的 Call 和 Submit 完成后，再调用任一服务的 `Flush`。各实例的 WriteBack 随所属 Procedure 排水，此时所依赖的存储仍然可用。

已完成操作留下的错误可由 `server.CModShutdownReporter.ShutdownError()` 报告。它只读已有结果，不做 I/O 或重试。宿主即使因必要写入失败而延期，也会把登记错误合并给调用方。普通 Stop、Drain 直接返回的错误无需重复登记。

## Actor 实体与 Gate 邮箱

<a id="服务级-node-装配"></a>
<a id="actor-communication"></a>
### ActorRuntime 与服务通信装配

在 `Spec.Requires` 中直接声明 `cmod.Require("actor-runtime")`，通过 `s.CMods.ActorRuntime` 取得 [`*actor.Runtime`](../modules/actor/actor.go)。在 `Init` 中登记 Kind、共享方法和 `OnClose` 钩子，全部服务完成初始化后才开放执行。`Task` 用于登记已接纳工作的收尾。[宿主](../server/cmod_actor_runtime.go)独占执行内核及关闭权。仅需[本地执行](../server/actor_runtime_test.go)时无需定位、服务发现、RPC 或单向监听。

**[定向 Tell](../server/cmod_oneway.go)** 只需直接声明 `cmod.Require("oneway")`，注入 `OneWay *cluster.OneWay`。已知目标实例和实体 ID 时，可用 `cmd.NewActors(nil, s.CMods.OneWay.Tell).FightroomAt(instanceID, roomID)` 创建只有 Tell 能力的引用。需要 Call 时传入单独授权的 `RPCClient`。见 [Game](../../txgame/server/services/game/resources.go) 和[仅发送示例](../../txgame/server/services/sched/communication_test.go)。

准备完成前投递返回 `lifecycle.ErrNotReady`。若本实例还接收 Actor 消息，接收入口在通信资源释放前已进入 `Shut` 时返回 `actor.ErrNodeShutdown`。成功仅表示发送方本地接纳，提交后不得修改或复用正文。只发 Tell 的实例在启动时校验单槽预算，首次投递时才订阅目标成员。它无需定位 Redis、接收监听或本地 Actor。

**[承载实体](../server/cmod_entity_host.go)** 由 `entity-host` 声明。框架在公布时设置 `entityHost`，在业务收尾后负责正常退出证明。[Sched](../../txgame/server/services/sched/registration.go) 使用 ActorRuntime、Locator、Discovery 和业务 Unary 承载实体，无需单向收发。只有需要申请本机归属的服务才持有 `EntityHost *server.EntityHost`。

**[接收 Actor 消息](../server/assembly.go)** 时，在 `Spec.Requires` 中使用 `OneWayOptions` 代替无参数的 `oneway`。以下为受管服务接收 Gate 上行与内部 Tell 的声明。

```go
spec := server.ServiceSpec{
    Name: "game",
    Requires: []cmod.Requirement{
        cmod.Require("discovery"),
        cmod.Require("locator"),
        cmod.Require("actor-runtime"),
        cmod.Require("entity-host"),
        server.OneWayOptions{ReceiveActors: true},
    },
}
```

[Game](../../txgame/server/services/game/registration.go) 和 [Pvp](../../txgame/server/services/pvp/registration.go) 在此基础上按需声明 Unary 等能力。接收入口在 `Init` 前挂接到本实例的 ActorRuntime。手写路由与连接事件用 [`ActorRuntime.AddRouteHandler`、`AddEventHandler`](../internal/actorruntime/view.go) 登记。`ID()` 和 `Name()` 分别返回服务实例 ID 和服务名。Gate 按[接入契约](#gate-commands)自行提供玩家接入和下行接收，声明无参数 `oneway` 和 `locator`，无需 ActorRuntime。

应用与生成代码使用 tx 的公开包，无需同级 Due 仓库。升级时一起核对 tx、配套 txgen 模板和各端生成物。现行交接证据见 [GD5-D4](acceptance/cluster-communication-gd5-d4-20261227.md)，原迁入证据见 [DA6 独立验收](acceptance/due-absorption-da6-20261220.md)。

[单向接收入口](../modules/cluster/resources.go)准备监听参数时读取[通信配置](../modules/cluster/deployment.go)。`TX_CLUSTER_CONFIG` 指定 TOML 文件或包含 `etc.toml` 的目录，默认文件为 `./etc/etc.toml`。Gate 和 Actor 接收端的[单向通信](design.md#oneway-messaging)分别读取 `cluster.gate.addr`、`cluster.node.addr`。业务 Unary 使用实例 RPC 监听配置，已停止读取 `transport.grpc.server.addr`。成员记录的 `oneway` 公布 `oneway://主机:端口`，业务 Unary 的 `endpoint` 独立登记。单向通道按需异步拨号，拨号或握手失败结束该代，已接纳帧不跨代重投。

[按实例依赖闭包转换配置](../../txgame/server/internal/config/framework.go)时，Locator 从 `Config.Cluster` 取得定位 Redis 地址和命名空间。仅选择定位能力无需提供监听配置、通信预算或注册中心地址。txgame 在[原始发现前缀](../../txgame/server/internal/config/model.go)后追加一次 `/locator`。外部探针直接读取 clusterctl 返回的 `locatorPrefix`。同版重启要保留原定位库和前缀，换地址或新建空库都不能代替[交接检查](adr/0004-cluster-communication.md#cutover)。txgame 在 `HasCMod(server.CModActorRuntime)` 时通过现行 `Config.NodeUnmarshal` 提供 BON 解码器，在 `HasCMod(server.CModOneWay)` 时通过 `Config.NodeFailures` 绑定通信失败观测。业务 Unary 的观测随 RPC 或 RPCClient 启用。启用 Discovery 时它先于 OneWay 就绪。受管通信入口与 ActorRuntime 均使用所属服务实例 ID。

显式声明 `cmod.Require("locator")` 可注入 `Locator *cluster.Locations`，独立完成权威查询、条件写入及退出证明查询。需要选择实体宿主时再声明 `cmod.Require("discovery")`，注入 `Discovery location.Discovery`，用 `s.CMods.Locator.Authority(s.CMods.Discovery)` 组合定位器。仅通过其他模组间接启用 Locator 不授予字段注入权。参见 [Sched 装配](../../txgame/server/services/sched/registration.go)。

受管服务在本实例内分别借用 [OneWay](../modules/cluster/resources.go)、[Locator](../modules/cluster/locator.go) 和发现目录。同进程合启也不跨服务借用通信资源或取得关闭权。`Config.Cluster` 仍承载通信与定位参数。

独立工具通过 `cluster.Config.Open(ctx)` 取得 `*cluster.Owner` 并负责 `Close`。用 `owner.Members(ctx, kind)` 观察通信成员，用 `owner.Authority()` 核验实体归属。指定 `DirectoryPrefix` 观察受管登记时按需查询权威快照，不开启常驻 Watch。`Members` 只含单向成员。判断 Sched 等仅提供 Unary 的实体宿主是否可用，应核对实例登记和实体承载资格。服务内的高频选址使用 Discovery 维护的本地目录。

[关闭契约](../server/shutdown_result_test.go)要求先封闭新准入，再按[各自的等待职责](design.md#node-drain)等 Actor、关闭钩子、Task 和服务工作实际退出。正在申请的绑定须完成，存量 Locator 归属不参与退出计数，保留给后续条件接管。Hang 公布失败随关闭结果上报，本地排水与必要写回仍继续。真实等待未完成、写回失败或退出确认失败时保留依赖。必要写入和业务收尾成功后，各实体宿主通过 Locator 按服务实例 ID 登记正常退出。全部证明成功后宿主才撤销进程发现租约。撤销失败可续做，不重复已成功的确认。物理释放时，各资源所有者按逆依赖顺序关闭通信与存储。索引式 Fusion 的[提示排水](#fusion-indexed)不保证 MongoDB 已落盘。

### 原生分派、调用与生命周期

[生成入口](../../txgen/docs/due-native-declarations.md)区分业务方法、单向路由和 Unary 服务，启动方须传回登记错误。`BindX(kind.AddMethod, …)` 绑定共享方法，`RegisterXRoutes` 选择单向入口可接收的路由，`RegisterXService(s.CMods.RPC, dispatch)` 登记 Actor 方法。仅装配 ActorRuntime 时可以绑定方法，尝试公开单向路由会返回错误。Unary 宿主核对唯一目标实例并绑定它的 Provider。生成端解包后交付 `call.Request`，由应用按方法决定查找或激活。

`cmd.NewActors(s.CMods.RPCClient, s.CMods.OneWay.Tell).WithResolver(resolve)` 借用实例定向 Unary、单向投递和实体定位能力。只发起 Actor Call 的 Gate 将 `send` 传为 nil。明确宿主时使用 `XAt(instanceID, uid)`。[OneWay.Tell](../internal/cluster/link/oneway.go) 只接受已解析的远端实例 ID，不在目标为空时退回 Gate 上行选路。缺少当前方法所需的发送能力时，生成方法在定位前返回错误，不触发首次绑定。入站授权与出站能力独立，见[实际时序](design.md#instance-unary)。

- [`lifecycle.New(s.CMods.ActorRuntime, kind, capacity, authorize)`](../modules/actor/lifecycle/entities.go) 返回 `(*Entities, error)`。通过 `Entities.Kind()` 装配一次共享方法和所需路由。[冷建核验](../../txgame/server/internal/routing/entities.go)和 [Submit](../internal/actorruntime/actor.go) 都绑定目标实例的 Provider。跨实例保留调用期限和 Trace，隔离来源事务与缓存，同实例保留原操作。客户端普通帧在[准入时](../internal/actorruntime/request.go)只查本地实例，按需使用本代 `Actor.Bind(uid)` 建立玩家绑定。
- `Entities.Lookup(ctx, id)` 只查，`(nil, nil)` 表示确认缺失。`Entities.Activate(ctx, id)` 限有创建权限的入口，返回本代句柄、新建标记和错误。Work 冷路径在实例表锁外核验宿主，Busy 只复用。`Actor.RequestStop()` 请求本代停止，外部可等 `Done()`。
- 有客户端方法时，`RegisterXRoutes(kind, selected, bound, encode)` 选择上行并指定是否按本代玩家绑定寻址。`encode func(error) (actor.Message, error)` 在装配期提供拒绝响应的路由和正文。[框架](../modules/actor/call/routes.go)复制正文，编码失败使登记失败。可信上行被拒绝时按原 CID 与 Seq 至多提交一次。`BindX` 的业务错误回调仍在执行期使用。
- 仅开放内部 Tell 的 Kind 使用 `RegisterXRoutes(kind)`。Tell 只查已有实体，不等待执行结果，准入拒绝不回包。
- `call.GateRoute(method, fail)` 用于手写有序路由。只要普通入口含手写路由或配置 `PostRoute`，该实例的全部普通消息都经过有序 Router。纯静态入口由读协程直接尝试入箱。两条路径[共用交接与清队契约](design.md#oneway-messaging)。
- `call.Do(ctx, actor, call.Request{…})` 使用已由可信接收端建立来源的 ctx 和独占载荷。`DirectChannel` 仅标明直连观测通道（Direct 或 KCP）。业务方法仍须核验来源。提交拒绝或消费者确认跳过时调用可选的 `NotStarted`，可能晚于等待方离开。已开工的执行结果独立交付，取消或 panic 不证明未执行，普通请求不重投。

### 角色归属基础 API

`location.Authority.Resolve(ctx, uid, service, create)` 借用 Locator、Discovery 的实体资格查询和退出确认，可供不装配 ActorRuntime 的 Gate 使用。`create=false` 禁止首次绑定，但可条件清理正常退出且已摘除的旧宿主。`location.Resources.Resolve` 从调用方的只读 `location.View` 查询位置及成员，`create=false` 保持只查不写。允许创建时，变更绑定由 `Authority` 通过 `Bindings` 执行。此视图必须覆盖目标服务的实际宿主。定位只提供 Unary 的 Sched 时使用 `Authority.Resolve`，单向接收名单不包含这类实例。两者在允许创建时均使用原子绑定。生成调用通过 `location.Resolver` 接收装配方的定位策略，实体定位失败或 Unary 借用连接失败可用 `errors.As` 识别 `*location.ResolveError`。生成层用 `rpc.IsNotSent` 检查本次 Invoke 的直接错误。它不能证明此前的绑定未生效。发送后超时、断连或远端同码错误均不能按本地定位失败处理。见 [Actor 归属与调用时序](actor-placement.md#按实体-id-调用)。

可变关联使用 [`(*server.EntityHost).BindLocal(ctx, uid) (created bool, err error)`](../internal/cluster/entityhost/host.go)。仅已公布的 Work 实例能申请。先判断错误，再判断是否有本次新增的证据。

| 返回值 | 调用方处理 |
| --- | --- |
| `true, nil` | 确认本次新增。后续业务准备失败且仍持有本次关系时，可按条件撤销 |
| `false, nil` | 已确认归属本机。可能是已有关系或 SDK 重试，不能据此回滚 |
| `actor.ErrBindingConflict` | 其他实例获胜，不公布关联 |
| `actor.ErrBindingUnknown` | 未得到确定结果，不公布、不重投、不盲目解除。用 `errors.Is` 可同时识别底层错误 |
| 参数、公布或准入检查失败、提交前已取消 | 未提交，无需撤销 |

调用方在同一实例内串行处理同一 UID 的关系变更。业务资格就绪后才用 `Actor.Bind(uid)` 公布本地关联。退出先停止业务使用，执行 `Actor.Unbind(uid)`，再用 `s.CMods.EntityHost.UnbindLocal(ctx, uid)` 按本实例 ID 条件释放。旧句柄和已入箱工作仍需按业务要求复核资格。直接指定宿主的 `s.CMods.Locator.BindNode` 限于调用方独占的新实体编号，不用于可变关联。

Gate 内嵌邮箱保留 SID/CID/Ack 和短断回放；通信 Actor 的显式销毁、业务实例和邮箱生命周期分别管理。JetStream 可靠任务不依赖旧 Actor 信封。

### 运维控制命令

```sh
./txctl --endpoint 127.0.0.1:9100 status
./txctl --endpoint 127.0.0.1:9100 drain
./txctl --endpoint 127.0.0.1:9100 --timeout 5m wait-drained
```

`drained` 表示本次[业务交接](#内部调用与-grpc-控制端点)已完成，包括必要写回、正常退出证明和登记撤销。索引式 Fusion 仍按其异步回写契约运行。进程入口通过 `Stop` 完成物理释放。旧 Slot 管理命令及 CModActor 已删除。

## 类型注解

type 级注解支持 marker 和带参数两种形态。无参数时，下面两种写法等价：

```go
// @genData
// @genData:``
```

带参数时，参数统一写在反引号内。单值写法会默认映射到 `value` 参数：

```go
// @comment:`"角色"`
// @comment:`""`
```

上面两行会分别解析为 `Argument{Name: "value", Value: "角色", HasValue: true}` 和
`Argument{Name: "value", Value: "", HasValue: true}`。多参数写法使用 Go struct tag 语法：

```go
// @storage:`mode:"fusion" delaySaveTime:"600" delayDelTime:"86400"`
// @genEnum:`gcgc:"true" gcvo:"true"`
```

解析后会统一得到 `anno.Directive`。`Directive.Arguments` 保留参数声明顺序、重复项以及键值参数和裸 flag 的区别；
普通调用方可用 `Param(name)` 读取最后一个同名键值参数，只有需要消费重复项时才直接遍历 `Arguments`。

`anno.ParseTypeTagLine`、`anno.ParseTypeDoc` 和 `anno.ParseStructTag` 使用 tx 内置注解定义。名称带
`WithDefinitions` 的高级入口严格使用调用方提供的白名单，不会为空白名单补入内置定义：

```go
type CacheTag struct {
	TTL int
}

defs := anno.Definitions{anno.TypeTag[CacheTag]("cache")}
directive, err := anno.ParseTypeTagLineWithDefinitions(
	"// @cache:`ttl:\"600\"`",
	defs,
)

// 空白名单表示不接受任何注解；这里会返回 anno.ErrUnknownTag。
_, err = anno.ParseTypeTagLineWithDefinitions(`// @storage`, nil)
```

`astscan.Options{}` 是另一个明确的默认入口：`Annotations` 为空时扫描器使用
`anno.BuiltinDefinitions()`。需要扫描自定义注解时应传入完整白名单；扫描器不会猜测自定义定义是否要与内置定义合并。

### field tag 解析规则

field 级注解来自 Go struct tag，外层遵循 Go 原生 struct tag 规则：

```go
Items map[int32]*GDItem `comment:"拥有物品" json:"items,omitempty" redis:"subKey:items"`
```

- 外层 tag 项之间用空格分隔。
- 每项是 `key:"value"` 形式。
- value 必须是双引号包起来的字符串。
- `anno.ParseStructTag` 会先通过 Go 标准库读取已注册注解名对应的 value，再解释该 value。

内置 storage 相关 field tag 的 value 使用紧凑语法：

```go
redis:"subKey:items,fullUpdate"
mongodb:"index,unique,expireAfter:0"
```

- 逗号 `,` 分隔多个片段。
- `key:value` 表示带值参数，得到 `Argument{Name: key, Value: value, HasValue: true}`。
- 没有冒号的片段表示裸 flag，得到 `Argument{Name: flag}`。
- 片段两边空格会被裁剪，空片段会跳过。
- field tag 的单值不会自动映射到 `value` 参数；type 注解的单值规则只作用于 type 级注解。

字段名类 tag 不属于内置注解解析结果，由 AST 扫描直接读取。Go 字段名是框架内部字段身份；
`json`、`bson`、`msgpack` 分别决定对应后端的物理字段名。`alias` 只是输入侧语法糖，如果写了
`alias:"rid"`，会同时作为 JSON、BSON、Msgpack、Redis 的默认字段名；写了 `alias` 的字段不能再写
`json`、`bson` 或 `msgpack`。不写 `alias` 时，各后端 tag 可以各自命名，例如
`json:"roleId,omitempty" bson:"roleId,omitempty" msgpack:"roleId,omitempty"`。

### type 注解字段表

| 注解 | 字段 | 必填 | 取值 | 说明 |
| --- | --- | --- | --- | --- |
| `@storage` | `mode` | 是 | `redis`、`mongo`、`fusion` | 选择存储模式。`redis` 只写 Redis；`mongo` 只写 Mongo；`fusion` 使用 Redis 热数据加 Mongo 延迟回写。 |
| `@storage` | `delaySaveTime` | fusion 建议必填 | 秒数字符串或 Go duration | Redis 热数据变更后，经过多久进入 Mongo 回写。别名：`saveTime`、`delaySave`。 |
| `@storage` | `delayDelTime` | Redis/Fusion 热数据建议必填 | 秒数字符串、Go duration 或 `-1` | 热数据目标保留时间。Redis-only 与 Fusion 纯净回源缓存将其作为 TTL；Fusion 脏热数据等待可靠回写后再淘汰。不表示 Mongo 删除延迟。正数 TTL 至少为 `1ms` 且必须使用整毫秒，例如 `1500ms` 会原样写入 Redis。别名：`delTime`、`delayDelete`。 |
| `@storage` | `memoryCache` | 否 | 秒数字符串或 Go duration | 预留本地内存缓存时间配置，当前 runtime 不把它作为核心路径。 |
| `@redis` | `routeType` | 是 | 字符串 | 路由配置名，用来在 yml 路由表中选择 Redis endpoint。别名：`shardType`、`config`。 |
| `@redis` | `routeBy` | 是 | Go 字段名 | 路由字段，决定 Redis endpoint 与 Redis Cluster hash tag。别名：`shardBy`。 |
| `@redis` | `idField` | 是 | Go 字段名 | 业务记录主键字段，用于生成记录 key。别名：`id`。 |
| `@redis` | `key` | 是 | 字符串 | Redis key 前缀，例如 `role`，最终 key 类似 `role:{1001}`。 |
| `@redis` | `storeType` | 否 | 字符串 | 预留存储类型标记。 |
| `@redis` | `omitempty` | 否 | flag 或布尔字符串 | 空文档写入策略标记。 |
| `@mongodb` | `routeType` | 是 | 字符串 | 路由配置名，用来在 yml 路由表中选择 Mongo endpoint。别名：`shardType`、`config`。 |
| `@mongodb` | `routeBy` | 是 | Go 字段名 | 路由字段，决定 Mongo endpoint。别名：`shardBy`。 |
| `@mongodb` | `idField` | 是 | Go 字段名 | 业务记录主键字段；runtime 会通过该字段的 `bson` tag 推导 Mongo filter 字段。别名：`id`。 |
| `@mongodb` | `collection` | 是 | 字符串 | Mongo collection 名称。别名：`c`、`col`。 |
| `@mongodb` | `enableSharding` | 否 | flag 或布尔字符串 | 标记该 collection 开启分片语义；当前主要进入元数据。 |

注解标量采用严格解析。时间参数的纯整数继续按秒处理，其他值必须是合法 Go duration；布尔参数必须是
`strconv.ParseBool` 支持的值，或直接使用对应 flag。Mongo `weight` 必须是整数，`expireAfter` 必须是非负秒数。
拼写错误不会再静默变成零值，例如 `delaySaveTime:"10mm"`、`omitempty:"ture"` 和
`expireAfter:later` 都会在扫描或生成阶段返回包含具体属性名的错误。

`storage.mode` 与 type 级 backend 注解必须严格对应：`redis` 只能声明 `@redis`，`mongo` 只能声明
`@mongodb`，只有 `fusion` 可以同时声明两者。字段上的 `json`、`bson`、`msgpack` tag 是序列化名称，始终可以
按业务协议填写，不代表启用了对应存储 backend。例如 `mode:"redis"` 的结构仍可声明 `bson:"roleId"`，但不能
再声明 type 级 `@mongodb`。

`redis.routeType`、`redis.key`、`mongodb.routeType` 和 `mongodb.collection` 都是持久化定位契约，必须填写
非空且没有首尾空白的原始文本。元数据校验不会自动补默认值或调用 `TrimSpace` 修正拼写；下面的定义会在
txgen 扫描阶段失败；高级调用方手工构造完整存储元数据时也应调用 `meta.Validate`，不要把错误拖到首次
Redis/Mongo I/O：

```go
// 缺少 key，无法生成稳定的 Redis 记录前缀。
// @storage:`mode:"redis" delayDelTime:"1h"`
// @redis:`routeType:"role" routeBy:"RoleId" idField:"RoleId"`
type GDRole struct {
	RoleId int64 `json:"roleId" bson:"roleId" msgpack:"roleId"`
}
```

常见 type 注解组合：

```go
// 只存 Redis，适合纯热数据或可丢弃缓存。
// @storage:`mode:"redis" delayDelTime:"2592000"`
// @redis:`routeType:"war" routeBy:"RoleId" idField:"ID" key:"legion_war_record"`
type GDLegionWarRecord struct {
	ID     int64 `json:"id" bson:"id" msgpack:"id"`
	RoleId int64 `json:"roleId" bson:"roleId" msgpack:"roleId"`
}
```

```go
// 只存 Mongo，适合不需要 Redis 热数据的记录。
// @storage:`mode:"mongo"`
// @mongodb:`routeType:"friend" routeBy:"RoleId" idField:"RoleId" collection:"friend_records"`
type GDFriendRecord struct {
	RoleId int64 `json:"roleId" bson:"roleId" msgpack:"roleId"`
	Name   string `json:"name" bson:"name" msgpack:"name"`
}
```

```go
// Fusion：Redis 保存热数据，Mongo 延迟回写。
// @storage:`mode:"fusion" delaySaveTime:"600" delayDelTime:"86400"`
// @redis:`routeType:"role" routeBy:"RoleId" idField:"RoleId" key:"role"`
// @mongodb:`routeType:"role" routeBy:"RoleId" idField:"RoleId" collection:"roles"`
type GDRole struct {
	RoleId int64  `json:"roleId" bson:"roleId" msgpack:"roleId" mongodb:"index,unique"`
	Name   string `json:"name" bson:"name" msgpack:"name"`
}
```

Fusion 的 Redis 和 Mongo 共用一份 `RecordKey`，因此两边的 `idField` 必须引用同一个 Go 字段，`routeBy` 也必须
引用同一个 Go 字段。两边的 `routeType` 可以不同，它们仍可分别选择 Redis 与 Mongo 路由表。例如下面的配置合法：

```go
// @redis:`routeType:"redis-role" routeBy:"RoleId" idField:"RoleId" key:"role"`
// @mongodb:`routeType:"mongo-role" routeBy:"RoleId" idField:"RoleId" collection:"roles"`
```

如果 Mongo 改成 `idField:"AccountId"` 或 `routeBy:"ServerId"`，元数据校验和 txgen 都会失败，不会把 Redis
构造的 ID、ShardKey 当成另一个 Mongo 字段的值。JSON/BSON/Msgpack 字段名仍然各自独立；常规业务标识应保留
明确的 BSON 字段名，并通过唯一索引保证身份唯一。

### field tag 字段表

| tag | 字段或 flag | 取值 | 说明 |
| --- | --- | --- | --- |
| `comment` | 单值 | 任意字符串 | 字段说明，只作为元数据和生成代码注释使用。 |
| `json` | 字段名 | 字符串或 `-` | JSON 字段名。`-` 表示 JSON 忽略该字段。 |
| `json` | 选项 | `omitempty` | 必须写在字段名之后，例如 `json:"name,omitempty"`。其他选项可能使全量编解码与增量写入产生不同值语义，因此生成器会拒绝。 |
| `bson` | 字段名 | 字符串、`_id` 或 `-` | BSON 字段名。`_id` 表示绑定 Mongo 文档主键；`-` 表示 BSON 忽略该字段。 |
| `bson` | 选项 | `omitempty`、匿名嵌入字段的 `inline` | 匿名嵌入结构在 JSON 下默认内联，BSON/Msgpack 如果需要内联需显式配置。 |
| `msgpack` | 字段名 | 字符串或 `-` | Msgpack 字段名，cmd Provider 下行变更文档使用该名称。 |
| `msgpack` | 选项 | `omitempty`、匿名嵌入字段的 `inline` | 未知、重复或位于普通字段上的 `inline` 会在生成前报错。 |
| `alias` | 单值 | 字符串 | 输入侧语法糖：同时作为 JSON、BSON、Msgpack、Redis 的默认字段名。不能和 `json`、`bson`、`msgpack` 混用。 |
| `redis` | `subKey` | 字符串 | 将该字段从 Redis 主文档拆到独立 key，例如 `role:{1001}:items`。 |
| `redis` | `ignore` | flag 或布尔字符串 | Redis 文档忽略该字段。 |
| `redis` | `fullUpdate` | flag 或布尔字符串 | Redis 写入策略：该字段位于 `subKey` 时可直接替换独立 Redis 文档，避免 Lua 读取并合并整个文档。它不改变字段 `Set` 或集合 wrapper `Replace` 的业务覆盖语义。 |
| `mongodb` | `index` | flag、名称或复合定义 | `index` 声明匿名单字段索引；`index:<name>` 声明命名索引；`index:<name>:<path>:<order>...` 声明显式复合索引，省略名称时写成 `index::<path>:<order>...`。同一字段可重复声明。 |
| `mongodb` | `unique` | flag 或布尔字符串 | 修饰前面最近声明的索引；命名复合索引任一成员声明后，最终索引使用唯一约束。 |
| `mongodb` | `ignore` | flag 或布尔字符串 | Mongo 文档忽略该字段。 |
| `mongodb` | `order` | `1`、`-1` 或 Mongo 索引类型 | 修饰前面最近声明索引的当前字段方向或类型。 |
| `mongodb` | `weight` | `1` 到 `99999` 的整数或命名权重定义 | 只能修饰包含对应 `text` 键的文本索引。 |
| `mongodb` | `expireAfter` | 非负秒数字符串 | 修饰前面最近声明的单字段升序或降序索引；TTL 到期删除整条文档，不是删除单个字段。别名：`expire`。 |

`alias/json/bson/msgpack` 的显式字段名必须匹配 `[A-Za-z_][A-Za-z0-9_]*`。这是框架输入规则，目的不是
兼容任意后端名称：`daily.reward`、`device-id`、`$value`、`1value` 和 `名称` 都会由 txgen 在写出产物前拒绝。
`-` 仍表示忽略字段，Mongo `_id` 也是合法标识符；匿名嵌入字段的 `bson:",inline" msgpack:",inline"`
属于结构选项，不受字段名规则影响。

```go
// 合法：四套字段名可以不同，但都遵守同一命名规则。
RoleId int64 `json:"roleId" bson:"roleId" msgpack:"rid"`

// 非法：不要依赖 TypeScript 引号属性、Mongo 路径转义或其他边界兼容。
DailyReward int32 `msgpack:"daily.reward"`
```

常见 field tag 组合：

```go
// 普通字段：三个后端字段名一致。
Name string `comment:"名字" json:"name,omitempty" bson:"name,omitempty" msgpack:"name,omitempty"`
```

```go
// 常规业务主键保留明确字段，并声明唯一索引。
RoleId int64 `comment:"角色ID" json:"roleId" bson:"roleId" msgpack:"roleId" mongodb:"index,unique"`
```

```go
// Redis 大字段拆分 subKey，避免普通字段变更时重写大集合。
Items map[int32]*GDItem `comment:"物品" json:"items,omitempty" bson:"items,omitempty" msgpack:"items,omitempty" redis:"subKey:items,fullUpdate"`
```

```go
// 输入侧 alias 语法糖，等价于同时使用 roleId 作为 json/bson/msgpack 字段名。
RoleId int64 `comment:"角色ID" alias:"roleId"`
```

### Mongo 索引定义范式

索引参数按从左到右的声明顺序解析。`unique`、`order`、`weight` 和 `expire/expireAfter` 修饰
前面最近声明的 `index`。

#### 匿名单字段索引

```go
Name string `json:"name" bson:"name" msgpack:"name" mongodb:"index"`
```

生成 `{name: 1}`，稳定索引名为 `name_1`。普通索引不需要重复填写 BSON 名，runtime 会根据生成字段元数据完成转换。

#### 唯一索引

```go
RoleId int64 `json:"roleId" bson:"roleId" msgpack:"roleId" mongodb:"index,unique"`
```

生成唯一索引 `{roleId: 1}`。`unique` 约束索引键组合，不表示字段不能为空。

#### 降序索引

```go
CreateAt time.Time `json:"createAt" bson:"createAt" msgpack:"createAt" mongodb:"index,order:-1"`
```

生成 `{createAt: -1}`。需要稳定自定义名称时可以写成 `mongodb:"index:created_at:-1"`。

#### 跨字段命名复合索引

```go
type GDUser struct {
	Platform    string `json:"platform" bson:"platform" msgpack:"platform" mongodb:"index:p_id"`
	PlatformUId string `json:"platformUId" bson:"platformUId" msgpack:"platformUId" mongodb:"index:p_id"`
}
```

相同名称 `p_id` 按 Go 字段声明顺序合并为 `{platform: 1, platformUId: 1}`。任一成员在对应 `index:p_id`
后声明 `unique`，最终约束的是整个复合索引。

#### 同一字段属于多个索引

```go
type GDUser struct {
	Platform    string `json:"platform" bson:"platform" msgpack:"platform" mongodb:"index:p_id"`
	PlatformUId string `json:"platformUId" bson:"platformUId" msgpack:"platformUId" mongodb:"index:p_id,index"`
}
```

生成复合索引 `p_id={platform: 1, platformUId: 1}`，同时生成单字段索引
`platformUId_1={platformUId: 1}`。这是参考工程 `GDUser` 使用的组合。

#### 显式复合索引

```go
AreaId int64 `json:"areaId" bson:"areaId" msgpack:"areaId" mongodb:"index::areaId:1:deleted:1:roleId:1"`
```

生成匿名复合索引 `{areaId: 1, deleted: 1, roleId: 1}`，稳定名称为
`areaId_1_deleted_1_roleId_1`。显式路径已经位于 Mongo 边界，必须使用 BSON 字段名。

需要自定义名称时保留第一个名称段：

```go
AreaId int64 `mongodb:"index:active_role:areaId:1:deleted:1:roleId:1"`
```

这会生成名为 `active_role` 的相同复合索引。

#### 同一字段声明多个显式复合索引

```go
RoleId int64 `mongodb:"index::roleId:1:state:1:expireAt:1,index::roleId:1:id:1:category:1:state:1:expireAt:1"`
```

两个 `index` 会保留原始顺序并分别生成。这种形式适合多个查询前缀共享同一个起始字段。

#### TTL 索引

```go
ExpireAt time.Time `json:"expireAt" bson:"expireAt" msgpack:"expireAt" mongodb:"index,expireAfter:0"`
```

生成 `{expireAt: 1}` 和 `expireAfterSeconds=0`。TTL 只能用于单字段升序或降序索引；复合索引和 `_id` 默认索引不能
附加 TTL。到期后 Mongo 删除整条文档，不是只删除 `ExpireAt` 字段。字段应编码为 BSON Date，普通生成输入推荐直接
使用 `time.Time`；第一版不禁止项目通过命名类型或自定义 BSON codec 提供等价日期编码。

#### 文本索引

```go
Content string `json:"content" bson:"content" msgpack:"content" mongodb:"index:content_search:text,weight:10"`
```

生成命名文本索引 `content_search={content: "text"}`，字段权重为 `10`。权重必须位于 `1` 到 `99999`，并且只能
引用当前索引中声明为 `text` 的键。

非法或不推荐写法：

```go
// 非法：索引修饰符必须写在所属 index 之后。
RoleId int64 `mongodb:"unique,index"`

// 非法：alias 不能和 json/bson/msgpack 混用。
RoleId int64 `alias:"rid" json:"roleId"`

// 非法：json 选项前必须显式写字段名。
Name string `json:",omitempty"`

// 非法：json 选项列表不能有空片段。
Name string `json:"name,omitempty,"`

// 非法：Store 类型是框架运行时类型，不能作为输入结构字段。
Role *GDRoleStore `json:"role"`
```

`@mongodb.idField` 使用 Go 字段名，tx runtime 会通过该字段的 `bson` tag 得到 Mongo 过滤字段。常规业务 ID
应保存为普通 BSON 字段，并建立单字段唯一索引；只有存储结构完全确定且确实需要复用 Mongo 物理主键时，才显式绑定 `_id`。

| 配置组合 | Mongo 文档结构 | runtime 过滤条件 | 说明 |
| --- | --- | --- | --- |
| `idField:"RoleId"`，字段写 `bson:"roleId" mongodb:"index,unique"` | `{"_id": ObjectID, "roleId": 1001, "name": "alice"}` | `{roleId: 1001}` | 推荐方式；业务字段语义明确，并由唯一索引保证并发安全。 |
| `idField:"SnapshotId"`，字段写 `bson:"_id"` | `{"_id": "world-1/7", "generation": 3}` | `{_id: "world-1/7"}` | 特殊方式；仅用于物理主键语义已经确定的存储结构。 |

因此，`bson:"_id"` 是 Mongo 序列化层的字段绑定；`mongodb.idField` 是 tx 存储框架层的业务记录身份。
两者配合后由 runtime 统一推导过滤字段，不再需要额外开关。

txgen 会在生成阶段校验 `bson:"_id"` 的归属：同一 data 类型最多只能有一个字段声明
`bson:"_id"`；如果存在，该字段必须是 `mongodb.idField` 指向的 Go 字段。`routeBy` 只负责
路由取值，不决定 Mongo 物理主键字段。

## 日志

### 消息链路指标

`metrics` 包提供独立的 Prometheus `/metrics` Handler。示例服务入口只有在设置
`TX_METRICS_LISTEN` 时才启动采集端口，例如 `TX_METRICS_LISTEN=127.0.0.1:19200`；
同一宿主机的多个进程应使用不同端口。常规运行无需开启 pprof 或 Channelz。

宿主可在进程初始化时通过 [`metrics.MustRegister(collectors ...prometheus.Collector)`](../metrics/metrics.go) 一次性登记应用指标，与 `metrics.Handler()` 和 `metrics.Listen` 共用注册表。重复注册或描述冲突按 Prometheus 约定 panic。服务重建只复用收集器，不重复登记。应用自行定义指标前缀、有限标签和业务结果，示例见 [Login 与 Gate 接入](../../txgame/docs/design.md#access-metrics)。

<a id="sid-metrics"></a>
**Gate 与内嵌邮箱**按进程独立采集。每个 Gate 进程各有一组读数，不带 SID、CID 或角色标签。精确值仅限本地读取时刻和表中口径，各项之间没有同步屏障。

| 指标 | 精度和统计对象 | 适用范围及偏差 |
| --- | --- | --- |
| [`txgame_gate_connections`](../../txgame/docs/design.md#access-metrics) | 精确读取 Gate 已接纳、尚未移除的物理连接计数 | 含尚未选角、恢复的连接。无 Gate 时不输出，空闲时为零 |
| `tx_msgq_sessions` | 近似反映存活 SID，精确获取本地目录长度 | 包含短断保留和初始化中的预登记，创建慢时偏差可扩大，失败回滚后移除。与物理连接之差不能当成断线人数 |
| `tx_msgq_replay_budget_bytes` | 精确读取已开启的实例预算计费值 | 编码载荷字节加每条 64 B，含短断积压、已发未确认消息，可能短暂包含在途预扣。用于判断积压压力，不能反推消息条数、正文总量或实际堆大小 |
| `tx_msgq_mailbox_source_available`、`tx_msgq_replay_budget_source_available` | 精确标记本次抓取是否分别登记 SID 目录和预算来源 | 回调缺失时相应标记和读数均为 0。实例预算关闭时不登记预算回调，单独关闭主动回收水位仍可读计费 |
| `tx_msgq_downlink_published_total`、`tx_msgq_downlink_publish_errors_total` | 进程累计的实际入队条数与失败调用次数，按各自事件精确计数 | 同一广播可部分成功。查询窗口的每秒速率由样本估算 |
| `tx_msgq_replay_reclaimed_sessions_total` | 精确累计实例水位主动回收的 SID 数 | 不含单邮箱超限、正常退出或超时移除，窗口增量由采样估算 |
| `tx_msgq_downlink_publish_seconds` | 记录开启计时的发布调用，分位数由直方图估算 | 仅覆盖本地发布调用，不能推断客户端消费耗时 |

[登记入口](../metrics/metrics.go)使用 `RegisterMailboxMetrics(sessions func() int, charge func() int64)`。常规抓取只读取一次 [`SessionCount`](../modules/msgq/mailbox.go) 和可用的 [`ReplayBudgetUsed`](../modules/msgq/replay_budget.go)，均为 O(1)。`BacklogSnapshot()` 逐个锁定邮箱，仅供显式核对条数和编码载荷字节。

直接取证先在同一响应内核对所需来源标记唯一且为 1，再使用对应读数。预算关闭时仍可能积压。累计 Ack 和移除 SID 都会释放计费，判断裁剪还需核对客户端消费、Ack、同一 SID 存续和回收证据。抓取失败、来源缺失与有效零值分开处理。

`metrics.Handler()` 可独立挂载。库默认统计耗时，宿主可以调用 `metrics.SetMsgQPublishTiming(false)`。txgame 进程默认跟随专用监听配置，可用 `--metrics-publish-timing=false` 在保留采集端口时关闭计时。

发布条数、失败次数及水位回收计数始终保留。部分成功的广播同时累计实际入队条数和一次错误。`tx_msgq_downlink_publish_seconds` 按调用记录，关闭期间保留原桶和已累计值，不追加零耗时。开关以 `StartMsgQPublish` 时为准，`FinishMsgQPublish` 使用同一次的开始时间。已有耗时的调用方继续使用 `RecordMsgQPublish`，按记录时的开关决定是否写入直方图。Go 与进程指标沿用标准采集。


<a id="unary-rpc"></a>
### 业务 Unary 指标

宿主启用时调用 [`metrics.UnaryInterceptors()`](../metrics/unary.go)，由[实例装配](../internal/transport/grpcunary/unary.go)接入客户端和服务端。txgame 通过 `--metrics-unary` 设置 `Config.Cluster.UnaryMetrics`，指标前缀为 `grpc_client_` 和 `grpc_server_`。首次调用在 `metrics.Handler()` 使用的独立注册表中登记，进程内重复借用同一组采集器。停用时省略装配，不清空进程已有计数。接口首次产生观测后才出现相应序列，缺项时先核对开关与实际流量。

以 `/game.Role/Ping` 为例，两端使用 `grpc_type="unary"`、`grpc_service="game.Role"`、`grpc_method="Ping"`。不加入 UID、SID、目标实例 ID 或地址。下表的 `<side>` 取 `client` 或 `server`。

| 指标 | 统计口径 |
| --- | --- |
| `grpc_<side>_started_total` | 本端进入拦截器的调用数。客户端发起后可能未进入服务端 |
| `grpc_<side>_handled_total` | 本端完成次数，按 `grpc_code` 区分 OK、Canceled、DeadlineExceeded 等状态。业务错误若编码在正常响应中，gRPC 状态仍可为 OK |
| `grpc_<side>_handling_seconds_{bucket,sum,count}` | 本端各状态共用的耗时分布，单位秒。沿用发布耗时的 19 个有限桶，追加 2.5、5、10 秒，两端边界一致 |
| `grpc_<side>_msg_sent_total`、`grpc_<side>_msg_received_total` | Provider 自带的消息计数，不能证明 SID 消费、Ack 或持久化完成 |

例如按接口查看最近 5 分钟服务端 P99（秒），同时核对样本数。查看调用方时将 `grpc_server` 换为 `grpc_client`。

```promql
histogram_quantile(0.99,
  sum by (le, grpc_service, grpc_method) (
    rate(grpc_server_handling_seconds_bucket{grpc_type="unary"}[5m])
  )
)
```

```promql
sum by (grpc_service, grpc_method, grpc_code) (
  increase(grpc_server_handled_total{grpc_type="unary"}[5m])
)
```

两端独立观测，同一调用的耗时有重叠。取消或超时时，两端完成时间和状态可以不同，不能相减分位数估算网络耗时，也不能根据超时自动重投。

<a id="actor-metrics"></a>
### Actor 分派和生命周期指标

宿主在登记 Actor Kind 前调用 [`metrics.SetActorMetrics(enabled)`](../metrics/actor.go)，默认关闭。进程启动时确定开关，实体集合在构造时绑定生命周期计数。txgame 默认随 `TX_METRICS_LISTEN` 启用，可用 `--metrics-actor=false` 单独关闭。关闭后不更新 Actor 指标。已抽样的 Trace 仍可独立计时，两者均关闭时跳过观测读钟。KCP 校时等业务读钟照常执行。

方法维度为静态 `service, kind, method, command, channel`，例如 `game / role / Role.Ping / System_Ping / gate`。外部通道有 `gate`、`kcp` 和通用直连 `direct`。内部 `unary`、`tell`、`local` 的 command 为空。远端 Actor Call 使用 `channel="unary"`。未知直连路由不建序列。实例标签由采集端提供。

| 指标 | 常驻维度 | 样本边界 |
| --- | --- | --- |
| `tx_actor_protocol_seconds` | 外部方法 | 大厅从目标实例的路由入口到生成分派返回或入箱失败。KCP 从收包入口到分派返回，含已知协议的预检拒绝。均排除响应提交。通用直连由宿主在相应边界调用 `Protocol` |
| `tx_actor_wait_seconds` | `service, kind, channel` | 大厅从可信入口核验来源后开始，含本地查找与邮箱等待。Actor Call 和直连从取得本代句柄后在 call.Do 内开始，含本地 Submit 等待。终点是进入共享分派，排除 Unary 接收端已完成的解包 |
| `tx_actor_submit_seconds` | `service, channel` | 每次外部响应提交到本机出口的耗时。大厅记录 `c.Response` 和实际调用的错误响应回调，KCP 记录原连接 `peer.Send` |
| `tx_actor_handled_total` | 外部和 Actor Call 方法 | 业务方法实际返回次数，含业务拒绝。预检、来源或解码失败不计 |
| `tx_actor_submissions_total` | 外部和 Actor Call 方法 | 按实际提交尝试计数，含失败。Actor Call 交回本机结果时检查取消状态。成功单向操作没有提交 |
| `tx_actor_handler_seconds` | Tell 和 local 方法 | 实际执行分布及其 `_count`。单向投递不补造等待或提交样本 |
| `tx_actor_failures_total` | 方法及 `stage` | KCP 预检 `admission`、投递 `delivery`、来源 `source`、解码 `decode`、业务 `handler`、编码 `encode` 和提交 `submit`。一次请求可在多个阶段失败 |

通信 Actor 成功登记计入 `tx_actor_activations_total`，实际移除计入 `tx_actor_removals_total`，复用已有实例不增加激活数，自停与 ActorRuntime 关闭在同一移除点计数。两者按服务和 Actor 类型同时初始化。存活数由面板按同一实例、服务及类型的当前累计值相减，原 `tx_actor_active` 已移除。

```promql
(tx_actor_activations_total - tx_actor_removals_total) >= 0
```

先按完整标签相减，再按需汇总。用当前值可随进程重启归零，不对窗口增量做差。两个计数分别采集，抓取期间有并发变化时可能短暂偏差。面板对负差、缺项或抓取失败留空，保留有效的 0。该读数供趋势研判，不能据此确认排水完成，也不能推断业务房间数。

按外部协议查看最近五分钟的 P99。看投递等待时改用 `tx_actor_wait_seconds_bucket` 并按 `le, service, kind, channel` 汇总。看响应提交时改用 `tx_actor_submit_seconds_bucket` 并按 `le, service, channel` 汇总。

```promql
histogram_quantile(0.99,
  sum by (le, service, command, channel) (
    rate(tx_actor_protocol_seconds_bucket[5m])
  )
)
```

投递等待无法拆出纯邮箱驻留时间。排队取消且未执行的 Call 没有等待或业务样本，已开始的 Handler 即使调用方取消仍按实际返回记录。Unary 服务端全程另看 [RPC 指标](#unary-rpc)。各阶段分位数不能相加减。

[大厅入口](../modules/actor/call/observe.go)在本地准入拒绝或未开工清队时记一次 `delivery`，来源拒绝、解码与业务失败分别归原阶段。内部 Tell 在进入 Handler 前的来源和分派失败分别计入 `tell/source`、`tell/delivery`，本地单向入口的身份拒绝计入 `local/source`。Gate 转发和单向路由接收的失败发生在此之前，由[宿主的本地消息指标](../../txgame/docs/design.md#message-failures)观测。

大厅的 `fail func(actor.Context, error) error` 返回错误响应自身的结果。一次协议处理可有多次提交，`stage="submit"` 只计失败的尝试。没有 Gate 身份的内部消息不回包。错误响应提交失败即结束，保留原始失败原因，不再次补发。

| 大厅请求结果 | 协议处理次数 | 提交次数 | 提交失败次数 |
| --- | ---: | ---: | ---: |
| 无响应的命令成功 | 1 | 0 | 0 |
| 解码失败，错误回包成功 | 1 | 1 | 0 |
| 投递失败，错误回包失败 | 1 | 1 | 1 |
| 正常响应失败，错误回包成功 | 1 | 2 | 1 |
| 两次回包都失败 | 1 | 2 | 2 |

本机提交成功不能证明 Gate 已接纳、网络送达、玩家消费或 Ack。

<a id="trace"></a>
### OpenTelemetry Trace

[`tx/tracing`](../tracing/tracing.go) 只依赖 OpenTelemetry API。宿主在创建服务前用 `tracing.SetProvider(tp, newGate)` 一起登记进程级 Provider 和 Gate 抽样策略。传入 `nil` 作为第二个参数时，Gate 与其他外部入口一样由 Provider 直接建根。默认没有 Provider，调用原路径，不要求启用 Prometheus 或提供外部接收器。

```go
// 独立外部入口以服务端身份建立新根，保留业务期限和取消。
ctx, root := tracing.Root(parent, "KCP")
err := dispatch(ctx)
tracing.End(root, err)
```

若宿主需要在 Gate 提前抽样，`newGate` 接收当前 Provider 的 Tracer，返回一对并发安全的 [GateSampler](../tracing/tracing.go) 操作。可信路由验证 GID 后调用一次 `Start`，命中时返回独立根，返回 nil 表示已决定不采样。后者仅在业务首次读取 `Context()` 时调用 `Unsampled`，为本次请求创建有效、独立且未采样的 Span。SDK 的根策略必须服从该决定。两个操作和 Provider 同生命周期，服务运行中不热换。具体装配见 [txgame](../../txgame/server/internal/telemetry/sampling.go)。

只在没有可信上游的入口调用 `Root`。已有父上下文的同步工作继续传递原 `ctx`，生成代码调用 `tracing.Child` 时仅对已采样父链创建子 Span。未采样时也须保留父上下文，避免下游另建根。关闭时先等待业务排水，再调用 `tracing.SetProvider(nil, nil)` 并使用单独的有限期限关闭宿主的 Provider。不要从 Handler 同步刷新或重试导出。

| 路径 | Trace 边界 |
| --- | --- |
| HTTP | 公网请求独立抽样。请求内同步调用 Unary 可贯通。签发票据后由客户端发起的另一条连接独立处理 |
| Actor Call | 使用 gRPC 元数据传递 W3C Trace Context，客户端和服务端各有一段。没有上游时由首次开启 Trace 的入口抽样 |
| Gate 上行 | 从目标实例的已认证路由开始，沿原生 Context 进入 Actor。[HandleGate](../modules/actor/call/observe.go) 在分派、响应提交或失败回调完成后结束根段，分派中断时也独立收尾。Gate 收包及原生转发前半段没有父载体 |
| KCP | 从 Pvp 接收一次战斗请求开始，包含房间预检。成功单向输入在分派返回结束，后续封帧广播独立 |
| Actor | 来源与解码通过后包围真实 Handler 调用。排队取消、来源拒绝、解码失败均无 Handler Span。子段在 Handler 返回或 panic 时结束，排除响应编码和提交 |

Handler panic 时，[生成分派](../../txgen/gen/templates/protocol.go.tmpl)先标错并结束已有子段。Gate 再独立标错并结束本次根段，覆盖 SDK 只录制根段的 `RecordOnly` 情况。Actor Call 与直连的父段仍由原调用方结束。Trace 只记错误状态，不写入 panic 内容，也不接管 框架的恢复。该次分派不补记 Handler 返回、响应提交或结果交接，不发送失败通知，不重投。内部 Call 仍可由调用方取消或超时结束等待。见[异常回归](../../txgame/server/services/tests/gamecluster/README.md#handler-panic)。

已抽样时复用入口 Span 和 Handler 子 Span。入口的 `tx.actor.wait_ns` 与等待分布共用起止点。外部 `tx.actor.submit_ns` 保留首次提交耗时。正常回包失败后的错误回包另计入提交分布，不覆盖首次耗时。Unary 服务端的 `tx.actor.handoff_ns` 从本地结果发送前到等待方收到结果，包含唤醒时间，不含网络回包。调用方先取消且未接收时没有这项记录。业务执行看子 Span 的时长，包含同步下游，排除请求解码和响应编码。未发生的阶段没有属性，不当成零耗时。

普通 Tell、local Post、SID 回放与 Ack 不携带跨投递 Trace。只在当前上下文具备父链时继承，不能按 UID、SID、RoomID 或 Seq 拼接请求。Trace 不改变调用身份、路由或重投策略。抽样和队列丢弃均可能造成记录不完整，完整调用量仍看 [业务 Unary](#unary-rpc) 与 [Actor 指标](#actor-metrics)。参见 [txgame 进程装配与导出](../../txgame/docs/design.md#trace)。

<a id="handler-trace"></a>
#### 在 Handler 内按需续接 Trace

默认用 Handler 的时长判断慢在哪个入口。只有需要区分具体同步步骤时，才由业务在该步骤创建子段。框架与生成代码继续负责入口、Handler、Unary 和交接。业务只负责自己的段，不修改生成代码，不结束父段。

1. 从 `c.Context()` 取得本次调用的标准上下文。已有业务方法接收 `context.Context` 时，直接沿用参数。Gate 未命中时首次读取会建立未采样身份，纯计算路径不必为每个方法主动读取。
2. 可直接使用 [`tracing.Child(ctx, name)`](../tracing/tracing.go) 跟随已采样父链。若需要独立的业务埋点来源（Instrumentation Scope），从当前父 Span 取得 `TracerProvider()`，选择固定的 Tracer 名称，再启动同一条链上的子段。宿主只向 tx 登记 Provider，不能假设 `otel.Tracer(...)` 已绑定它。无父链或未采样时透传原上下文，不调用 `Root` 或重新抽样。
3. 将启动子段返回的 `ctx` 显式传给同步下游及需要关联的已有日志。重新读取 `c.Context()` 得到的仍是 Handler 上下文。两个并列步骤都从父段开始。不要将 `actor.Context` 保存到异步任务。
4. 正常返回按实际结果结束子段。取消仍由业务传递和处理，超时返回不能确认远端已经退出。栈展开时可用 `tracing.Abort` 标错并结束未交回的段，保留原 panic，避免写入异常详情。见 [SDK 续接示例](../../txgame/docs/design.md#handler-trace)与[生成分派回归](../../txgame/server/services/tests/gamecluster/README.md#handler-child)。

<a id="log-fields"></a>
### 日志入口

`tx/log` 基于标准库 `log/slog` 提供最小 logger 注入入口：

```go
func SetDefault(logger *slog.Logger)
func Default() *slog.Logger

func Debug(msg string, args ...any)
func Info(msg string, args ...any)
func Warn(msg string, args ...any)
func Error(msg string, args ...any)

func DebugContext(ctx context.Context, msg string, args ...any)
func InfoContext(ctx context.Context, msg string, args ...any)
func WarnContext(ctx context.Context, msg string, args ...any)
func ErrorContext(ctx context.Context, msg string, args ...any)

func NewLogger(name string) Logger

func (l Logger) Debug(msg string, args ...any)
func (l Logger) Info(msg string, args ...any)
func (l Logger) Warn(msg string, args ...any)
func (l Logger) Error(msg string, args ...any)

func (l Logger) DebugContext(ctx context.Context, msg string, args ...any)
func (l Logger) InfoContext(ctx context.Context, msg string, args ...any)
func (l Logger) WarnContext(ctx context.Context, msg string, args ...any)
func (l Logger) ErrorContext(ctx context.Context, msg string, args ...any)
```

框架在选定服务、解析进程配置后，启动 CMod 和服务前，按 `LogConfig` 装配一次进程日志。`Level` 是最低输出级别，支持 `debug`、`info`（默认）、`warn`（亦接受 `warning`）和 `error`。txgame 的 debug 模板使用 Debug 与 console，test 和 release 模板均使用 Info 与 json。显式诊断可以单独开启 Debug。`Format` 支持两种稳定值：

- `console`：面向本地调试，在时间、级别和真实调用位置之后只输出一个 JSON 事件体。
- `json`：面向测试和生产环境，整行都是可直接采集的 JSON 对象。

```text
2026-08-28 17:01:34.542 [ERROR] [actorcmd/command_actor.go:306] {"attrs":{"commandHash":10006},"message":"dispatch actor command"}
```

```json
{"time":"2026-08-28T17:01:34.542+08:00","level":"ERROR","source":"actorcmd/command_actor.go:306","message":"dispatch actor command","attrs":{"commandHash":10006}}
```

两种格式都保持一条事件一行，业务属性按结构化类型输出，error 写为错误文本。日志门面修正 `slog.Record.PC`，因此 `source` 指向实际调用代码。各类数据的用途见[观测数据契约](design.md#observability-contract)。

**事件元数据与调用属性分层。** 内置输出在顶层写入正文 `message`、可选分类 `logger`。JSON 另有 `time`、`level`、`source`，控制台将这三项写在事件体前，编码失败时用 `log_error` 记录原因。检索事件正文须匹配顶层字段，避免把业务的 `attrs.message` 当作事件。

[日志入口](../log/log.go)把调用属性放进 `attrs` 对象，空组省略。原生 slog 的顶层 `msg` 由[内置 JSON Handler](../internal/framework/logging_console.go)改写为 `message`，组内的 `msg` 原样保留。调用方只须保证同一组内键唯一，无需避开元数据名。例如 `log.Warn("update failed", "level", 13)` 的 JSON 关键字段如下。

```json
{"level":"WARN","message":"update failed","attrs":{"level":13}}
```

**日志与 Trace。** [tx 日志门面](../log/log.go)的包级和命名 `WarnContext`、`ErrorContext` 先检查输出级别。传入的 `ctx` 已有有效 SpanContext 时，顶层附带 `trace_id`、`span_id` 和布尔值 `trace_sampled`，调用属性仍在 `attrs`。未采样上下文也可能有 ID。`trace_sampled=true` 只说明作出了采样决定，导出、接收及存储仍可能失败。请求内排查优先按 Trace ID，再按 Span ID 匹配当前段。

Info、Debug、无有效上下文的事件不自动关联。`log.Default()` 返回标准库记录器，直接调用它不经过上述门面。不要为补齐日志字段创建 Span、重新抽样，或在高频路径仅为日志调用延迟创建上下文的 `c.Context()`。

[进程身份](#observe-instance)就绪后，入口可在框架配置好的输出上调用一次 `log.BindResource`。框架与应用通过同一输出共享预绑定的顶层字段。启动登记前的日志没有这组实例字段。调用方同名属性仍在 `attrs`。收尾时调用返回的释放函数。进程名和实例 ID 用于缩小查找范围，不能据此推断具体的请求或逻辑服务。

**输出与所有权。** [框架装配](../internal/framework/logging.go)通过 [tx/log](../log/log.go) 为本次启动设置默认记录器。日志级别由 `LogConfig.Level` 决定，输出到 `LogConfig.Output`（默认 stdout）。提供 Writer 的一方负责其生命周期。文件切割、采集、留存和通知由运维负责。进程入口的 stderr 和第三方 SDK 自有输出不走这个 Handler。

**同进程重复启动。** 门面和命名记录器每次写入时取得当前记录器。已取得的标准库记录器保留原 Handler。旧实例的清理不会解除新绑定。[Gate 上行](../internal/cluster/gate/gate.go)不构造逐消息日志。

**异常与堆栈。** 普通 Error 不自动采集堆栈。[业务 Unary 恢复器](../internal/transport/grpcunary/unary.go)在 panic 时显式记录堆栈，调用方收到脱敏错误。

`log.SetDefault(logger)` 可单独注入 tx 门面的根记录器，传入 `nil` 恢复使用当前 `slog.Default()`。自定义 Handler 需支持 `WithGroup` 和组属性。通过 `log.Default()` 取得的记录器已带 `attrs` 分组，可保存并重新装回。新装配的记录器从下一次门面调用起生效。

**事件选择。** 先判断事件是否有独立排障价值，再选择级别。下列要求按 [M7-C2～C5](IMPLEMENTATION_PLAN.md#m7-c) 分段落地，统一出口本身不删减源头事件。

| 事件 | 默认环境的取证要求 |
| --- | --- |
| 登录、恢复、消息收发、Ack、Handler 与 RPC | 正常流量、预期拒绝和可重复投递失败使用分阶段指标，按采样结果查看 Trace。默认不逐条输出，显式 Debug 可关联 Role、SID、CID、Seq 和 Ack，不记录凭据或原始载荷，不为日志解码业务正文 |
| 服务启停、首次降级、实际恢复 | 生命周期与恢复记 Info。由持有实际状态的组件记录首次异常，按影响选 Warn 或 Error。恢复后再次故障要能重新发现 |
| 持续依赖失败、重投或重连 | 按实际操作计数，低频失败按轮保留当前原因。共享故障由持有状态的组件记录实际变化，需要独立核查的异常逐条保留 |
| 已提交后的业务失败、数据损失、排水最终失败、panic | 区分已成功与待处理步骤。保留必要的对象身份、失败原因和诊断堆栈。真实损失不可通过全局限流或抽样抹去 |

一次写入网络队列不能记录为客户端已消费。异步业务完成与请求发起分别取证。例如进程最终排水失败时，由持有结果的组件记录一次。

正式日志不静默抽样。日志过多时先判断每次事件能否独立支持排障或处置。只关心次数和趋势时用指标，确需逐条取证时精简到必要身份、阶段和原因。接受故障期间的合理增长。Trace 独立采样。检索、统计、趋势、告警和恢复通知由部署侧处理。tx 只依据实际业务状态报告变化，空闲、停止重试或一段时间没有失败日志都不能证明恢复。详见 [Fusion 故障取证](#fusion-failure-logs)。

```go
log.Error("server drain failed", "timeout", timeout, "err", err)
```

需要按功能分类时，可以在项目中定义命名记录器。

```go
var storageLog = log.NewLogger("storage")

storageLog.Info("storage backend recovered", "backend", backend)
```

`NewLogger` 返回轻量代理，每次输出使用当前的默认配置。非空分类名写入顶层 `logger`，即使调用方同时传入 `"logger", "detail"`，业务值也只出现在 `attrs.logger`。

<a id="background-metrics"></a>
### 框架后台操作与故障取证

[采集入口](../metrics/background.go)读取进程启动以来的 6 个固定计数。每条序列精确累计本地事件，多次尝试独立计数。各计数独立读取，进程重启归零。未使用该能力时也可读到零，零值无法证明服务已启用或故障已恢复。抓取成本固定，不访问存储、任务队列或缓存内容。

| Counter | 计数边界 | 排查时关注 |
| --- | --- | --- |
| `tx_entitycache_release_errors_total` | [延迟回收](../modules/entitycache/release.go)尝试返回错误且回收上下文仍有效 | 不含正常保留、取消退出和主动回收。结合缓存驻留趋势判断。Debug 可看键和原因 |
| `tx_procedure_deadlock_retries_total` | [根事务](../modules/txn/txn.go)选择因死锁继续重试一次 | 重试用尽直接返回的错误不再增加。不能推断最终失败次数 |
| `tx_writeback_flush_errors_total` | [周期刷写、显式 Flush 和排水](../modules/writeback/manager.go)中每个待写根处理返回错误一次 | 包含锁、准入及 Writer 报错。可对照[存储准入](#runtime-health-metrics)，不能推算待写根数或 Mongo 落盘结果 |
| `tx_writeback_collapses_total` | 单根变更超过预算，实际执行一次 `CollapseChanges` | 表示收敛动作。后续写入成功与否单独判断 |
| `tx_taskqueue_errors_total{stage="renew"}` | [JetStream 任务](../internal/taskqueue/worker.go)每次 `InProgress` 返回错误 | 一次处理可多次续期，失败后仍可能处理并确认成功 |
| `tx_taskqueue_errors_total{stage="process"}` | 普通消费或耗尽恢复回调返回错误一次，含解码、处理、超时、死信转存和确认错误 | 已转存且确认成功的拒绝不计。重复投递会重复计数，无法推算不同任务数或业务损失 |

例如 `increase(tx_writeback_flush_errors_total[5m])` 估算各实例最近五分钟的失败尝试数。窗口外推、抓取间隔和重启会影响估算。各阶段可能重叠，不相加推算受影响对象数。

- [异步 Procedure](../modules/txn/submit.go) 对接纳后的最终失败逐次记录 `procedure`、`err` 和 `afterCommit`。后者表示错误链含 `AfterCommitError`，原事务已提交，不能据此重投。panic 附堆栈。排队到期也会记录，不能由日志推断已经开始执行。
- 周期刷写遇到同一后端的调用错误或纯准入拒绝时由存储健康边界提供原因，独立异常保留根类型、键和原因。自定义 Writer 需自行提供共享后端诊断。显式 Flush 仍返回逐根错误，排水耗尽保留最终待写身份和失败原因。
- 拉取错误可能伴随消费者停止，保留具体错误。[耗尽恢复](../internal/taskqueue/recovery.go)遇到过时通知或源消息缺失仍逐次记录流和序号。核查单条任务要对照源流、通知与死信，不能按回调错误自动补发。

## 元数据与字段名

`meta.TypeSpec` 使用 Go 字段名作为内部字段身份；`TypeSpec.Fields` 的 key、`idField`、`routeBy`、
`LoadFields()` 入参使用 Go 字段名；`Document(kind)` 由调用方显式选择输出字段名体系。`meta.Field` 同时保存
`JSONName`、`BSONName`、`MsgpackName`，运行时适配器在靠近具体使用边界时再选择命名体系。
生成代码会额外提供两类名字入口：`GDRoleFieldName` 这类常量表示 Go 字段名，供部分读取和
业务字段选择使用；`GDRoleResolveFieldName(field, kind)` 这类函数按 `go/json/bson/msgpack` 返回
字段名本体。Redis、Mongo、Provider 是使用方策略：Redis 当前选择 JSON 名，Mongo 当前选择
BSON 名，Provider 下行当前选择 Msgpack 名。

逐字段公开常量只为 Go 字段名生成。JSON、BSON、Msgpack 名属于框架边界，不生成
`GDRoleJSONFieldName` 之类的业务 API；高级扩展应通过 `GDRoleResolveFieldName` 获取。

部分读取必须传入生成的 Go 字段名常量：

```go
role, exists, err := data.LoadGDRoleFields(
	ctx,
	loader,
	data.GDRoleRecordKey(470001),
	data.GDRoleFieldPower,
)
```

这里 `data.GDRoleFieldPower` 的值是 `"Power"`。传入 JSON 名 `"power"`、BSON 名、
Msgpack 名或拼写错误的 `"Pwoer"`，都会在路由和 Redis/Mongo I/O 前返回
`storage.ErrUnknownField`；不会把缺失字段的 Go 零值当成已加载数据。字段列表为空表示读取完整文档，
重复的合法字段允许保留。

例如：

```go
RoleId int64 `json:"roleId,omitempty" bson:"roleId,omitempty" msgpack:"roleId,omitempty" mongodb:"index,unique"`
```

Store 内部只保存 `RoleId` 对应的 `FieldID`，不保存字符串文档；`Document(change.FieldNameGo)`
才输出 `RoleId`。完整 JSON 序列化使用 `roleId`；Redis 写入选择 JSON 名 `roleId`；Mongo
filter/update 选择 BSON 名 `roleId`；cmd Provider 下行 body 选择 Msgpack 名 `roleId`。

示例：

```go
field := data.NewGDRoleStore(nil).FieldIndex(data.GDRoleFieldRoleId)

data.GDRoleResolveFieldName(field, change.FieldNameGo)      // "RoleId"
data.GDRoleResolveFieldName(field, change.FieldNameJSON)    // "roleId"
data.GDRoleResolveFieldName(field, change.FieldNameBSON)    // "roleId"
data.GDRoleResolveFieldName(field, change.FieldNameMsgpack) // "roleId"
```

## 变更追踪与同步遍历

当前保存主路径由生成 Store 直接遍历“哪些字段需要被落地”，不创建中间变更切片，也不保存字段值；Redis、Mongo、Fusion 或下行 Provider 在输出边界通过生成 Store 读取当前 `GD*` 对象里的最终值。
运行时不保留字符串路径变更集合；业务代码也不直接维护脏字段容器。
例如输出文档里的 `"Items.1001.Quantity"` 或 `"Tags.0"` 只是边界层为了 Redis/Mongo/Provider 生成的可读路径；
Store 内部保存的是字段编号、map key 或 slice index 组成的结构化路径，不会在热路径上常驻这些拼接字符串。

生成 `GD*` 只内联一个私有运行时状态指针。单纯 `data.NewGDRole()`、完整编解码或只读传递不会创建 Store；首次调用 setter、`Store()` 或 `BeginChange()` 时才按需创建 Store/snapshot sidecar。该细节由生成代码维护，业务仍只使用 `role.SetName(...)`、`db.Save(ctx, role)` 等高层 API。

同步变更遍历、帧内合并、物理尺寸和 benchmark 方法属于维护者设计，见 [生成式变更内核](data-kernel.md#生成式变更内核) 与 [性能分级与验证](design.md#如何扩展与验收)。

### 常用业务写法

最常见的写法是直接操作数据对象。`GD*` 会懒加载自己的 Store，并代理到 Store setter：

```go
role := data.NewGDRole()
role.SetRoleId(1001)
role.SetName("alice")
role.SetPower(470001)

doc, err := role.Document(change.FieldNameGo)
if err != nil {
	return err
}
```

`Document(kind)` 返回 `(change.Document, error)`。主 Store 会在边界读取当前 `GD*` 值并验证每条变更路径；
StoreView 则读取自己捕获的稀疏值。解析失败时必须停止发送或保存，不能把字段伪造成 `null`。`kind` 必须显式选择
`FieldNameGo`、`FieldNameJSON`、`FieldNameBSON` 或 `FieldNameMsgpack`。

这时 `Document(change.FieldNameGo)` 使用 Go 字段名输出后端无关文档：

```go
change.Document{
	Set: map[string]any{
		"RoleId": int64(1001),
		"Name":   "alice",
		"Power":  int64(470001),
	},
	Delete: map[string]struct{}{},
}
```

如果用于 cmd 下行，生成代码会同步遍历 Store 当前变更状态，直接构建 Msgpack 字段名文档：

```go
body, err := role.Document(change.FieldNameMsgpack)
if err != nil {
	return err
}
```

例如 `HeadImg` 的 tag 是 `msgpack:"hi,omitempty"`，那么下行变更文档里使用 `hi`，不是 Go 字段名
`HeadImg`。

生成 Store 内部使用固定字段槽、集合 key/index 状态和脏子节点索引记录变更，不在每次 setter 时追加完整路径项；`Document(kind)` 与 `tx/storage` 的通用 `Create` / `Save` 都通过 `VisitChanges` 直接消费这些状态。

四套字段名使用同一个入口，区别只由参数表达：

```go
goDoc, _ := role.Document(change.FieldNameGo)
jsonDoc, _ := role.Document(change.FieldNameJSON)
bsonDoc, _ := role.Document(change.FieldNameBSON)
msgpackDoc, _ := role.Document(change.FieldNameMsgpack)
```

JSON/BSON 命名文档只供构建文档。同步根交给 Procedure 提交，独立对象可调用
项目 facade，例如 `db.Save(ctx, record)`。Redis adapter 固定选择 JSON 名，Mongo adapter 固定选择 BSON 名，cmd
Provider 固定选择 Msgpack 名。

### Store 状态树与共享业务对象

`GD*Store` 不复制业务数据，而是绑定一个 `GD*` 引用并保存该路径上的字段选择和变更状态。父 Store
按需持有直接指针、map key、slice index 的子 Store，最终在保存、`VisitChanges` 或 `Document(kind)` 边界递归遍历：

```text
GDRoleStore
└── ItemsStore
    └── key 1001 -> GDItemStore{Value: role.Items[1001]}
```

同一份业务数据可以出现在多条路径，不需要复制对象：

```go
gift := &data.GDItem{ItemId: 1001, Quantity: 1}

roleA.ItemsStore().Set(1001, gift)
roleB.ItemsStore().Set(1001, gift)
```

两个角色各自拥有 `Items[1001]` 的 Store 节点，保存时各自产生持久化变更；但它们共享同一个 `gift` 数据指针。
框架不会维护共享对象的全局反向引用，所以后续更新必须说明具体持久化路径：

```go
for _, role := range guildRoles {
	item, ok := role.ItemsStore().Get(1001)
	if ok {
		item.SetQuantity(2)
	}
}
```

不要期待 `gift.Store().SetQuantity(2)` 自动把变更扩散到所有引用它的角色；独立 `gift.Store()` 只描述
`gift` 自己作为根对象时的变更，不具备“我属于哪些角色”的业务上下文。

### 同步捕获 StoreView

`GD*StoreView` 是从主 Store 同步捕获的独立、稀疏视图，不是另一个 Store。它只包含选中路径在捕获时刻的值和
规范化路径状态，不实现持久化 Store 所需的 `RecordKey`、`TypeSpec`、`ClearChanges` 等接口，因此不能误传给
`storage.Save`。

`View(configure)` 默认复制主 Store 当前变更选择；需要单独组织下行字段时，在回调第一步调用 `AllUnTouch()`，
再用 `Touch*` 选择字段。回调收到的 Store 只是同步选择器，`Set/Clear/Replace/Delete` 等写数据方法属于编程错误并
立即 panic；业务数据修改仍必须发生在主 Store 上。选择器只读取源 GD：访问一个当前为 `nil` 的 map/slice Store
不会把源字段初始化为空集合，也不会凭空创建变更；需要发送空集合时，应先在主 Store 上明确 `Clear` 或 `Replace`。

```go
// 主 Store：修改数据。
item, _ := role.ItemsStore().Get(1001)
item.SetQuantity(2)

// StoreView：同步选择并捕获下行内容。
view, err := role.Store().View(func(s *data.GDRoleStore) {
	s.AllUnTouch()
	viewItem, _ := s.ItemsStore().Get(1001)
	viewItem.TouchItemId()
	viewItem.TouchQuantity()
})
if err != nil {
	return err
}

body, err := view.Document(change.FieldNameMsgpack)
if err != nil {
	return err
}
```

StoreView 不深复制整个根 GD，只复制被选中的最小值范围：普通字段复制该字段；嵌套叶子只构造稀疏父结构并复制
叶子；map key 或 slice index 只复制对应元素；整字段 Replace/Clear 才复制整个字段。根 GD 后续发生任何修改，
已经捕获的 StoreView 都不会漂移：

```go
role.Name = "t1"
role.Items = map[int32]*data.GDItem{
	1001: {ItemId: 1001, Quantity: 3},
}

view, err := role.Store().View(func(s *data.GDRoleStore) {
	s.AllUnTouch()
	s.TouchName()
	item, _ := s.ItemsStore().Get(1001)
	item.TouchQuantity()
})
if err != nil {
	return err
}

role.Name = "t2"
role.Items[1001].Quantity = 9

doc, err := view.Document(change.FieldNameGo)
if err != nil {
	return err
}
// doc.Set["Name"] == "t1"
// doc.Set["Items.1001.Quantity"] == int64(3)
```

生成的强类型视图值可直接查询。未选择字段保持 Go 零值，必须配合 `Has<Field>()` 区分“未选择”和“选择了零值”：

```go
if view.HasName() {
	fmt.Println(view.Role.Name)
}
```

高级代码可用 `view.Contains(path)` 查询一条规范化路径。`view.Role` 由 StoreView 独占，但它仍是公开 Go 数据；捕获
完成后应按只读值使用，不要修改其中的 map、slice 或指针，也不要与 `Merge` 并发执行。

如果 map 的 key 类型不能表达为 `change.PathKey`（例如业务 enum 或结构体 key），生成器仍会提供该 key 的子 Store，
但导出时保守替换整个 map 字段。这样不会生成无法被 Redis/Mongo 正确定位的伪路径。

StoreView 已经与根 GD 脱离；需要进入 msgq、网络协程或异步队列时，通常继续编码为 BON/JSON/BSON 字节，并在发布
后遵守只读所有权：

```go
role.SetPower(100)

view, err := role.Store().View(func(s *data.GDRoleStore) {
	s.AllUnTouch()
	s.TouchName()
	s.TouchPower()
})
if err != nil {
	return err
}
doc, err := view.Document(change.FieldNameMsgpack)
if err != nil {
	return err
}

payload, err := bon.Marshal(doc.Set) // 编码后与 role 脱离，成为独立编码载荷。
if err != nil {
	return err
}

role.SetPower(200)
send(payload) // payload 仍保存 Power=100。
```

### 按帧累计 StoreView

战场、沙盘等逻辑可能在一帧内产生多批变更，但只希望广播一次。如果这些批次始终在同一个实体锁、Actor 或其他
根对象所有权区间内执行，优先用 `Capture` 把当前 Store 的变更和值直接累计进已有 StoreView。它不会创建中间视图，
也不会清理主 Store：

```go
role := data.NewGDRole()
role.Items = map[int32]*data.GDItem{
	1001: {ItemId: 1001, Quantity: 1},
	1002: {ItemId: 1002, Quantity: 1},
}

// 第一批修改。
first, _ := role.ItemsStore().Get(1001)
first.SetQuantity(2)
frame, err := role.Store().View(nil)
if err != nil {
	return err
}
role.ClearChanges()

// frame 已捕获 t1：
// Set["Items.1001.Quantity"] == int64(2)

// 同一帧内的后续修改。
first, _ = role.ItemsStore().Get(1001)
first.SetQuantity(3) // 根 GD 已变为 3，frame 仍保持 2

second, _ := role.ItemsStore().Get(1002)
second.SetQuantity(9)

if err := frame.Capture(role.Store(), nil); err != nil {
	return err
}
role.ClearChanges()
body, err := frame.Document(change.FieldNameMsgpack)
if err != nil {
	return err
}
// body 只包含 Items.1001.Quantity=3 和 Items.1002.Quantity=9。
```

`Capture` 必须在根 GD 仍由当前调用方独占时同步执行，因为它会读取当前主 Store 和根 GD；返回后新增内容已经复制到
StoreView，后续根对象修改不会使其漂移。`Capture` 不会自动调用 `ClearChanges()`，何时结束当前持久化批次仍由业务控制。
传入其他根 Store 会返回 `change.ErrValueMismatch`。

如果后续批次已经先创建为 StoreView，例如不同同步阶段先进入了帧队列，再用 `Merge` 合并独立视图。`Merge` 不读取
根 GD，接收者和 `next` 仍必须来自同一个根 Store：

```go
first, _ := roleA.Store().View(nil)
second, _ := roleA.Store().View(nil)
err := first.Merge(second) // 合法：来自同一个根 Store

other, _ := roleB.Store().View(nil)
err = first.Merge(other)   // change.ErrValueMismatch
```

`Merge` 不会修改或清空 `next`；合并完成后，`second.Document(...)` 仍会输出 second 原有的独立视图。

`Capture` 和 `Merge` 使用相同的确定性覆盖规则：后续批次整体 Replace/Clear/Delete `Items` 时，父字段吸收此前的
`Items.*` 子路径；前一批 Clear、后一批重新写入子路径时，状态提升为 `Items Replace`。`Capture` 从当前根 GD 复制
本批值，`Merge` 从 `next` 的稀疏视图复制值。二者都只修改接收者，完成累计后的 StoreView 应按只读视图使用；编码
后的 bytes 才称为载荷，并按只读载荷跨协程发布。

框架扩展需要直接消费结构化路径时，可以使用高级接口。`VisitChanges` 只做同步遍历，不创建中间切片；需要文档时使用 `Document(kind)` 或底层 `change.BuildDocument`：

```go
err := role.Store().VisitChanges(change.VisitorFunc(
	func(path change.Path, op change.Op) error {
		// 同步处理；不要在回调外假定当前 GD 值保持不变。
		return nil
	},
))
```

普通业务无需手动调用 `VisitChanges`。生成文档、cmd Provider 和存储入口负责消费变更。

### 集合递归深度预算

`change.MaxPathDepth` 当前为 `4`，它是集合子对象路径的真实递归预算，而不是仅用于存储的数组长度。
map key 或 slice index 与所属字段合并为一个路径节点，因此下面这条路径正好占用四层：

```text
Role.Items[1001].Attrs["atk"].Buffs[2].Modifiers[7]
```

Store 状态树同步遍历和 `BeginChange/SaveChange` 快照差分都使用同一预算。若业务继续修改第五层，框架会立即停止
向下追踪，并把最近可解析祖先改为整体覆盖，保证最终数据正确且避免无意义的深层遍历。例如：

```go
// 第五层的 Value 不再生成 Items.1001.Attrs.atk.Buffs.2.Modifiers.7.Value。
// 改为整体覆盖 Items.1001.Attrs.atk.Buffs.2.Modifiers.7 当前对象。
buff.SetValue(9)
```

同一个深度四祖先下面即使有多个第五层子字段同时修改，也只遍历一次该祖先 Replace。该数据类型首次发生这种
降级时会输出一次结构化警告。它不是业务错误，也不会 panic；警告用于提示这条路径的持久化写放大已经超过当前的精细追踪预算。

```go
role := data.NewGDRole()
role.SetName("alice")
role.SetName("bob")

doc, err := role.Document(change.FieldNameGo)
if err != nil {
	return err
}
// 同一路径只输出一次，doc.Set["Name"] == "bob"。
```

### Set、Touch、Replace、Clear

生成 Store 每个字段通常会有四类方法：

| 方法 | 是否修改内存字段 | 变更语义 | 常见用途 |
| --- | --- | --- | --- |
| `SetName(value)` | 是 | set | 日常修改标量字段。 |
| `SetItems(value)` | 是 | replace | 覆盖 map/slice/struct 指针字段，不保留旧值中未出现的字段。 |
| `ItemsStore().Set(key, value)` / `DressStore().SetAt(index, value)` | 是 | replace | 覆盖一个 map/slice 元素，不保留该旧元素中未出现的字段。 |
| `TouchName()` | 否 | set 当前内存值 | 字段值已经被业务直接改过，需要补标脏；或 StoreView 选择器要把当前字段加入下行。 |
| `ClearName()` | 是，设置为 Go 零值 | set 零值 | 保留字段并写入 Go 零值，例如字符串写入 `""`。 |

在变更路径里，普通字段清零和集合清空会被区分：

```go
role.ClearHeadImg()
// 普通字段：Store 只记录 HeadImg 需要写入；边界从 Store 当前值读取到 Go 零值。
// Redis/Mongo 中会保留 headImg 字段，值为 ""。

role.TasksStore().Clear()
// map/slice：OpClear Tasks，表示容器仍存在，但内容为空。
```

如果业务确实需要删除 map key 或 Mongo 字段，集合 Store 会使用 `OpDelete` 表达，例如
`Items[1001]` 被删除时，对 Mongo 边界可转换为 `$unset: {"items.1001": ""}`。

日常业务优先使用 `Set*`：

```go
role.SetName("bob")
role.SetPower(role.GetPower() + 100)
```

以下两例使用假设的独立角色对象演示快照差分，要求调用方独占且该类型未声明受管域或共享缓存。txgame 的 `GDRole` 只能走[同步根入口](#fusion-procedure)。

```go
if err := record.BeginChange(); err != nil {
	return err
}

record.Name = "bob"
record.Items[1001].Quantity = 7

if err := db.SaveChange(ctx, record); err != nil {
	return err
}
```

`[]*GD...` 中已有元素也会递归比较生成数据对象的子字段，不会因为使用了直接字段赋值就退化为整元素写：

```go
record.Dress = []*data.GDDressItem{{Id: 7, Expire: 100}}

if err := record.BeginChange(); err != nil {
	return err
}
record.Dress[0].Expire = 200

if err := db.SaveChange(ctx, record); err != nil {
	return err
}
// 输出边界：Set["Dress.0.Expire"] = int64(200)
```

若元素本身被替换为另一个对象、设为 `nil`，或者 slice 长度和顺序变化，框架会保守地写对应整元素或整个 slice，避免 index 语义漂移。

高频有状态对象优先使用 Store 受控修改：

```go
role.SetName("bob")
role.ItemsStore().Set(1001, &data.GDItem{ItemId: 1001, Quantity: 7})

view, err := role.Store().View(nil) // 保存前同步捕获当前变更值
if err != nil {
	return err
}

if err := storage.Save(ctx, fusionDB, role.Store()); err != nil {
	return err
}
```

`BeginChange/SaveChange` 和 Store 写入模式在同一个变更周期内互斥；`store.View(...)` 只同步捕获下行/广播
StoreView，不参与持久化模式。对于独立对象，Store 标脏与快照差分分别使用 `db.Save(ctx, record)` 和
`db.SaveChange(ctx, record)`，沿用操作上下文和存储健康检查。

如果业务直接修改了字段，需要手动 `Touch*` 补标脏：

```go
role.Name = "bob"
role.TouchName()
```

如果只想把字段加入下行变更，但不想污染主 Store，可以在同步捕获回调里重新选择字段：

```go
view, err := role.Store().View(func(s *data.GDRoleStore) {
	s.AllUnTouch()
	s.TouchName()
	s.TouchPower()
})
if err != nil {
	return err
}

body, err := view.Document(change.FieldNameMsgpack)
if err != nil {
	return err
}
```

这适合广播或响应中“额外携带一些未修改字段”的场景。主对象的落库 Store 不会因此多出脏字段。

普通字段为生成数据对象指针时，应通过父 Store 取得路径上下文中的子 Store；子 Store 的字段修改会在边界构建为父对象的嵌套变更：

```go
role.SetDailyTask(&data.GDDailyTask{Active: 1})
role.ClearChanges()

task := role.DailyTaskStore()
task.SetActive(2)
// Document(change.FieldNameGo): Set["DailyTask.Active"] = int64(2)
```

`SetDailyTask` 覆盖或 `ClearDailyTask` 清空字段时，父 Store 会替换或移除自己的子 Store 节点。旧对象没有父回调，因此旧对象后续的独立 Store 修改不会污染角色 Store。直接写 `role.DailyTask` 属于快照差分或手动 `TouchDailyTask()` 路径，不会自动产生嵌套 Store 变更。

### 单机事务

本节的写回预留和最终 Flush 适用于显式 WriteBack。选择 [同步 Fusion](#fusion-procedure) 时，锁与子过程规则相同，提交结果按 Redis 确认判定。

锁身份与 Store 分开管理。项目在数据输入目录集中声明 Go 枚举，`iota` 决定类别优先级，值越大越先获取；同类别的整数键按数值排序。GD 只引用枚举名：

```go
// gen/data/lock.go
type LockType int
const (
    RoleLock LockType = iota + 1
    LegionLock
)

// @genData
// @transaction:`lock:"RoleLock" keyField:"RoleId"`
type GDRole struct { RoleId int64; Name string }
```

生成的 `data.RoleLock.Key(roleID)` 返回纯 `txn.Lockey`，不要求 GD 已加载。类别名与 Key 组成锁身份，枚举值只影响获取顺序；不存在锁顺序 YAML。未知 lock、重复或负数枚举值会在生成写盘前被拒绝。

```go
type PRenameRole struct { RoleID int64; Name string }
func (p *PRenameRole) Locks(context.Context) (txn.Lockeys, error) {
    return txn.Lockeys{data.RoleLock.Key(p.RoleID)}, nil
}
func (p *PRenameRole) Process(tx *txn.Tx) error {
    role, exists, err := data.FindGDRole(tx.Context(), p.RoleID)
    if err != nil { return err }
    if !exists { return errors.New("role not found") }
    role.Store().SetName(p.Name)
    return nil
}
err := txruntime.Call(ctx, &PRenameRole{RoleID: 1001, Name: "Alice"})
```

根调用使用 `txruntime.Call(ctx, p)`；`tx.Call(child)` 是同一事务内的子过程。
需要原事务提交后再执行独立事务时，在 Process 内登记：

```go
return tx.CallAfterCommit(&PRefreshRoleIndex{RoleID: p.RoleID})
```

后续过程按登记顺序同步执行，外层 Call 等待它结束；不重新投递 Actor 邮箱，不自动转成后台工作。子过程回滚或根失败会取消登记；后续失败返回 `*txn.AfterCommitError`，原事务已经提交，不可重投原请求。提交后的 panic 仍向调用边界传播，但不会触发原事务回滚回调。排水和操作期限见 [Procedure 调用与后续工作](procedure-calls.md)。

独立后台事务使用 `txruntime.Submit`，与同步 `CallAfterCommit` 分开：

```go
future, err := txruntime.Submit(ctx, &PRefreshRoleIndex{RoleID: roleID})
if err != nil { return err } // 满额、排水或提交上下文已取消；未开始执行。
// 可立即返回；需要结果时使用独立的等待上下文。
err = future.Await(waitCtx)
```

接纳后重建仅携带服务/缓存能力的上下文并施加独立期限，不继承 Handler 取消、请求缓存使用范围或任意请求 context value。默认最多 64 个执行、8192 个已接纳任务（执行加 FIFO 排队），期限为接纳起 10 秒；排队过期直接完成并释放位置，执行中超时仍等待实际退出。Await 超时不取消任务。同步后续事务仍在本次执行内完成，排水先等所有 Call/Submit 再最终写回。缓存模式的 Future 成功表示内存提交和 WriteBack 登记，不等于最终落盘；异步错误会记录日志，panic 通过 `*txn.PanicError` 返回，提交后失败保留 `*txn.AfterCommitError`。不并发复用 Procedure 或携带共享 GD 裸指针；事务内不使用 Submit。详见 [异步 Submit](procedure-submit.md)。

```text
Locks：仅声明类型 + ID
  → 排序、取得 Lockeys → 派生事务 ctx → Process
      → Find/Create → 复用锁或动态补锁 → 登记 Store 的 undo 与写回预留
      → tx.Call(child) → 子 savepoint，新增锁持有至根结束
  → error/panic：逐 Store 回滚、撤销创建/删除预留
  → success：持锁登记 WriteBack → 释放锁 → AfterCommit
```

`StoreTarget` 是对象参与事务的描述，不是 Procedure 的锁声明。GDRole 与 GDBag 可以共用 `RoleLock.Key(1001)`，但 Store 的记录身份、undo、脏状态和 WriteBack 分别登记。同一记录加载成两个 Store 仍会被拒绝。生成的 `gd.Lockey()` 用于取得对象的锁，`gd.StoreTarget()` 供框架登记对象。

业务已知 ID 时应在 Locks 中预声明。运行中才确定的对象由受管 Find/Create 动态补锁，保留等待图死锁检测。根事务被选为受害者时完整回滚，标准调用最多重试一次。取消或超时终止锁等待。不可回滚的外部副作用应放到 AfterCommit。

同一服务实例内共享的 EntityCache 对象只能在有效 Procedure 内查询修改。普通读取使用 Snapshot。低层 `txn.Run(ctx, []txn.StoreTarget{...}, fn)` 供已拥有独占对象的基础设施或测试使用，先锁定并登记这些 Store。它不绕过唯一缓存准入，不能用于查询共享对象后再加锁。

`CheckCleanLockTargets` 保留现有调试配置名称，检查发生在 Store 登记、修改之前。已绑定 WriteBack 的 Procedure Runtime 允许此前未刷盘的脏状态。事务只回滚 Store 受控修改，不提供裸字段赋值回滚、跨进程锁或存储层 ACID。AfterCommit 在锁释放后执行，失败不撤销已提交内存状态。

### 有状态落盘调度

`txn.Runtime` 负责锁、undo、savepoint 和事务协调，按宿主选择提交参与者。txgame 通过 `cmod.Require("procedure")` 接入[索引式 Fusion](#fusion-procedure)。显式缓存宿主可绑定 `writeback.Runtime`，由 `writeback.Manager` 管理延迟刷写。只有非受管独立对象才在事务外直接调用 `db.Save`。

`txruntime.Save` 在活跃 Procedure 内返回稳定错误 `txruntime.ErrProcedureWrite`，结束后的事务上下文返回 `txn.ErrInactive`。项目 `db.Save` 直接转交该入口；独立的快照 `db.SaveChange` 仍须保留事务与共享实体检查，并复用同一个事务拒绝错误。

`writeback.Manager` 只管理提交身份、待刷根对象、代际隔离和延迟刷盘，不是完整的业务对象缓存。对象如何加载、查询、淘汰、分片以及建立业务索引由项目决定。项目需要扩展时应优先包装默认 Manager，复用已经验证的提交和刷盘规则，再在外层增加自己的对象缓存能力。

`CommitParticipant.Prepare` 在 Store 登记、业务修改前完成身份校验、容量预留和存储健康准入；写入准入只检查本次持久化目标的 `TypeSpec.Storage.Mode`：Redis-only 目标不受 Mongo 状态影响，Mongo-only 目标不依赖 Redis，Fusion 或同一事务内混合 Redis/Mongo 目标要求两端都可用。事务成功后的 `CommitReservation.Commit` 不得失败，只接收提交时仍真实变脏的根对象。回滚、panic 或死锁重试会调用 `Abort`，不会留下虚假的缓存身份。

```go
runtime := txn.NewRuntime()
writeBack := writeback.NewManager(writeback.Dependencies{
	Writer:         fusionWriter,
	WriteAdmission: storageAdmission,
}, writeback.Config{
	FlushInterval:        10 * time.Second,
	ShutdownFlushTimeout: 30 * time.Second,
	MaxRootChanges:       1024,
	HeapSoftLimitBytes:   512 << 20,
	HeapSampleInterval:   time.Second,
})
if err := runtime.BindCommitParticipant(writeBack); err != nil {
	return err
}
if err := writeBack.Start(waitGroupContext); err != nil {
	return err
}

if err := runtime.Call(ctx, &PGuildContribution{Guild: guild, Role: role}); err != nil {
	return err
}
```

上面的手工装配属于框架或高级用户入口。普通业务只调用 `runtime.Call`；成功后，Manager 按 `StoreKey` 去重登记“待刷根对象”。同一个 `GDRole` 连续修改多次或只修改多个子字段，都只计一个待刷根对象；一个事务修改军团和两个角色则计三个。Manager Flush 时取得与 Procedure 相同的精确 Key 锁，在锁内访问 Store 和 GD 当前值，成功后才清理 Store 状态与 Pending，失败则保留并重试：

```text
事务 1：role.SetGold(100)
事务 2：role.SetGold(120)
Flush：  只写 role.Gold = 120
```

Manager 不要求对象必须经特定 `LoadRole` 入口取得。业务自行创建或加载的 GD 只要由受管查询把生成的 `StoreTarget()` 登记到 Procedure，就会在修改前完成身份接纳；同一 Manager 内，相同记录身份绑定不同 Store 会在进入业务逻辑前返回 `writeback.ErrIdentityConflict`，防止一份实体出现两个内存权威实例。

```go
role := data.NewGDRole()
role.RoleId = 470001

if err := runtime.Call(ctx, &PUpdateRole{Role: role}); err != nil {
	return err
}
```

Actor、场景或其他所有者卸载根对象前，应在 Procedure 外调用 `Manager.TryRelease(ctx, role.StoreTarget())`。该方法取得与 Procedure 相同的实体锁；业务不能在锁外轮询 `Store.HasChanges()` 判断后台 Flush 是否完成。返回 `true, nil` 表示身份已经解除，`false, nil` 表示 Pending、Store 变更或预留仍要求保留；身份冲突等异常通过 error 返回。ctx 可取消实体锁等待，取消失败不会解除身份。项目可以包装为 `writeback.TryRelease(ctx, role)`；业务不需要取得 Manager 指针。

`Manager.Run` 遇到单次写入错误会记录错误并保留目标，下一轮继续重试。`Manager.Shutdown` 在调用期限与 `ShutdownFlushTimeout` 中较早的期限内立即 Flush，最多三轮，间隔沿用 `FlushInterval`；仅重试失败记录，最终返回尝试次数、剩余待刷数量、记录标识及原始写入原因。该超时只约束内存 Store 到 Redis 的最终刷盘，不等待 Fusion 延迟任务回写 Mongo。

`MaxRootChanges` 限制单个待刷根对象的细粒度变更位置数量。Manager 只在取得对象锁并准备构建文档时检查；超过预算后只把实际变脏的顶层分支收敛为 Replace。例如：

```go
first, _ := role.ItemsStore().Get(1001)
first.SetQuantity(3)
second, _ := role.ItemsStore().Get(1002)
second.SetQuantity(7)
```

当预算为 `1` 时，两条位置收敛为一条完整 `Items` Replace；未修改的 `Name`、`Power` 不进入文档，部分加载对象的其他 Go 零值也不会覆盖数据库。收敛按次累加 [`tx_writeback_collapses_total`](#background-metrics)。真正需要全量落地整个对象时使用 `AllTouch()`，不要与容量收敛混用。

txgen 生成的 Store 已实现 `storage.CollapsibleChangeStore`。高级用户若手写持久化 Store并启用 `MaxRootChanges`，也必须实现 `CollapseChanges()`；否则 Manager 会在 `Procedure.Process` 前返回 `writeback.ErrChangeCollapseUnsupported`。配置为 `0` 时普通 `storage.ChangeStore` 仍可使用。

```go
err := runtime.Call(ctx, procedure)
if errors.Is(err, writeback.ErrChangeCollapseUnsupported) {
	return fmt.Errorf("persistent store must support change collapse: %w", err)
}
```

`HeapSoftLimitBytes` 是进程 Heap 告警阈值。Manager 按 `HeapSampleInterval` 读取 `HeapAlloc`；超过阈值只记录告警，不拒绝新根对象，也不改变已提交事务。部署应通过 `GOMEMLIMIT` 约束整个进程，不能用进程级 Heap 采样作为拒绝业务的根因。

`MaxPendingRoots` 是可选数量硬保护。容量满时仅拒绝新的待刷根对象并返回 `writeback.ErrPendingRootCapacity`；已经 Pending 的对象仍可继续修改。设置为 `0` 表示不限制。不要在 setter 内加入隐式 Flush 或 I/O；由 WriteBackManager 的调度周期决定何时落盘。

### 零值和删除

`Set*` 设置零值表示“把字段写成零值”，不是删除字段：

```go
role.SetName("")
role.SetPower(0)
```

对应变更文档：

```go
change.Document{
	Set: map[string]any{
		"Name":  "",
		"Power": int64(0),
	},
}
```

落到 Redis/Mongo 后，字段仍然存在，只是值为 `""` 或 `0`。这和 `omitempty` 不冲突：`omitempty`
主要影响完整对象序列化时是否省略零值；生成 Store 的 Set 变更语义会明确保留这次设置的零值。

`Clear*` 不删除普通字段，而是写入其 Go 零值：

```go
role.ClearName()
```

对应变更文档：

```go
change.Document{Set: map[string]any{"Name": ""}}
```

要删除 map 中某个元素，使用集合 wrapper 的 `Delete(key)`；它会生成 `OpDelete`，Redis 移除 JSON 路径，Mongo 转成 `$unset`。

### 集合字段和路径标脏

集合字段可以整字段标脏，也可以通过生成 Store wrapper 标记内部路径。低频业务可以整字段标脏，降低编码心智负担：

```go
role.SetItems(map[int32]*data.GDItem{
	1001: {ItemId: 1001, Quantity: 3},
})
```

`SetItems(value)` 用 Go 赋值语义整体覆盖 map，并记录整字段 `Items`。后续 Redis 中如果
`Items` 配置了 `redis:"subKey:items"`，只会更新
`role:{1001}:items` 这个 subKey 文档，不会重写主文档。

也可以手动修改后补 `TouchItems()`，同样是整字段语义：

```go
role.Items[1001].Quantity += 3
role.TouchItems()
```

热点集合路径建议使用生成的集合 Store wrapper。map 的 `Set`、`Delete`、`Touch(key)` 会记录 key 级状态；如果 map value 是生成数据对象指针，`Get(key)` 返回该 key 路径专属的子 Store：

```go
role.ItemsStore().Set(1001, &data.GDItem{ItemId: 1001, Quantity: 3})
// 变更文档：Set["Items.1001"] = 当前 item

item, _ := role.ItemsStore().Get(1001)
item.SetQuantity(7)
// 变更文档：Set["Items.1001.Quantity"] = 7
```

slice 的 `SetAt`、`TouchAt` 会在长度和顺序不变时记录 index 级变更：

```go
role.TagsStore().SetAt(0, "old_new")
// 变更文档：Set["Tags.0"] = "old_new"
```

如果 slice 元素是生成数据对象指针，`GetAt` 返回父 slice 的 index 路径专属子 Store：

```go
role.Dress = []*data.GDDressItem{{Id: 7, Expire: 100}}

item, ok := role.DressStore().GetAt(0)
if ok {
	item.SetExpire(200)
}
// 变更文档：Set["Dress.0.Expire"] = 200
```

`Append`、`RemoveAt`、`Replace`、`Clear` 这类改变长度、顺序或整体语义的操作仍会记录整字段变更；如果同一轮里已经存在整字段变更，后续子字段变更会被吸收。

这里的 `"Tags.0"` 和 `"Dress.0.Expire"` 都是输出边界文档 key，不是 Store 内部的状态结构。Store 内部保存 `Tags` 的 index 状态，以及 `Dress[0]` 对应子 Store 的 `Expire` 字段槽；文档和存储边界只在同步遍历时构造结构化路径。

`Append`、`RemoveAt`、`Clear`、`Replace` 会改变长度、顺序或整体语义，因此仍然记录整字段变更。
生成代码不会暴露字符串 path 级标脏 API，业务侧应使用强类型方法。

### 覆盖规则

生成 Store 对同一目标多次写入时，只保留最后一次变更语义：

```go
role.SetName("alice")
role.SetName("bob")
```

最终只记录：

```go
Set["Name"] = "bob"
```

父路径和子路径的覆盖规则由具有类型上下文的生成 Store 在同步遍历时负责。例如：

```go
role.ItemsStore().Set(1001, &data.GDItem{ItemId: 1001, Quantity: 3})
role.TouchItems()
```

最终只需要保留 `Items` 这个根字段；整字段写会覆盖并清理更细的 key/index 子路径。

### AllTouch 和 ClearChanges

`AllTouch()` 表示整对象需要全量落地。它会清空已有字段、集合 key/index 和子 Store 变更状态，再标记全部顶层字段：

```go
role.SetName("bob")
role.ItemsStore().Set(1001, &data.GDItem{ItemId: 1001, Quantity: 3})
role.Store().AllTouch()
```

执行后不再保留 `Name` 或集合字段的局部记录，后续同步遍历会按当前 GD 值输出全部顶层字段。

`ClearChanges()` 或 Store 的 `AllUnTouch()` 用于加载完成、主动放弃本轮修改，或显式 Store 写入成功后手动清理变更状态。它会递归清理整棵 Store 状态树的字段、集合和子节点状态。
事务外保存独立对象时，由项目 facade 在成功后清理变更。

```go
if err := db.Save(ctx, record); err != nil {
	return err
}
```

高频对象也可以显式持有 Store，把多次修改合并到同一个 tracker，定时或达到阈值后写入：

```go
store := role.Store()
store.IncPower(10)
store.ItemsStore().Set(1001, &data.GDItem{ItemId: 1001, Quantity: 7})

if err := storage.Save(ctx, fusionStore, store); err != nil {
	return err
}
```

这种写法仅用于由一个执行者独占的独立对象，业务循环控制累计时间和保存时机。受管根不能跨事务持有 Store。txgame 默认由根 Procedure [同步提交 Fusion](#fusion-procedure)，有独占生命周期的宿主显式启用 EntityCache 时才由 WriteBack 刷写共享根。

保存成功后 Store 会自动清理变更状态；同一 GD 的帧内广播应在保存前调用 `store.View(nil)` 捕获首批，在同一所有权区间内用 `view.Capture(store, nil)` 累计后续批次，后续批次已经创建为独立 StoreView 时才使用 `Merge()`。跨对象广播应先分别构建文档并编码为独立编码载荷，再由业务消息组合；编码载荷发布后不得修改。

生成的加载方法在成功读取后会自动清理 Store 变更状态，避免“刚加载出来的数据”被误认为需要保存。

### 生成变更到后端文档

生成 Store 在保存或文档构建边界直接输出结构化 `Path + Op`：

- `OpSet`：设置标量字段值，或修改已存在集合元素的子字段。
- `OpReplace`：覆盖集合、结构体指针或集合元素的当前值。它保留到 Redis 边界，Lua 按路径直接赋值，不走递归 merge，因此旧对象的遗漏字段不会残留。
- `OpDelete`：删除字段或集合元素，Mongo 边界会转成 `$unset`，Redis 边界会从 JSON 文档移除该路径。
- `OpClear`：清空集合容器，保留字段但写为空 map/slice。
- `FieldID`：生成代码提供的稳定字段编号，避免热路径反复保存字段名字符串。
- `Path`：字段路径。生成集合 Store 会在这里表达 map key、slice index 和生成对象子字段路径。

`OpClear` 的文档构建会保留集合类别，不能把空 slice 误发成空对象：

```go
role.ClearItems()
role.ClearDress()

doc, err := role.Document(change.FieldNameGo)
if err != nil {
	return err
}

// map[int32]*data.GDItem{}
items := doc.Set["Items"]
// []*data.GDDressItem{}
dress := doc.Set["Dress"]
_ = items
_ = dress
```

嵌套集合也按完整结构化路径解析类型，不会只看根字段猜测：

```go
record.SetLordInfo(&data.GDLordInfo{Skills: []int32{1, 2}})
record.ClearChanges()

record.LordInfoStore().ClearSkills()
if err := db.Save(ctx, record); err != nil {
	return err
}

// Redis JSON: {"lordInfo":{"skills":[]}}
// Mongo BSON:  {"lordInfo":{"skills":[]}}
```

因此 JSON/Msgpack 编码后，map 和结构体字段使用空对象 `{}`，slice 使用空数组 `[]`；不会把清空列表误传成空对象。

生成代码会传入字段名 resolver，把字段编号解析为字段名：

```text
Path{FieldID(fieldGDRoleName)} -> Name
Path{FieldID(fieldGDRoleItems)} -> Items
```

变更落地和下行构建不会对整个数据对象做全量 `json.Marshal`、`bson.Marshal` 或
`msgpack.Marshal`。生成 Store 只遍历本保存周期内的脏字段，通过生成的 resolver 或
`TypeSpec` 转成目标后端字段名，再生成局部 patch/update document。若某个脏字段本身是
map、slice 或 struct 指针，具体字段值在最终编码时仍会交给对应 JSON/BSON/Msgpack 编码器展开。
完整对象读取、回源或整文档替换路径才会依赖序列化库按 tag 映射字段。

## Redis 存储模型

Redis 使用 string JSON 文档模型。

当前使用普通 Redis string 存储 JSON 文档，并通过 Lua 在写入时合并或替换文档，不依赖 RedisJSON/ReJSON。

### key 结构

主 key 保存没有 `subKey` 的字段：

```text
role:{470001} -> {"roleId":470001,"name":"alice","power":47}
```

带 `redis:"subKey:items"` 的字段保存到独立 key：

```text
role:{470001}:items -> {"items":{"1001":{"quantity":3}}}
```

Redis Cluster 下使用 hash tag 保证同一条记录的主文档和 subKey 位于同一 slot：

```text
role:{id}
role:{id}:items
```

当 `routeBy != idField` 且 `RecordKey.ShardKey` 存在时，hash tag 使用路由字段：

```text
arena:{roleId}:id
```

### 写入流程

生成 Store 会以 `change.Source` 直接交给实现了 `storage.ChangeApplier` 的 Redis adapter，不创建中间变更切片：

```go
role := data.NewGDRole()
role.SetRoleId(470001)
role.SetName("alice")
role.SetPower(47)
```

如果是新建或首次缓存，框架层使用 `storage.Create`：

```go
err := storage.Create(ctx, redisCluster, role.Store())
```

Redis adapter 收到规范化变更后会：

1. 根据 `TypeSpec` 和 `RecordKey` 生成 Redis key 前缀，例如 `role:{470001}`。
2. 根据字段的 Go 字段名定位 `redis:"subKey:..."`，再用 JSON 字段名写入 main 文档或 subKey 文档。
3. 把每个文档的 patch 编码成 JSON 字符串。
4. 调用 Lua 脚本：顶层简单 `OpSet` 使用 merge；嵌套路径和 `OpReplace` 使用有序路径操作直接覆盖目标路径；两者都会在 Redis 内部 `cjson.decode` 后再编码写回。
5. 按 `ApplyOptions.TTL` 设置、续期或持久化 Redis 热数据。
6. 递增 `<mainKey>@v` 版本键，并让它与 main/subKey 使用同一有效 TTL；持久化热数据时版本键也会持久化。

更新已有记录使用 `storage.Save`：

```go
role.SetName("bob")

err := storage.Save(ctx, redisCluster, role.Store())
```

`storage.Save` 强制 `Upsert=false`。如果 Redis 中不存在该记录，Redis adapter 会返回
`storage.ErrNotExists`，避免普通更新意外创建新热数据。

`storage.Save` 和 `storage.SaveWithOptions` 供框架装配层使用。业务沿用操作上下文，独立对象调用
`db.Save(ctx, record)`，txgame 受管根按[事务入口](#fusion-procedure)修改。

框架写入入口直接接收 Store，并在成功后清理其变更状态；调用方不需要管理独立变更批次。
同步遍历和清理必须在同一个框架所有权边界内完成，避免遍历后新增的其他变更位置被一并清理。

### 局部路径的类型约束

普通 Redis 更新和 Fusion 提交共用[文档补丁](../storage/redis/scripts/document_patch.lua)。
Lua 按 cjson 数组元表或数字下标识别数组，空数组依赖元表。字符串 map 的 `"__arr"`、`"1"` 都是普通键。
例如 `probe.LabelsStore().Set("__arr", 1)` 会保留已有键，更新相邻字段时也须保留该对象及其中的安全整数。

Lua 只会为**缺失**的对象父节点创建 `{}`。已存在的 `null`、数字、字符串等非容器父节点会使 adapter 返回
可用 `errors.Is` 判断的 `storage.ErrPathTypeMismatch`，Redis 原文档保持不变。运行时不会把错误数据悄悄改写成
对象，因为这会掩盖上游模型或数据迁移问题。

已有数组可以使用生成 Store 的稳定下标更新既有元素的子字段。例如 `queue` 当前为
`[{"code":2001,"count":5}]` 时：

```go
item, _ := probe.QueueStore().GetAt(0)
item.SetCount(8)

err := storage.Save(ctx, redisCluster, probe.Store())
// Redis 的 queue 子文档更新为：{"queue":[{"code":2001,"count":8}]}
```

Lua 不会为数组补空位、插入或删除元素。`Append`、`InsertAt`、`RemoveAt`、`Replace` 与 `Clear` 这类会改变
长度或整体结构的操作由生成 Store 标记为整字段覆盖；数组下标不存在或路径段不是整数时返回
`storage.ErrPathTypeMismatch`。其中 `Clear()` 会明确持久化为空 JSON 数组 `[]`，不会因 Lua 重编码退化为
空对象 `{}`。

```go
// Redis 初始值：{"roleId":1001}
role.SetRankInfo(&data.GDRankInfo{})
role.ClearChanges()
role.RankInfoStore().SetLevel(7)
err := storage.Save(ctx, redisCluster, role.Store())
// 成功，结果包含："rankInfo":{"level":7}

// Redis 初始值：{"roleId":1001,"rankInfo":7}
role.ClearChanges()
role.RankInfoStore().SetLevel(8)
err = storage.Save(ctx, redisCluster, role.Store())
// errors.Is(err, storage.ErrPathTypeMismatch) == true
// Redis 仍保持 "rankInfo":7。
```

需要有意重建整个复杂字段时，使用字段级 `Set*`，让它生成 `OpReplace` 覆盖目标字段，而不是尝试
从错误类型的父节点继续局部写入：

```go
role.SetRankInfo(&data.GDRankInfo{Level: 8})
err := storage.Save(ctx, redisCluster, role.Store())
```

整字段替换使用字段 `Set*`，保存入口仍是 `storage.Save`：

```go
role.SetItems(map[int32]*data.GDItem{
	1001: &data.GDItem{ItemId: 1001, Quantity: 3},
})

err := storage.Save(ctx, redisCluster, role.Store())
```

同样地，`ItemsStore().Set` 覆盖单个元素，而不是合并旧元素：

```go
// Redis 原值：{"items":{"1001":{"quantity":1,"quality":9}}}
role.ItemsStore().Set(1001, &data.GDItem{ItemId: 1001, Quantity: 3})
err := storage.Save(ctx, redisCluster, role.Store())
// Redis 结果：{"items":{"1001":{"itemId":1001,"quantity":3}}}
// quality 不会残留。
```

如果这次整字段替换同时允许创建记录，使用 `storage.Create` 表达。Fusion 回源 Mongo 后回填 Redis 也会走整文档写入。

### TTL

生成 Store 会把 `@storage.delayDelTime` 填入 Redis 默认写入选项：

```go
// @storage:`mode:"fusion" delaySaveTime:"600" delayDelTime:"86400"`
```

对于 Redis-only writer，上面配置表示热数据默认 86400 秒过期。写入时如果调用方没有显式传 `ApplyOptions.TTL`，生成代码会直接使用 `TypeSpec` 中解析后的 `time.Duration`。
高级调用方可以覆盖 Redis-only TTL：

```go
err := storage.SaveWithOptions(ctx, redisCluster, role.Store(), storage.ApplyOptions{
	TTL: time.Hour,
})
```

如果 `TTL > 0`，Redis 使用该 TTL 写入或续期；正数必须至少为 `1ms` 且使用整毫秒，`1500ms` 会原样传到 Redis 的 `PEXPIRE/PSETEX`。如果 `TTL == 0`，生成 Store 会补默认 TTL；如果 `TTL < 0`，Redis 会持久化 main/subKey/`@v`。如果底层直接调用 runtime 且没有生成 Store 补默认值，则需要调用方自己明确 TTL 策略。

Fusion 策略不接受业务用更短 TTL 淘汰脏热数据：业务写入时会把 `TTL` 收敛为框架配置的 `dirtyTTL`。Mongo 确认回写后，handler 才按 revision 条件把 main/subKey/`@v` 的 TTL 一起缩短为正数 `delayDelTime`。Fusion 从 Mongo 回填 Redis 时优先使用正数 `delayDelTime`，否则使用 `dirtyTTL`，因为这时缓存尚未承载未落盘变更，但仍不能生成永久 key。

### 读取流程

单条读取：

```go
role, exists, err := data.LoadGDRole(ctx, redisCluster, data.GDRoleRecordKey(470001))
```

只读取部分字段：

```go
role, exists, err := data.LoadGDRoleFields(ctx, redisCluster, data.GDRoleRecordKey(470001), "Name", "Power")
```

只请求 `Items` 时，普通 Redis 可以只读对应子文档。Fusion 同时读取主键以识别删除意图。索引模式会检查本次投影涉及的所有子键，只读 `Name` 时无需加载背包。

```go
role, exists, err := data.LoadGDRoleFields(ctx, redisCluster, data.GDRoleRecordKey(470001), "Items")
```

批量读取：

```go
stores, exists, err := data.LoadGDRoleStoresByID(ctx, redisCluster, []int64{1001, 1002, 1003})
```

如果类型的 `routeBy != idField`，生成器不会生成简单的 `Load*ByID(ids)`，因为仅有 id 无法构造 Redis endpoint 和 hash tag。
这类类型使用生成的 `RecordFilter` 同时传入 id 和 route 字段；测试、工具等底层流程也可以显式传入完整的 `RecordKey` 列表。

## RecordKey

`storage.RecordKey` 描述一条记录的存储定位：

```go
type RecordKey struct {
    ID       any
    ShardKey any
}
```

存储定位只作用于当前被读写的根对象。一个带存储元数据的数据类型如果被嵌套在其他对象字段中，运行时会把它当作普通内联文档处理，不会因为子类型也可独立存储而自动生成或访问子记录。

- `ID` 来自 `idField`。
- `ShardKey` 来自 `routeBy`，仅在 `routeBy != idField` 时需要。
- 元数据校验要求 `routeBy` 使用 Go 内建整数类型、`byte`、`rune` 或 `string`；不支持 `bool`、浮点、容器、结构体和自定义具名类型。txgen 复用同一校验，Mongo 字符串路由由 `RouteTable` 使用稳定 FNV-1a 哈希；Redis 不按此值选端点。
- 批量读取必须保证每条记录携带正确路由字段，才能构造正确 `RecordKey` 和 Redis hash tag。
- 存储入口会校验 `RecordKey`：`ID` 不能是 nil、typed-nil 或空白字符串；当 `routeBy != idField` 时，缺少 `ShardKey` 返回 `storage.ErrInvalidRecordKey`，不会回退使用 `ID` 路由或生成错误 Redis hash tag。
- txgen 生成的加载入口还会按 `idField` 和 `routeBy` 对应的 Go 字段校验动态类型。业务应优先使用 `GDRoleRecordKey(roleID)` 这类类型化 helper；高级调用方手工构造 key 时，`int64` 字段不能传入字符串。类型不匹配返回 `storage.ErrInvalidRecordKey`，不会做隐式转换或返回身份字段为零值的对象。

常见情况一：`routeBy == idField`。

```go
// @redis:`routeType:"role" routeBy:"RoleId" idField:"RoleId" key:"role"`
key := data.GDRoleRecordKey(470001)
```

对应：

```go
storage.RecordKey{
	ID: int64(470001),
}
```

常见情况二：`routeBy != idField`。

```go
// @redis:`routeType:"arena" routeBy:"RoleId" idField:"ID" key:"arena"`
key := storage.RecordKey{
	ID:       int64(90001),
	ShardKey: int64(470001),
}
```

这里 `ID=90001` 是记录主键，`ShardKey=470001` 用于选择 Mongo endpoint 和生成 Redis hash tag。

读取部分字段时，生成代码会自动补充 `idField`；当 `routeBy != idField` 时也会补充 `routeBy`。这样即使业务只请求
`Name`，加载回来的对象仍然保留后续保存所需的记录定位信息。

## Mongo RouteTable

`storage.RouteTable` 是 Mongo 静态端点路由表，作为 `mongo.Cluster` 的 router 使用；Redis 使用独立的具名存储。

### 直接用代码构造

小型测试或没有配置文件时，可以直接写 Go 代码：

```go
router := storage.NewRouteTable(map[string][]storage.RouteRule{
    "role": {
        {Min: 1, Max: 999999, Shards: []string{"role-a", "role-b"}},
        {Min: 1000000, Shards: []string{"role-c"}},
    },
    "global": {
        {Shards: []string{"main"}},
    },
    "user": {
        {Shards: []string{"user-a", "user-b"}},
    },
})
```

`NewRouteTable` 会复制规则和每条规则的 `Shards` 切片。构造完成后，调用方继续复用或修改原配置对象，
不会改变已经运行的 Mongo 路由。

路由规则：

- 先按 `routeType` 找到规则列表。
- 数字 `shardKey` 直接作为路由值；字符串 `shardKey` 使用稳定 FNV-1a 32 位哈希生成路由值。即使字符串内容是 `"1001"`，也不会按十进制数字 `1001` 处理。
- 再按路由值命中 `min/max` 区间；`min <= 0` 视为 `1`，`max <= 0` 视为无限大。
- 多 shard 规则用 `路由值 % len(shards)` 选择 endpoint；数字和字符串字段都支持单 shard、多 shard 与分段规则。
- 字符串哈希结果为零时固定改为 `1`。哈希算法和零值规则属于持久化布局契约，不能在已有数据上直接更换。

以上配置表示：

| routeType | shardKey | endpoint |
| --- | --- | --- |
| `role` | `1001` | `role-b`，因为 `1001 % 2 = 1` |
| `role` | `1000000` | `role-c` |
| `global` | `"season"` | `main` |

字符串路由不要求业务先把 ID 转成整数：

```go
endpoint, err := router.Route(ctx, "user", "open-id-470001")
```

相同字符串在不同进程、Mongo 路由中始终得到相同的 FNV-1a 路由值。字符串的 `min/max`
针对哈希结果，不是字典顺序，也不能用来表达“某个时间之后创建的字符串 ID”。

### 从 yml 配置构造

`storage/config.RouteTableConfig` 用于承接项目 yml 解析后的 Mongo 路由配置。项目负责读取文件和处理 include，随后把 yml 反序列化到该类型：

```yaml
main: "mongodb://main"
role:
  - min: 1
    shards:
      - "mongodb://role-a"
      - "mongodb://role-b"
rank:
  - "mongodb://rank-a"
  - "mongodb://rank-b"
arena:
  - min: 1
    max: 999999
    shards:
      - "mongodb://arena-a"
      - "mongodb://arena-b"
  - min: 1000000
    shards:
      - "mongodb://arena-c"
```

支持的 routeType 值形态：

- 标量 endpoint：归一化为单 shard 规则，例如 `main: "mongodb://main"`。
- endpoint 数组：归一化为一个多 shard 规则，例如 `rank: ["mongodb://rank-a", "mongodb://rank-b"]`。
- 规则数组：保留 `min/max/shards` 区间规则，例如上面的 `arena`。

规则对象只允许 `min`、`max`、`shards` 三个属性。未知属性（例如把 `shards` 写成 `shardz`）会在 yml
解析时返回错误，不能带着拼写错误继续启动。routeType 名必须是非空、无首尾空白的标量，且同一张表中不能
重复。每个 endpoint 也必须非空且不含首尾空白；URI 的协议、地址和鉴权参数仍由项目适配层在创建 Mongo
client 时解析。因此下面这些配置都会在解析期失败，而不会以后面的 `role` 覆盖前面的规则或把错误留到 client 装配：

```yaml
role: mongodb://first
role: mongodb://second

" role ": mongodb://main

rank: " mongodb://rank.example.com:6379 "
```

同一 `routeType` 的规范化区间不能相交，边界相同也属于重叠。例如下面两个规则都包含 `1000000`，
`RouteTable()` 会明确返回错误，而不是依赖规则书写顺序选择 endpoint：

```yaml
role:
  - min: 1
    max: 1000000
    shards: ["mongodb://role-a"]
  - min: 1000000
    shards: ["mongodb://role-b"]
```

连续但不重叠的写法应把前一区间结束在 `999999`，后一区间从 `1000000` 开始。区间可以留空，
未命中的 `shardKey` 会在运行时返回路由错误，不会静默落到其他分片。

配置对象可直接构造运行时路由表：

```go
var mongoRoutes config.RouteTableConfig
if err := yaml.Unmarshal(body, &mongoRoutes); err != nil {
	return err
}
table, err := mongoRoutes.RouteTable()
if err != nil {
	return err
}
endpoints := mongoRoutes.Endpoints()
```

`Endpoints()` 返回配置中出现过的 endpoint URI 集合；当前 key 和 value 都是 URI，运行时装配可按 URI 创建并复用客户端。

### 路由表与扩缩容

`RouteTable` 是启动期构造的只读持久化布局，不监听 yml，也不负责数据迁移。直接给已有规则增加、删除或重排
`shards` 会改变取模结果，例如从两个 endpoint 扩成三个 endpoint 时，大量已有记录会被路由到新位置。tx 不会自动
双读、双写或从旧 endpoint 回查，这类修改必须先停止对应写入、迁移数据、验证后再切换配置。

生产环境优先把一个 Mongo 集群的稳定代理地址配置成一个 endpoint，让云服务在该 endpoint 后完成节点、
副本和数据 shard 的扩缩容。例如下面的 Mongo 多地址连接串在 `RouteTable` 中仍然只是一个标量 endpoint：

```yaml
role: "mongodb://mongos-a:27017,mongos-b:27017/game"
```

只有确实要把业务数据拆到两个互相独立的存储集群时，才配置两个应用层 endpoint：

```yaml
role:
  - "mongodb://role-cluster-a/game"
  - "mongodb://role-cluster-b/game"
```

对于单调递增的数字 ID，可以保留旧区间并为未来 ID 增加新区间，避免旧记录重新取模。tx 要求明确写出前一区间的
`max`，不会根据后一条规则自动推断迁移边界：

```yaml
role:
  - min: 1
    max: 999999
    shards: ["mongodb://role-a"]
  - min: 1000000
    shards: ["mongodb://role-a", "mongodb://role-b"]
```

这只是静态布局能力，不是自动扩容。它只适用于能保证未来 ID 落入新区间的数字字段；字符串路由值是哈希结果，
不能用这种方式区分新旧数据。

## Redis 具名存储

`storage/config.RedisConfig` 只表达“存储名称 → 单个 URI”。本地可使用单节点，生产使用云 Redis 的稳定代理地址：

```yaml
main: &main redis://127.0.0.1:6379?db=14
role: *main
msgq: *main
fusion: *main
rank: redis://rank-proxy.example.com:6379
```

[存储运行时](../storage/runtime/runtime.go)先解析全部路由，再按 URI 顺序建连并 Ping。同一服务实例内多个名称指向同一 URI 时，只解析一次并共用一个连接池。不同服务实例即使配置相同也各自建池。同一实例内不同 URI 即使指向相同地址也各自建池。[独立 Save](#fusion-indexed) 判定复用解析结果，按地址判断是否共享故障，不能靠换库号隔离。

普通和索引模式都将调用期限传给 go-redis 的套接字读写。普通模式沿用驱动或 URI 的重试配置，索引模式关闭隐式重试。旧的 URI 数组与 `min/max/shards` 配置直接报错。切换 URI 不会复制旧数据，必须由部署方安排迁移后再切换。

GD 元数据的 `routeType` 在 Redis 中是存储名称；`RecordKey.ShardKey` 只参与 Key/Hash Tag 构造，不选择连接。
`redis.Stores` 的单条操作与批量读取都按该名称选择 adapter，批量读取保持输入顺序，使用原生 `MGET`。

业务直接操作 Redis 时声明 `redis-storage`，通过 `Redis server.RedisStorage` 字段取得共享命令接口。连接生命周期仍由宿主管理。

```go
client, err := s.CMods.Redis.Clients().Client("rank")
if err != nil { return err }
result, err := client.Eval(ctx, script, keys, args...).Result()
```

返回值是 go-redis 的 `redis.Cmdable`，支持 String、Hash、List、Set、ZSet、Stream、Lua 和 Pipeline 等原生命令。保留原生参数、结果类型和 `redis.Nil`，无需逐个包装命令；业务不得创建或关闭共享连接。GD 读写仍使用 `RedisReader` 和存储写入入口，两者复用底层连接。
需要手动装配适配器的测试或基础设施可直接传入具名客户端：

```go
client := txgoredis.NewClient(goRedisClient)
stores, err := txredis.NewStores(map[string]txredis.LuaClient{
    "role": client,
    "rank": client,
})
```

`NewStores` 校验空配置、空名称及 nil/typed-nil 客户端，未知名称在访问时返回错误。它不发现 Redis 节点、不管理槽位，
也不自动扩容或迁移。框架 runtime 使用 `go-redis.NewClient`，生产依赖兼容单端点访问的代理，而不是原生 Cluster 节点直连。

云代理必须支持原生跨槽 `MGET` 及同槽 Lua。Lua 操作的 Key 必须有明确的同槽边界，代理不会拆分任意脚本。
`LoadOptions.ClusterSafe` 仅是高级手动装配客户端的按 Hash Tag 拆分读取选项，不会让普通 `NewClient` 获得 Cluster
节点发现或 MOVED/ASK 重定向能力。完整云服务要求见 [部署要求](design.md#redis-代理与集群能力)。

### routeBy、idField 和 hash tag

`idField` 表示业务主键，`routeBy` 表示路由字段。两者相同时，`RecordKey.ID` 就足够生成 Redis key：

```text
// @redis:`routeType:"role" routeBy:"RoleId" idField:"RoleId" key:"role"`
// roleId = 1001
role:{1001}
role:{1001}:items
```

两者不同时，生成代码需要把 `routeBy` 字段也放进 `RecordKey.ShardKey`，让主文档和 subKey 使用同一个 hash tag：

```text
// @redis:`routeType:"arena" routeBy:"RoleId" idField:"ID" key:"arena"`
// id = 90001, roleId = 1001
arena:{1001}:90001
arena:{1001}:90001:members
```

这样同一条记录的 main key、subKey key 和版本 key 能落到同一个 Redis Cluster slot；批量读取多条记录时，不同记录仍可能落到不同 slot。

## Mongo 存储模型

Mongo adapter 当前支持：

- `ApplyChangesWithOptions`：直接遍历生成 Store，把结构化变更转成 Mongo update 文档。
- `LoadDocument`：按记录键读取单条文档，可带 projection 字段。
- `LoadDocuments`：按记录键批量读取并保持返回顺序。
- `ReplaceDocument` 按记录键替换整文档。Fusion 延迟回写使用 [ReadDocumentVersion 与 ReplaceDocumentAtVersion](../storage/mongo/version.go) 做条件写入。
- `BackfillDocumentWithOptions`：用单条 `$setOnInsert + upsert` 仅创建缺失文档；已存在时返回 `inserted=false`，不覆盖字段。
- [`Reserve`](../storage/mongo/mongodriver/database.go) 在指定的 collection/key 上原子增加正 `int64 size`，返回预留区间的新上界。
- `ApplyDelete` 删除 Mongo 文档。Fusion 由[删除流程](../storage/fusion/delete.go)在 Redis 标记删除后调用，不能绕过 Fusion 单独删除冷数据。
- `mongo.Cluster`：按 `routeType` 和分片键路由到具体 Mongo adapter；批量读取会按 shard 分组并按输入顺序还原结果。

项目装配时应传入同时实现所需读写能力的官方 driver 薄适配，而不是直接传任意对象：

```go
database := txmongodriver.NewDatabase(mongoDB)
adapter, err := txmongo.NewAdapter(database)
if err != nil {
	return err
}
```

`txmongo.Client` 在编译期要求装配对象同时实现 `Updater`、`Replacer`、`Deleter`、`Finder`、
`BatchFinder` 和 `CounterReserver`。官方 driver 的 `txmongodriver.Database` 已满足该契约；自定义 client 缺少任一能力时无法通过编译，
nil 或 typed-nil 则由 `NewAdapter` 在启动装配阶段返回 `mongo.ErrClientNotConfigured`。运行期不再通过动态断言补能力，
批量读取也不会退化为逐条查询。

Mongo adapter 通过统一 filter 抽象调用底层 client：默认 filter 是 `{_id: id}`；配置
`idField` 时 filter 字段由 `spec.BSONName(idField)` 推导。Mongo update 会遵守 `storage.ApplyOptions.Upsert`：
生成 Store 的 Insert/Replace 路径会启用 upsert，Update 路径会关闭 upsert，避免普通更新意外创建缺失文档。
`idField` 是不可变记录身份：普通增量更新不能修改它，upsert 会从 `$set` 排除该字段并由等值过滤条件写入。
条件回填若使用普通 BSON 字段作为 `idField`，该字段必须声明单字段唯一索引；否则入口在发起 Mongo 写入前返回错误，
避免并发首次创建形成重复业务身份。物理 `_id` 直接使用 Mongo 自带的唯一索引。

服务声明 `mongo-storage` 后，通过 `Mongo server.MongoStorage` 字段使用受路由与健康状态约束的原子能力。

```go
mongoStorage := s.CMods.Mongo
high, err := mongoStorage.Reserve(ctx, "global", int64(1), "project_counters", "example", 100)
if err != nil {
	return err
}
inserted, err := mongoStorage.BackfillDocumentWithOptions(ctx, spec, key, document, storage.ApplyOptions{})
```

此次调用预留 `[high-99, high]`。同一 collection/key 只有落到同一 Mongo 分片时才是同一个计数器。
常规路径执行一次 `findOneAndUpdate`，使用 majority 写关注、`$inc` 和 `upsert`，要求已有计数满足 `0 ≤ value ≤ MaxInt64 - size`。
并发首次创建时，只有 Mongo 明确返回 `E11000` 且 `keyValue._id` 等于当前计数键，适配器才沿用原 ctx 和相同条件再更新一次，并关闭 `upsert`。未匹配到合法记录时保留原冲突，负值及耗尽的计数器不会被重置。
其他唯一键冲突、缺少键值的错误、超时和写确认失败均不触发适配器补写。结果未知时可能已经消耗号段，调用方不得使用未确认的编号。
项目完整负责业务 collection、计数键、号段大小、本地缓存与编号区间，不由 tx 定义；未消费区间可以形成空洞。
SessionID 使用独立的 `CModSessionID`，不通过 Mongo 计数器分配。

Mongo TTL index 的字段级 `expireAfter` 会删除整条文档，不是删除单个字段。生成阶段应限制同一类型最多一个 TTL 字段。

### Mongo 配置与装配示例

Mongo 使用 `storage/config.RouteTableConfig`，Redis 则使用独立的 `RedisConfig`。最简单的本地配置可以把多个 routeType 指向同一个 Mongo endpoint：

```yaml
main: "mongodb://127.0.0.1:27017/txgame"
role: "mongodb://127.0.0.1:27017/txgame"
rank: "mongodb://127.0.0.1:27017/txgame"
```

Mongo URI 可以包含副本集成员或多个 `mongos` 种子地址。无论 URI 中有几个地址，只要它在 yml 中是一个标量，
tx 就把它视为一个应用层 endpoint；Mongo Go Driver 和 Mongo 集群负责该 endpoint 内部的节点选择、故障转移与数据分片。

如果生产环境按业务或 routeBy 区间拆分多个 Mongo endpoint，可以写成规则数组：

```yaml
role:
  - min: 1
    max: 999999
    shards:
      - "mongodb://role-a.example.com:27017/game"
      - "mongodb://role-b.example.com:27017/game"
  - min: 1000000
    shards:
      - "mongodb://role-c.example.com:27017/game"
arena:
  - "mongodb://arena-a.example.com:27017/game"
  - "mongodb://arena-b.example.com:27017/game"
```

启动时由业务工程读取 yml，创建官方 MongoDB driver client，再交给 tx 的薄适配层：

```go
var mongoRoutes storageconfig.RouteTableConfig
if err := yaml.Unmarshal(body, &mongoRoutes); err != nil {
	return err
}

routeTable, err := mongoRoutes.RouteTable()
if err != nil {
	return err
}

shards := map[string]txmongo.Client{}
for endpoint := range mongoRoutes.Endpoints() {
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(endpoint))
	if err != nil {
		return err
	}
	dbName := databaseNameFromURI(endpoint)
	shards[endpoint] = txmongodriver.NewDatabase(client.Database(dbName))
}

mongoCluster, err := txmongo.NewCluster(routeTable, shards)
if err != nil {
	return err
}
```

对应 import 路径：

```go
import (
	"github.com/ngnl47/tx/storage"
	storageconfig "github.com/ngnl47/tx/storage/config"
	txmongo "github.com/ngnl47/tx/storage/mongo"
	txmongodriver "github.com/ngnl47/tx/storage/mongo/mongodriver"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"gopkg.in/yaml.v3"
)
```

上面示例中的 `databaseNameFromURI` 由业务工程实现，用来从项目配置或 URI path 中决定 database 名称。tx runtime 不读取工程 yml，也不持有具体 Mongo client 生命周期；业务工程应在服务关闭时断开官方 driver client。

批量读取时，`mongo.Cluster` 会先按 `routeType` 和 `RecordKey.ShardKey` 找到 endpoint，再对每个 endpoint 发起一批 Mongo 查询，最后按输入顺序还原：

```go
stores, exists, err := data.LoadGDRoleStoresByID(ctx, mongoCluster, []int64{1001, 1002, 1003})
```

如果某个类型 `routeBy != idField`，生成的 `ByID` 批量 helper 会被跳过。业务需要显式构造带 route 字段的 `RecordKey`，保证每条记录能路由到正确 Mongo endpoint：

```go
keys := []storage.RecordKey{
	data.GDArenaRecordRecordKey(90001, 1001),
	data.GDArenaRecordRecordKey(90002, 1002),
}
stores, exists, err := data.LoadGDArenaRecordStores(ctx, mongoCluster, keys)
```

### Mongo filter 和字段名

`@mongodb.idField` 使用 Go 字段名，runtime 会通过该字段的 `bson` tag 推导 Mongo filter 字段：

```go
// @mongodb:`routeType:"role" routeBy:"RoleId" idField:"RoleId" collection:"roles"`
type GDRole struct {
	RoleId int64  `json:"roleId" bson:"roleId" msgpack:"roleId" mongodb:"index,unique"`
	Name   string `json:"name" bson:"name" msgpack:"name"`
}
```

读取、更新或删除 `RoleId=470001` 时，Mongo filter 是：

```go
bson.M{"roleId": int64(470001)}
```

因此，`idField:"RoleId"` 表示“tx 用这个 Go 字段作为业务记录身份”，`bson:"roleId"` 决定实际查询字段。
`bson:"_id"` 仍表示绑定 Mongo 物理主键，但只作为特殊存储结构的显式能力，不作为业务角色模型的默认写法。

### 写入示例

新建或首次缓存时，调用方显式启用 upsert：

```go
role := data.NewGDRole()
role.SetRoleId(470001)
role.SetName("alice")

err := storage.Create(ctx, mongoCluster, role.Store())
```

普通保存默认关闭 upsert：

```go
role.SetName("bob")

err := storage.Save(ctx, mongoCluster, role.Store())
```

如果 Mongo 中没有对应记录，普通保存不会新建文档。需要明确创建时使用 `storage.Create`。
Mongo adapter 会校验单文档写入结果：普通 `Save` 未匹配记录时返回 `storage.ErrNotExists`，并保留
Store 当前变更供业务定位或重试；`Create` 只接受“匹配已有记录”或“新建一条记录”两种结果。
把字段写为当前已有值时，Mongo 的 `ModifiedCount` 可以为 `0`，这仍是合法成功。

集合元素删除会转成 Mongo `$unset`：

```go
role.ItemsStore().Delete(1001)

err := storage.Save(ctx, mongoCluster, role.Store())
```

对应 Mongo update 语义接近：

```go
bson.M{
	"$unset": bson.M{"items.1001": ""},
}
```

map key 级变更会转换为 Mongo dot path。例如 `Items[1001]` 会写成类似 `items.1001`。
如果 `map[string]` 的 key 为空字符串，或包含 `.` / `$`，runtime 不会转义或改写业务 key，而是在 Mongo 边界降级为整 map 字段写回：

```go
role.LabelsStore().Set("foo.bar", 7)

err := storage.Save(ctx, mongoCluster, role.Store())
```

对应 Mongo update 会写 `labels` 的完整当前 map，而不是写 `labels.foo.bar`。这样 Mongo 中保存的 key 仍然是业务可读的 `foo.bar`。
如果此时生成 Store 无法读取 `Labels` 的完整当前值，保存会直接返回错误；不会以 `null` 替代整张 map。
同一轮内即使还修改了 `Labels["safe"]`，Mongo 也只写一次完整 `labels`，避免 `$set` 同时出现 `labels` 与 `labels.safe` 的父子路径冲突。

同样地，若先整体覆盖集合、结构体指针或集合元素，随后又修改其子字段，Mongo 边界会以父路径的**最终当前值**做一次整路径替换，并移除后续子路径。例如：

```go
role.SetItems(map[int32]*data.GDItem{1002: {ItemId: 1002, Quantity: 9}})
role.ItemsStore().Get(1002).SetQuantity(10)

err := storage.Save(ctx, mongoCluster, role.Store())
```

最终只生成类似 `$set: {"items": <当前完整 Items>}` 的 update，不会在同一个 Mongo update 中同时写入 `items` 与 `items.1002.quantity`。

### 读取示例

完整读取：

```go
role, exists, err := data.LoadGDRole(ctx, mongoCluster, data.GDRoleRecordKey(470001))
```

部分字段读取：

```go
role, exists, err := data.LoadGDRoleFields(ctx, mongoCluster, data.GDRoleRecordKey(470001), "Name", "Power")
```

传入字段使用 Go 字段名，runtime 会转换为 Mongo projection 字段名。上例中 Mongo projection 使用 `name` 和 `power`。
生成代码会自动补充 `idField`，避免部分读取后的对象缺少记录键。

批量读取：

```go
stores, exists, err := data.LoadGDRoleStoresByID(ctx, mongoCluster, []int64{1001, 1002, 1003})
```

`mongo.Cluster` 会先按 routeType 和 shardKey 分组，再在每个 Mongo endpoint 内使用 `$in` 查询，最后按输入顺序还原结果。

### Mongo TTL 索引

字段级 `mongodb:"index,expireAfter:0"` 表示创建 Mongo TTL 索引。TTL 到期后 Mongo 删除的是整条文档：

```go
ExpireAt time.Time `json:"expireAt" bson:"expireAt" msgpack:"expireAt" mongodb:"index,expireAfter:0"`
```

这通常用于临时房间、临时任务等可物理过期的数据。不要把它理解成“删除 ExpireAt 字段”。TTL 只能是单字段升序或
降序索引；同一类型多个 TTL 字段、复合 TTL、`_id` TTL 都会在生成阶段直接拒绝。

### Mongo 索引初始化

字段索引注解会进入生成的 `TypeSpec`。选择 Mongo 或 Fusion CMod 时，`server.Server` 在开放业务入口前按生成类型注册表
汇总并创建当前服务 Mongo 路由表覆盖的索引。生成注册表可以包含其他服务使用的 GD 类型；其 `routeType` 未出现在
本服务配置中时不会参与本次初始化。

txgen 同时会在对应 GD 生成文件头部写出当前 `createIndexes` 目标状态语句。生产环境已有大集合需要新增索引时，应在
停机维护期间先由运维执行该语句并确认完成，再发布依赖新索引的服务；服务启动阶段随后通过幂等 `createIndexes` 对齐
同一份生成元数据。生成注释不记录索引迁移历史，也不会删除已经存在的索引。

- `mongodb:"index"` 创建匿名单字段索引，名称根据最终 BSON 路径和顺序稳定生成，例如 `platformUId_1`。
- 多个字段的 `mongodb:"index:p_id"` 按 Go 字段声明顺序合并为一个命名复合索引。
- `mongodb:"index::areaId:1:deleted:1:roleId:1"` 直接声明 BSON 路径和顺序。
- 多个实例可以并发启动；定义完全相同的 `createIndexes` 是幂等操作。
- 框架只创建声明的索引，不自动删除数据库已有索引。已有同名索引与新定义不一致时 Mongo 返回冲突，服务启动失败。

显式复合定义里的路径已经位于 Mongo 边界，因此必须使用 BSON 名。例如 Go 字段 `RoleId` 的
`bson:"_id"` 应写 `_id`，不能写 `RoleId`。普通单字段和跨字段命名索引不需要重复 BSON 名，runtime 会通过生成的
字段元数据完成转换。

## 通用文档接口

`tx/storage` 提供 Redis、Mongo、Fusion 和生成代码共用的文档接口：

- `DocumentLoader`：按 `TypeSpec + RecordKey` 读取单条文档。
- `BatchDocumentLoader`：按 `TypeSpec + []RecordKey` 批量读取文档。
- `DocumentReplacer`：按 `TypeSpec + RecordKey` 整文档替换。
- `DocumentReplacerWithOptions`：整文档替换并接收 `storage.ApplyOptions`，用于需要 TTL/upsert 等写入语义的路径。
- `DocumentBackfiller`：仅在目标文档仍不存在时原子回填；返回 `false` 表示并发写已经创建目标，调用方必须读取当前值。

无索引回写在收敛 TTL 时发现修订变化，由处理器重新入队。未装配延迟队列时返回依赖错误。索引回写随 Save 租约结算续排。

这些接口传递的 `map[string]any` 统一使用 **JSON 字段名**，不是某个具体数据库的原始文档。生成的
`TypeSpec` 会提供 `DocumentFactory`；Mongo adapter 用它把公共文档还原为 GD 对象，再由 `bson` tag
写入或读回 Mongo。因此 Fusion 可以直接把 Mongo 回源结果回填 Redis，不会把 Mongo 的 `_id` 或缩写字段名
写进 Redis。

```go
// 输入定义：JSON、BSON 字段名不同。
type GDRole struct {
	RoleId int64 `json:"roleId,omitempty" bson:"roleId,omitempty" mongodb:"index,unique"`
	Power  int64 `json:"power,omitempty" bson:"p,omitempty"`
}

// 任何 DocumentLoader 的返回值都使用 JSON 名。
doc, exists, err := mongoAdapter.LoadDocument(ctx, data.GDRoleTypeSpec(), key)
// doc == map[string]any{"roleId": json.Number("1001"), "power": json.Number("47")}

// 传给 Mongo replacer 仍写为 BSON 名：{roleId: 1001, p: 47}。
err = mongoAdapter.ReplaceDocument(ctx, data.GDRoleTypeSpec(), key, doc)
```

`LoadFields` 的入参始终是 Go 字段名，例如 `"Name"`；公共文档返回键仍是 JSON 名 `"name"`。
Redis 的部分读取按 main/subKey 的 key 粒度优化：当请求字段位于 main 文档中时，读取结果可以包含同一 main
文档内的其他字段。Mongo 通过 projection 通常只返回请求字段和记录键。

完整文档经过 `omitempty` 编码时，零值字段可能在 Mongo 或 Fusion 回填后的 Redis 文档中不存在；生成的 GD
对象解码后仍得到对应 Go 零值。索引模式保留[固定子键](#fusion-fixed-subkeys)，子文档可以没有任何字段。

### GD 字段演进约定

持久化 GD 的字段只新增，不删除、不改名、不改变 Go 类型，也不改变 `json`、`bson`、`msgpack` 字段名。需要
迁移时，输入定义保留旧字段并用注释标记废弃，由业务在加载或写入流程中完成迁移；框架不自动迁移，也不校验
历史文档是否缺少新增字段。旧文档缺少新增字段时，Go 解码结果自然为该字段的零值。

这些接口是 Store 读取、Fusion 回源、Redis 热数据回填和延迟保存回写的共同边界。具体后端仍负责把
`RecordKey` 转成自己的底层定位方式，例如 Redis key/hash tag 或 Mongo filter。

独立对象可在框架装配层把 Redis、Mongo 或无索引 Fusion 适配器传给 `storage.Create/Save`。
例如已经加载的独占对象可用 `storage.Save(ctx, adapter, record.Store())` 保存。
业务侧用 `db.Save(ctx, record)` 隐藏适配器选择。同步根需要完整记录和修订，交给[根事务](#fusion-procedure)处理。

需要写测试时，可以用内存假实现，只实现最小接口：

```go
type fakeLoader struct {
	doc map[string]any
}

func (f fakeLoader) LoadDocument(context.Context, meta.TypeSpec, storage.RecordKey, ...string) (map[string]any, bool, error) {
	return f.doc, f.doc != nil, nil
}
```

这样生成 Store 的加载逻辑可以在不启动 Redis/Mongo 的情况下单测。

<a id="fusion-procedure"></a>
## Fusion 同步 Procedure（ST4）

[默认 Procedure](../server/builder.go) 在根提交时直接写入 Fusion。[txgame 的 Game](../../txgame/server/services/game/registration.go) 还需直接声明 `fusion-storage`，供业务访问受管根。以下只展示事务与存储部分，`cfg` 已配置 Redis、MongoDB 与健康探测，`Service` 是项目实现的服务。

```go
cfg.Runtime.Fusion.DirtyNamespace = "game-test"
builder := server.New(cfg).GeneratedData(data.DefaultTypeRegistry())
builder.Services(server.ServiceRegistration{
    Spec: server.ServiceSpec{
        Name: "game",
        Requires: []cmod.Requirement{
            cmod.Require("procedure"),
            cmod.Require("fusion-storage"),
        },
    },
    Instance: &Service{},
})
```

消费端也须启用相同的 Dirty 命名空间。默认 Procedure 缺少命名空间，或同一宿主将索引模式与独立 WriteBack 组合使用时，启动校验失败。txgame 的 Dirty 命名空间沿用稳定的延迟任务前缀。

生成器通过 [domain 声明](../../txgen/docs/reference.md#fusion-domain)选择受管根。以下为 `Process` 内的调用，完整示例见[双宿主测试](../../txgen/tests/testdata/fusion/procedure_test.go)。

```go
role, found, err := data.FindGDRole(tx.Context(), roleID)
if err != nil { return err }
if !found { return storage.ErrNotExists }
role.Store().SetName(name)
return nil // 根过程返回后才发起提交
```

- `Find`、别名和批量入口按类型和完整键复用同一轮对象。事务内的 `Snapshot` 深复制当前视图，事务外读独立存储副本。投影只供事务外读取。禁止用直接保存、快照差分、手动登记副本或事务外创建绕过受管路径。
- `txruntime.Create(tx.Context(), value)` 登记单根条件创建。创建不得与其他创建或更新一起提交。已存在返回 `txredis.ErrRecordExists`。更新只提交有变更的根，逐根检查读取时的修订，冲突返回 `txredis.ErrRevisionConflict`。只读过程不发提交脚本，冷读仍可触发干净回填。物理删除仅用于[按 ID 隔离修复](#fusion-delete)。
- 根事务只允许一个域名、带类型的路由值和数据后端。写批次额外检查实际槽。多把本机锁可以保护同域的不同根。只读根不参加 Redis 版本比较，不能把多个根的读取当成分布式一致快照。
- `Call` 返回或 `Future.Await` 取得成功时，本轮写入与 Dirty 已获确认。先区分 `*txn.AfterCommitError`，再检查 `errors.Is(err, storage.ErrCommitUnknown)`。例如应答丢失时同时包含期限错误，仍按未知处理。详见[回调与排水](procedure-calls.md)。Save 发布、Mongo 确认和 Redis 自身持久性另有边界。
- 框架接线可用 `txn.NewFusionRuntime(rt)` 绑定已启动索引模式的 [storage/runtime](#fusion-indexed)。共用的批次元素 `storage.FusionUpdate` 和未知结果 `storage.ErrCommitUnknown` 归属存储契约，事务层不依赖 Redis 驱动。

<a id="fusion-hot-commit"></a>
## Fusion 同槽提交（ST2 存储层）

[FusionStore](../storage/redis/fusion.go) 绑定一个数据后端和固定的 Dirty 命名空间。同一批数据的写者必须共用该命名空间。[txgame 端到端验收](IMPLEMENTATION_PLAN.md#st6-local)覆盖换 Game 后读回。切换前须完成 [ADR 0001 的数据核对](adr/0001-fusion-storage.md#切换和回退)，避免旧写者绕开索引。

`stores` 由 `txredis.NewStores` 装配。`txredis` 指 `storage/redis`，`fusion` 指 `storage/fusion`。使用 [go-redis 适配器](../storage/redis/goredis/client.go)时，创建单机或代理客户端指定 `MaxRetries: -1`，原生集群还需 `MaxRedirects: -1`。保留自动重试的客户端不能装配此入口。装配一次，复用脚本摘要和槽映射。

```go
hot, err := stores.Fusion("main", "txgame", fusion.Config{})
if err != nil {
    return err
}
doc, rev, err := hot.Load(ctx, spec, key)
if err != nil {
    return err
}
if doc == nil {
    return storage.ErrNotExists
}
```

用每个根的完整文档初始化对应 Store，并保留它自己的 `rev`。以下使用两个独立的测试根，第二根按同一 RoleId 路由。调用方独占对象到返回。单根保存只传一个 `FusionUpdate`。

```go
hints, err := hot.Commit(ctx,
    storage.FusionUpdate{Domain: "role", Store: roleStore, Revision: roleRev},
    storage.FusionUpdate{Domain: "role", Store: bagStore, Revision: bagRev},
)
```

- `Load` 用一次脚本读取主文档、子键和修订。热记录不存在时返回 `nil, "", nil`。普通命中和更新不取分布式记录锁。调用方不得把旧正文与后来单独读取的修订配对。
- `Commit` 只更新已有脏根。无变更不发请求。不同域名、路由值或其类型、后端、槽及键重叠均在发送前拒绝。脚本先核对所有根再写入，修订不符返回 `ErrRevisionConflict`。确认后清除 Store 标脏，`hints` 只包含新加入 Dirty 的记录。持续修改刷新脏期限，不推迟首次应写回时间。
- `Create` 和 `Backfill` 均传入完整文档和 `stores.LockRecord` 取得的锁。调用方在锁内复查 Redis 和 Mongo。确认不存在才能创建，创建登记 Dirty 并返回任务。从 Mongo 干净回填只写正文、修订和清洁期限。已有根、失锁、残留脏索引或子键分别拒绝。两者均不可混入更新批次。
- 部署时确认数据 Redis、代理及服务账号允许执行[提交脚本](../storage/redis/scripts/commit_fusion.lua)所需的命令并访问对应的键。三个写入口都不逐键预检 ACL。脚本在写入前明确拒绝数据冲突时，整批未写入。若执行中途因权限等错误中断，已执行的写入不会自动撤销。
- 调用方先用 `errors.Is(err, storage.ErrCommitUnknown)` 判断结果未知，再区分取消和其他错误。应答不明时保留标脏，禁止自动重放。确认只覆盖数据 Redis。直接调用 `hot.Commit` 只返回提示，需由[存储运行时](#fusion-indexed)接续发布与清脏。

<a id="fusion-fixed-subkeys"></a>
#### 索引式 Fusion 的固定子键

创建和冷回填按类型元数据为每个未忽略的 `subKey` 后缀保留一份 JSON 文档。同一后缀的字段共享一个键。允许 `omitempty` 省略字段。即使首次只请求名称，需要回填时也从 Mongo 读取完整文档，按完整布局写入 Redis 后再返回投影。

| 操作 | Redis 子键示例 | 读取与回写 |
| --- | --- | --- |
| 创建或回填文档没有该后缀的字段，或删去最后一个字段 | `role:{1001}:items` 存 `{}` | 文档完整，无额外业务字段 |
| [`txruntime.Create`](../storage/runtime/indexed.go) 的 `AllTouch` 显式提交 nil map | `{"items":null}` | 保留显式 nil。这里读取全字段变更流，不对 GD 整体执行 `omitempty` 序列化 |
| 后续 Procedure 首次向加载出的空 map 执行 `ItemsStore().Set(3, 7)` | `{"items":{"3":7}}` | 声明事务域的生成 Store 在修订校验下替换 `items` 字段。重新加载非空 map 后恢复按键增量 |
| `ClearItems()` 或 `ItemsStore().Clear()` | `{"items":{}}` | 按路径覆盖，原条目不再出现 |
| `ClearQueue()` | `{"queue":[]}` | 保留空数组类型 |
| 主文档仍在，但声明的 `items` 子键缺失 | Redis 返回缺键 | 读取该子键、整根提交、回写及清脏均拒绝 |

- 事务热读与回写检查全部子键。快照单读和批读检查本次请求的键。用 `errors.Is(err, txredis.ErrOrphanedRecord)` 识别缺键，禁止把残缺快照交给业务或用 Mongo 旧值补洞。整组正常过期后仍按锁内复查、核对 Dirty 和全量回填处理。主键标记 `@tx:deleted` 走[删除流程](#fusion-delete)。
- 多根提交在首写前检查所有根，未改动的子键仅检查类型并续期。Mongo 写入返回后再检查整组文档，缺键保留 Dirty 和原期限，即使 `delayDelTime=0` 也不清脏。该检查不验证任意 JSON 内容或检测被替换为其他合法值的键。
- 普通 Redis 及无索引策略仍允许稀疏布局。切换历史数据或新增子键前见 [ADR 0001](adr/0001-fusion-storage.md#切换和回退)。完整性与回写故障用例见 [TestIndexedSubkeyIntegrity](../tests/fusion_indexed_test.go)。

完整调用和反例见[单机与分槽测试](../tests/fusion_commit_integration_test.go)及[发送前校验](../tests/fusion_commit_test.go)。

<a id="fusion-indexed"></a>
## Fusion 索引回写（ST3 存储运行时）

[可选装配](../storage/runtime/indexed.go)使用 `storage/runtime`。独立写者和消费者使用同一数据路由、类型注册表、Dirty 命名空间、Save 后端、任务前缀和分桶数。每个进程按职责启动后台工作，只有写者时不会自行回写 Mongo。当前 Game 由框架装配索引模式。

```go
rt := storageruntime.New(ctx)
if err := rt.StartIndexedRedis(ctx, redisCfg, "txgame", "fusion"); err != nil {
    return err
}
if err := rt.StartMongo(ctx, mongoCfg); err != nil {
    return err
}
if err := rt.StartFusion(ctx, opts, types); err != nil {
    return err
}
// 写者启动发布器。消费者执行下面的 Prepare 和 Start，可独立部署。
if err := rt.StartDelayTaskDispatcher(root); err != nil {
    return err
}
if err := rt.PrepareDelayScheduler(opts); err != nil {
    return err
}
return rt.StartDelayScheduler(root)
```

- `root` 是宿主的 `lifecycle.Tasks`。上例节选同进程启动顺序，宿主管理资源回收，启动失败也要停止已启动的任务。Save 名称与 `opts.DelayTaskRouteType` 一致，空值默认 `fusion`。数据路由另取名称，例如 `main`。具名配置使用单机或代理 URI，原生分槽测试直接装配底层适配器。
- 独立 Save 端点允许临时网络不可用，不供业务借用。共用地址即使库号不同也按共享后端处理。数据端点和 Mongo 仍参与健康检查。配置缺失、鉴权失败不能按网络断供降级。部署时同一物理后端应使用一致地址，不能靠不同 DNS 别名识别故障域。
- [`rt.LoadFusion(ctx, spec, key)`](../storage/runtime/indexed.go) 一次热读返回正文和修订。未命中直接进入 [`BackfillOnMiss`](../storage/fusion/strategy.go) 取锁复查。若其他实例已回填，跳过 Mongo。仍缺失时先核对 Dirty，再按需从 Mongo 全量回填。确认存在后重新成对读取正文和修订，不能用回填前的快照配上后读的修订。
- 用对应修订调用 `rt.CommitFusion(ctx, "main", updates...)`，数据 Redis 确认后由运行时接收首次变脏的提示。条件创建走 `rt.ChangeWriter().(storage.DocumentBackfiller)`。此装配拒绝无修订的普通更新，物理删除另走[受控维护入口](#fusion-delete)。勿与旧写者混用。
- [发布器](../storage/fusion/dispatcher.go)按记录合并，保留较早的绝对 `DueAt`。已确认 Dirty 的提示满额、超窗或退出遗留时由索引兜底，停止本地发布不会删除 Dirty 或触发即时扫描。[补漏](../storage/fusion/indexed.go)从 Dirty Index 恢复[缺失的 Save 任务或载荷](#fusion-save-recovery)。两路都由[同一个后台调度器](#fusion-save-polling)消费。[处理器](../storage/fusion/handler.go)先取 Mongo 版本，再读仍脏的热快照。拒绝以旧 Mongo 回填已丢正文的脏记录。Mongo 版本冲突留待下一次完整读取。Redis 修订变化保留 Dirty 并安排后续回写。
- 停止业务准入并等写者退出后，调用 `rt.DrainDelayTaskDispatcher(ctx)`。在途发布未退出时超时返回错误，保留依赖再次等待。取得发布权后，剩余受索引保护的提示可在失败或期限到达时记录数量并交给补漏。随后取消后台工作并等待实际退出，例如 `root.CancelAndWait(ctx)` 成功后再调用 `CloseRedis` 和 `CloseMongo`。未结算的 Save 任务靠租约到期恢复。关闭成功不代表 Mongo 已追平。

完整运行示例见 [TestIndexedRuntimeSaveRecovery](../tests/fusion_indexed_test.go)，轮转参数与故障边界见 [ADR 0001](adr/0001-fusion-storage.md#recovery)。

## Fusion 流程

txgame 走[同步提交](#fusion-procedure)和[索引模式](../storage/runtime/indexed.go)。根事务等待数据 Redis 确认，Dirty 支持重建遗漏的 Save 任务。建角仍按业务契约单独确认 Mongo。

以下步骤仅适用于未配置 Dirty 命名空间、使用 `StartRedis` 的独立宿主。

1. 业务变更记录在生成 Store 的字段槽、集合 key/index 和脏子节点索引中。
2. Redis Lua patch 热数据、递增 `@v`，并把 main/subKey/`@v` 的 TTL 统一刷新为 `dirtyTTL`。
3. `Strategy` 将 `TypeSpec + RecordKey` 登记到本实例的 `DelayTaskDispatcher`。同一分发器内相同根记录只保留最新登记。
4. Redis 热写与本地登记完成后，本次 Fusion 保存即可返回成功。受管对象先由 Procedure 登记 WriteBack，只有独立对象才能在事务外直接 `db.Save`。
5. 后台分发器把唯一一条延迟保存任务写入 Redis delayed task backend。
6. 无索引发布器进入连续退避时记录 Warn，按有上限的指数退避持续重试。成功后移除对应 pending，实际重投的批次全部成功后记录 Info。
7. 正常关闭时，服务入口和 Actor Delivery 邮箱先完成排空，CModProcedure 的 WriteBack 组件再最终保存内存 Store，Fusion CMod 随后限时发布全部本地 pending。完成后取消并等待所属 CMod 的后台工作退出，再关闭 Redis/Mongo；进程根取消不能替代组件自己的退出屏障。
8. Scheduler 到期 claim 任务，StorageTaskHandler 获取记录锁后先读取 Mongo 文档版本，再读取 Redis 当前热文档，按该版本条件替换 Mongo，并原子递增版本；冲突或失败沿现有任务重试重新执行。
9. Mongo 保存成功后，handler 仅在 `@v` 未变化时原子地把所有热数据键的 TTL 收敛为 `delayDelTime`；版本变化则重新排一条保存任务。
10. 任务成功后通过 Lua complete 删除该任务在 Redis 队列中的状态。

本地 pending 只保存根记录的 `TypeSpec + RecordKey`，不保存 GD、Store、变更文档或业务对象快照；同一角色连续保存一万次，在发布受阻期间仍只占一条根记录登记。它不设置需要业务估算的容量阈值。分发器与调度器登记到 Fusion CMod 的 Tasks；正常关闭先调用 `Drain`，只有 Redis 延迟任务队列确认接收后才删除 pending。排空达到 `runtime.lifecycle.drainTimeout` 后返回包含剩余 pending 数量的错误，`Server.Stop` 保留运行时及依赖供有限重试，不继续关闭存储，也不把超时伪装成成功。启动失败回滚同样先等待已启动的后台工作实际退出。

上述无索引路径在 Redis 热写失败时返回错误。热写成功后，任务后端的短时故障由后台日志和重试处理，避免调用方重放业务。正常关闭会补发本地 pending。若进程恰好在热写成功、任务持久化前异常崩溃，或排空超时后仍被运维终止，本地 pending 仍会丢失。该路径尚未接入[同槽 Dirty 索引](#fusion-hot-commit)。可按 `fusion delay task publish failed` 和 `attrs.state=backoff` 定位进入退避的时刻，结合关闭结果排查。阈值与通知由部署侧决定。

延迟任务队列使用 bucket hash tag，支持多个服务实例并发消费。语义是 at-least-once，Mongo 回写必须保持存储幂等。
Fusion 的 Mongo 接口使用 `storage.VersionedDocumentReplacer`。Mongo 内部 `_tx_version` 仅记录持久化版本，不包含实例或槽位信息，也不要求 GD 增加字段。首次落地使用插入，由 GD 记录标识的唯一索引防止并发创建；版本冲突不能用 upsert 覆盖。正常后台落地增加一次 Mongo 元数据读取，不增加业务到 Redis 的热写 I/O。
[发布器](../storage/fusion/dispatcher.go)和[调度器](../storage/fusion/scheduler.go)共用[指数退避计算](../storage/fusion/backoff.go)，各自维护重试状态。

- 索引式发布器在每批首次失败后等待 1、2、4、8 秒，之后每次等待 8 秒，无抖动。新提示不能提前唤醒。单次调用最长请求期限为 3 秒，父期限或提示期限更早时取较早者。在途调用实际返回后才允许下一次发布。
- 每条提示从首次经历失败轮次起最多保留 30 秒发布机会，含同轮尚未首投的条目。健康排队不计时，重复登记不续期。实际失败的代次重投还须早于原 `DueAt`。下一次允许发布时已经越界就提前移除，排水不再重发。例如连续快速失败时，第 23 秒失败后不等第 31 秒再投。详见[短时重投与补漏](fusion-dispatcher-retry-plan.md)。
- 无索引发布器按本地连续失败轮数持续重试，默认从 1 秒开始翻倍，最多 60 秒，不加抖动，允许新登记提前唤醒。
- 调度器按任务租约的持久化 `Attempts` 计算下一次排期，按令牌调用 `Retry`。达到上限后仍可重试。失败原因按[故障取证契约](#fusion-failure-logs)写入结构化日志，不写入 Redis 任务状态。

计算时从 `retryInitialDelay` 按 `retryMultiplier` 递增，先限制到 `retryMaxDelay`，再按 `retryJitter` 上下浮动。零表示关闭抖动。结果至少为 1 纳秒且不超过上限。例如 txgame 调度器配置 20% 抖动，基础延迟达到 60 秒上限后，退避在 48～60 秒之间。该范围只描述退避时长，实际执行间隔还受请求耗时和轮询影响。

Scheduler 按轮记录领取失败，按阶段统计结算错误。普通停服取消不额外记录错误。首次 Mongo 插入的未确认结果仍须[逐条取证](#fusion-failure-logs)。

同一记录被 worker 租用期间，业务仍可能产生新的 Fusion 热写。队列不会并发发放第二份任务租约，也不会只覆盖任务载荷后让旧 `Complete` 把新写入一并删除；新入队会记录后续到期时间。旧任务租约成功时，`Complete` 原子地把后续任务重新放回到期队列，并把它视为新的第 1 次处理；旧任务租约失败时，最新任务载荷合并进原任务并沿已有 `Attempts` 继续退避，不能借新写入绕过故障退避。

例如角色改名前一份快照已进入 Mongo 写入，此时角色再次改名。旧修订不能清除新变更。下一次回写会重新读取最新热文档。业务只需按所属模式保存，无需操作租约或重排任务。

Fusion 延迟发布入口只接受 `DelayedSave`，动作固定为 `save`。任务类型来自 `DelayedSave.Type`，`RecordKey` 只保存 ID 和可选的路由键。持久化后端与 `StorageTaskHandler` 校验类型、ID、路由键和动作。类型和动作不能为空，ID 和可选路由键只接受字符串或内建整数，ID 不能为空。非法任务返回 `task.ErrInvalidDelayTask`，处理器也拒绝未知动作。Fusion 按类型、记录 ID 和路由键合并任务，不额外添加后缀。任务不携带业务对象或 Store 变更，回写时读取 Redis 当前热数据。

领取时，[Redis 后端](../storage/task/redis/backend.go)用[任务标识和原始到期时间](#fusion-save-payload)还原任务。同批中非法标识或时间会报错，有效租约仍会返回。

[回写处理器](../storage/fusion/handler.go)共用类型注册表、记录锁和 Mongo 版本写入器。索引回写从 `IndexedStores` 取得存储并调用 `LoadDirty`，可省略普通 Redis 读取器。普通回写必须配置读取器，启用清洁期限收敛时还需修订读取和按修订设置 TTL 的能力。

`Complete` 和 `Retry` 还要求非空租约令牌和正数尝试次数。Redis 已回收或更换令牌时，旧 `Complete` 幂等返回，旧 `Retry` 返回 `task.ErrLeaseLost`，两者均不修改新租约。

索引模式下，Mongo 已写入但 `Confirm` 发现修订变化时，处理器保留 Dirty 并返回可由 `errors.Is(err, fusion.ErrSaveRequeue)` 识别的续排意图。由调度器消费该结果，手工包装处理器时须原样透传。解锁失败仍按处理失败退避。索引调度使用支持 `CompleteWithFollowup` 的 Redis 后端，通用 `DelayTaskBackend` 接口不变。后端缺少该能力时返回错误，不降级为普通入队。

[Complete 脚本](../storage/task/redis/scripts/complete.lua)先校验令牌。有 `pending` 时沿用其分值和载荷，否则按结算时刻加 `delaySaveTime` 同步登记排期和载荷。两种续排都重置尝试次数。无后续工作时删除任务。旧令牌只计失租，结算请求出错则返回错误，不再追加 `Retry` 或 `Enqueue`。独立 Save 的续排故障不关闭业务存储准入。

旧处理者失败且 `Retry` 返回 `task.ErrLeaseLost` 时，[Scheduler](../storage/fusion/scheduler.go) 根据处理器的补漏能力结算。

- 索引模式由当前持有者推进，遗漏任务由 Dirty Index 恢复。旧处理者不再调用 `Enqueue`，`RunOnce` 同时报告处理错误和失租，继续结算本批其他租约。
- 无索引模式沿用按记录身份补登记的行为。补登记失败时返回聚合错误。
- 标准 `StorageTaskHandler` 和运行时健康检查包装器自动提供 `HasDirtyIndex() bool`。手工包装索引处理器时应保留该方法，未提供时按无索引处理。有效租约下的失败退避和业务新写入登记保持原流程。

高级装配或测试替身只需要描述保存目标和到期时间：

```go
err := queue.Enqueue(ctx, fusion.DelayedSave{
	Type:     spec.Type.Ref,
	Key:      key,
	RunAfter: spec.Storage.DelaySave.Duration,
})
```

txgame 角色等同步根由[根 Procedure](#fusion-procedure)提交。只有独立存储对象可在事务外调用 `db.Save(ctx, obj)`。

Redis 任务标识保留定位值的标量类型和整数的十进制文本。下面的任务在领取后仍使用原始 Go 动态类型。

```go
item := task.DelayTask{
	Type:     "data.GDRole",
	ID:       uint32(47001),
	ShardKey: int16(7),
	Action:   "save",
}
```

这条任务往返 Redis 后，`ID` 仍是 `uint32`，`ShardKey` 仍是 `int16`；`uint64(9223372036854775809)`
也不会先转成 `float64` 再舍入。任务幂等键同时包含标量类型，所以 `int32(1)`、`int64(1)`、`uint32(1)`
和字符串 `"1"` 不会互相碰撞。txgen 会在生成期限制存储 `idField` 和 `routeBy` 使用 Go 内建 string/整数，避免任务恢复后无法重建自定义具名类型。

`Strategy.Validate()` 按装配模式检查依赖。两种模式都需要 Redis 记录锁和 Mongo 读取器。索引模式通过具名存储执行带修订的读写，使用有界提示发布器。无索引模式需要 Redis 变更写入器、读取器、条件回填器和本地任务提交器。独立装配时应处理 `Scheduler.Start` 返回的错误。

```go
if err := scheduler.Start(appContext); err != nil {
	return fmt.Errorf("start delayed task worker: %w", err)
}
```

运行期不为每次 Fusion 调用额外 Ping Redis 与 Mongo。各实例的存储运行时通过后台探针和真实 I/O 错误独立维护两个后端的准入状态。[进程指标](#runtime-health-metrics)汇总阻断读数，一个实例的闸门不会直接影响另一个实例的准入。Redis 类型只要求 Redis 健康，Mongo 类型只要求 Mongo 健康，Fusion 类型要求两端都健康。Mongo 已知不可用时，即使底层 Redis 可能命中热数据，Fusion 业务读取和写入也会在进入 Strategy 前返回 `runtime.ErrStorageUnavailable`。Redis/Mongo 的短时不可用只会让当前调用返回 `error`，不会使 `txgame` panic；业务 handler 应捕获错误并结束本次上行请求。

具体 go-redis/Mongo driver client 只把网络、超时等真实外部调用失败包装为 `storage.BackendError`，通用 Redis/Mongo adapter 只传播已经分类的错误。RecordKey 校验、变更/字段映射、BSON/Redis 返回值解码、未知 Lua 返回值等请求或协议语义错误，以及调用方 context 取消，不会触发本实例的后端阻断。自定义 driver adapter 需要遵守同一规则：只在能确认是后端通信失败的位置调用 `storage.NewBackendError`，项目运行时通过 `storage.BackendFromError` 识别故障来源。`storage.NewBackendError` 还会统一保留 `context.Canceled` 和 `context.DeadlineExceeded` 的原始语义，避免错误触发本实例的健康闸门。

[Redis 适配器](../storage/redis/goredis/client.go)收到套接字超时时，若调用期限已到，同时保留 `context.DeadlineExceeded` 和底层 I/O 错误，只结束本次调用。期限尚未到或没有设置期限时，套接字超时仍按 Redis 通信故障处理。已发送的 Fusion 提交未获确认时，仍须按 `storage.ErrCommitUnknown` 核对结果，禁止自动重投。

后台健康探针使用独立期限，探测超时仍计入后端故障。探针会记录开始检查时的 backend generation。若探针执行期间有真实业务 I/O 报告了更新的故障，较早的成功探针结果不能清除这次新故障。下一轮在新 generation 上完整成功的探针才会重新开放入口。

#### 热写成功与故障处理

- **txgame 同步根**。数据 Redis 在同一脚本内提交文档、修订和 Dirty Index。已确认的热写不会因为本地提示队列已满而失败。首次变脏的提示由[有界发布器](../storage/fusion/dispatcher.go)异步提交给 Redis Save，遗漏的任务或载荷由 [Dirty 补漏](#fusion-save-recovery)恢复。
- **无索引独立宿主**。普通热写与本地登记完成后返回。进程退出前须排空本地待发任务，未发布的登记无法通过 Dirty 恢复。
- 两种模式都不等待延迟回写 Mongo。热写为整组热键设置 `dirtyTTL`。发布或回写故障持续超过保留期时仍可能丢失未落盘数据，应及时检查[运行指标](#fusion-save-metrics)和[超期日志](#fusion-expired-dirty)。

外部通信失败应结束本次请求。StoreView 选择回调中修改业务值、混用 `BeginChange` 与 Store 模式等 API 违约仍属编程错误。
例如项目健康检查已判定 Mongo 不可用时，新的 Fusion 业务读取会返回 `runtime.ErrStorageUnavailable`，即便数据 Redis 已有热数据。事务外可读取独立快照或字段投影，完整受管查询在 [Process 内](#fusion-procedure)调用。

```go
// 事务外查询
snapshot, found, err := data.SnapshotGDRole(ctx, roleID)
```

#### 后台回写与冷加载

[回写处理器](../storage/fusion/handler.go)在记录锁内先取 Mongo 版本基线，再读取 Redis 最新快照和修订，按版本条件写入 Mongo。任务只描述记录身份和调度信息。重复领取不重放原业务操作。

- 索引模式使用 `LoadDirty` 和 `Confirm`。遇到删除标记时继续完成删除。确认时检查锁令牌、整组热文档与修订，修订变化保留 Dirty 并安排后续回写。热数据整组消失按[过期异常回收](#fusion-expired-dirty)处理。
- 无索引模式先读取 `@v` 再读取热文档，回写后按修订收敛 TTL。Redis 与 Mongo 均缺失时按已无记录处理。Redis 缺失而 Mongo 仍有记录时返回 `storage.ErrNotExists` 并保留重试。

[后台回写期限](adr/0001-fusion-storage.md)从申请记录锁前算起。取调用方剩余时间与 10 秒固定锁期的较短值，普通回写共用其前 90%。无调用方期限时最多给 9 秒，等锁和前序 I/O 都占用这段时间。Save 任务租约独立计时，不自动续租。

Mongo 成功结果迟到时不再发起清脏或 TTL 收敛。解锁沿用独立于业务取消的清理上下文，调度器用原上下文登记失败退避。若关闭或调用方超时导致无法结算，由 Save 租约过期恢复。超时不能撤销已经发出的请求，执行位和关闭排水都等待在途调用实际返回。

记录锁同样使用 Redis `PX`，高级调用方传入的 `storage.LockOptions.TTL` 必须至少为 `1ms`；
亚毫秒值会在任何 Redis I/O 前返回错误。

<a id="fusion-failure-logs"></a>
### Fusion 故障取证

先看 [Fusion 进程指标与队列快照](#fusion-save-metrics)，再按实例和失败阶段检索日志。一次 Save 故障可以同时影响发布、领取和补漏。各阶段分别取证，不能相加推算失败任务数。

| 观测位置 | 输出边界 |
| --- | --- |
| [业务存储健康闸门](../storage/runtime/health.go) | 业务调用只在首次关闭该后端准入时记 Warn。每轮[定期探测](../storage/runtime/runtime.go)失败记录当前原因，探测成功且没有更新的失败才重新开放并记 Info。独立 Save 不关闭业务 Redis 准入 |
| [发布器](../storage/fusion/dispatcher.go) | 索引式受固定退避约束，每个失败批次记一次 Warn。无索引模式可由新登记立即唤醒，记录进入退避的状态变化。连续退避后有实际投递且整批成功才记 Info。超窗只计数，索引排水汇总遗留项 |
| [调度器](../storage/fusion/scheduler.go) | 领取失败按轮记 Warn。处理和结算是两次操作，错误分别计数。单次结算成功或旧令牌幂等返回不能证明服务恢复 |
| [Dirty 补漏](../storage/fusion/indexed.go) | 读页或游标失败记一次 `page`。同页多个孤立 pending 等补登记异常分别记 `repair`。共享后端错误仍停止本页，不尝试剩余候选 |

[调度错误](../storage/fusion/failure.go)按处置需要取证，Redis Save 不持久化错误原文。

- 索引式运行时对等待记录锁超时、Mongo 条件写版本冲突按次计数。共享后端故障由准入闸门取证。热记录残缺、无法解码等独立异常逐条记录 `delay task handler failed`。同一错误链含共享故障与坏记录时仍保留坏记录身份。
- **首次 Mongo 插入核查**使用 `fusion first insert requires verification`。在退避登记前记录 `taskType`、`taskID`、`shardKey`、`revision`、`attempts`、`stage` 和 `err`。`insert` 表示首次写入调用报错，涵盖两种模式。无索引模式未启用 TTL 收敛时不读取修订，`revision` 为空字符串。`confirm` 表示索引模式下写入返回成功但未完成 Redis 确认。两者都需对照实际数据判断，不能仅凭日志断定写入结果。修订正常变化仍走续排。
- 有统计来源时，失租看后端结算结果，已归类的结算后端故障和请求超时看阶段计数。其他结算异常按 `delay task scheduler failed` 和 `stage` 检索。处理失败后退避登记也失败时，保留两步各自的证据，`RunOnce` 仍返回合并错误。没有统计来源或健康闸门的独立调度器保留相应错误日志。

[真实过期](#fusion-expired-dirty)按每次发现取证，即使任务已经重试也要在清理前输出 Error，更新过期计数和最近发现时间。清理失败后再次发现可能重复，不能用日志行数推算唯一损失记录数。

### Fusion 回源和回填

通过项目健康 gate 后，Fusion Strategy 内部先查 Redis，未命中时才回源 Mongo；Redis 命中不会在本次请求里额外 Ping Mongo。单条回源会先获取记录级 Redis 锁，并在锁内再次读取 Redis：如果第二次读取命中，直接返回 Redis 热数据；只有第二次仍未命中时，才从 Mongo 全量读取文档。Mongo 文档不会无条件覆盖 Redis，而是通过一条 Lua 原子执行“主热文档仍不存在才回填 main/subKey/`@v`”。若 Lua 发现普通业务热写已经创建主文档，Fusion 会丢弃旧 Mongo 候选并重新读取 Redis；Mongo 返回不存在时也会再读一次 Redis，避免把回源期间产生的热写误报为不存在。若类型未配置正数 `delayDelTime`，回填使用 `dirtyTTL`，仍不会生成永久 Redis key。

[批量读取](../storage/fusion/strategy.go)优先合并首次 Redis 查询。默认对每个缺失记录加锁复查，再从 Mongo 全量读取并条件回填。索引模式还在锁内检查 Dirty，防止用旧 Mongo 文档掩盖未确认的热数据丢失。

设置 `LoadOptions.SkipRedisBackfill` 后仍先查 Redis。索引模式的缺失项仍逐条取锁、复查 Redis、检查 Dirty，再按请求字段读取 Mongo。无索引模式可直接按字段批量回源。两种模式都跳过热文档回填。

玩家请求仍应按角色稳定路由到同一个逻辑 game owner，并由同一 Actor 邮箱串行处理；短断恢复继续沿用有效的 Locator 归属，正常退出后的重绑按退出确认契约执行。条件回填不替代这条集群规则，也不提供分布式并发控制。它只收紧存储边界的固有语义：Mongo 回源结果是缓存候选，只能填充缺失的 Redis 热文档，不能覆盖任何已经存在的当前值。

例如在恢复工具、高级存储入口或异常的双 owner 场景中，Mongo 候选是 `name="cold"`，而 Redis 已经存在 `name="hot"`：

```text
Mongo candidate: name="cold"
Redis hot write: name="hot"
Lua backfill:    mainKey 已存在，返回未插入
Fusion result:   重新读取 Redis，返回 name="hot"
```

Redis 投影按主文档和子键选择读取范围，再过滤字段。Fusion 始终包含主文档，完整性检查的范围见[固定子键契约](#fusion-fixed-subkeys)。独立 Redis 类型只请求子键字段时可跳过主文档。

Fusion 支持[显式物理删除](#ttl-与删除)。普通业务优先逻辑删除，按 ID 修复的隔离要求与迟到写入风险见 [ADR 0001](adr/0001-fusion-storage.md#deletion)。

### Fusion 初始化示例

Fusion 需要三类组件：

- Redis：同步热数据读写。
- Mongo：未命中回源和延迟回写。
- Fusion 延迟任务队列：登记“这条记录稍后保存到 Mongo”的延迟保存任务。

以下为无索引独立宿主的手工装配。txgame 使用[索引模式](#fusion-indexed)。

```go
fusionStore := fusion.Strategy{
	RedisApplier:    redisCluster,
	RedisLoader:     redisCluster,
	RedisBackfiller: redisCluster,
	RedisLocker:     redisCluster,
	MongoLoader:     mongoCluster,
	DelaySubmitter:  fusion.NewDelayTaskDispatcher(delayedSaveQueue),
	DirtyTTL:        30 * 24 * time.Hour,
}
```

标准服务由 Fusion CMod 装配运行时，分发器重试参数采用框架默认值。下例只展示热数据安全期限。

```yaml
runtime:
  fusion:
    dirtyTTL: 720h
```

`dirtyTTL` 默认 30 天，并且必须严格大于生成类型中最大的 `delaySaveTime` 和 `delayDelTime`。标准 `server` 在 Fusion CMod 预检阶段遍历生成 `TypeSpec`；任一类型不满足约束都会让启动直接失败，不会先连接 Redis/Mongo 再暴露运行期错误。例如 `delayDelTime:"86400"` 时，`dirtyTTL: 24h` 非法，至少需要配置为大于 24 小时的值。配置允许 Go duration；正数 TTL 至少为 `1ms` 且必须使用整毫秒，`dirtyTTL: 1500ms` 会以 `1500ms` 写入 Redis。

无索引宿主在事务外保存独立对象时，调用 `storage.Save(ctx, fusionStore, obj.Store())`。同一根再次保存会更新本地 pending 的代次，旧发布结果不能误删新登记。详见[无索引发布和排水](#fusion-流程)。

### 延迟回写任务

延迟任务不保存业务对象快照，也不保存字段变更日志。任务只保存记录定位信息：

```text
type = GDRole
id = 470001
shardKey = 470001
action = save
due = now + delaySaveTime
```

Scheduler 到期 claim 任务后，`StorageTaskHandler` 会读取 revision 和 Redis 当前热数据，再整文档 replace 到 Mongo。这意味着 10 分钟内同一条 `GDRole` 修改多次，Mongo 回写只需要使用 Redis 中的最新状态。

例如回写开始时 `role:{470001}@v` 为 `5`，期间根事务又提交了修订 `6`。旧回写无法缩短新热数据的 TTL，处理器会安排下一次回写。修订未变并通过确认时，按配置将主文档、子键和 `@v` 的 TTL 收敛至 `delayDelTime`。索引模式同时移除相应的 Dirty 成员。

<a id="fusion-save-payload"></a>
### Redis Save 的任务标识与原始到期时间

[任务幂等键](../storage/task/identity.go)同时用作各排期集合的成员和 Hash 的字段名。每段由十进制字节数、冒号及对应内容组成，依次为类型、带类型的 ID、带类型的路由键、动作及可选的非空后缀。无路由键写作 `nil`。按字节长度取段，字符串内的冒号和多字节字符不会改变分段。

以 64 桶、前缀 `txgame:task` 和角色 `int64(1000000001)` 为例，任务归入 17 号桶，目标 Slot 为 4352。

```text
任务标识 K = 11:data.GDRole16:int64:10000000013:nil4:save
txgame:task:17:{s16389}:payload   Hash  K → 1797307800123
txgame:task:17:{s16389}:due       ZSet  K → 1797307800123
```

[登记脚本](../storage/task/redis/scripts/enqueue.lua)接收任务标识、`DueAt.UnixMilli()` 和登记模式。首次登记时，`payload[K]` 的十进制整数文本与 `due` 的分值来自同一个参数。精度与 Dirty Index 一致，舍去亚毫秒部分。失败退避只改变下一次可领取的排期，不能用 `due` 或 `busy` 的分值还原原始时间。租约期间再次正常登记会更新载荷并设置 `pending`，Dirty 补漏不会覆盖已有值。

[领取脚本](../storage/task/redis/scripts/claim.lua)返回标识、毫秒文本、令牌和尝试次数。[Redis 后端](../storage/task/redis/backend.go)按标识恢复任务身份，再用 `time.UnixMilli(ms).UTC()` 还原到期时刻。不同地区按同一毫秒值判断到期，见[节点时间约定](design.md#node-time)。旧完整任务 JSON 及 RFC3339 时间文本均不再作为 Save 载荷读取。[通用任务 JSON 与 Dirty 成员](../storage/task/scalar_json.go)格式不变。新旧进程不能共用队列，见[切换和回退](adr/0001-fusion-storage.md#save-cutover)。

<a id="fusion-save-recovery"></a>
### Save 任务和载荷补漏

[领取脚本](../storage/task/redis/scripts/claim.lua)先回收过期租约，再按剩余领取额度选出当前桶的一页到期任务。脚本一次遍历，每条只读一次 `payload`。字段缺失时返回该任务键，保留其 `due` 分值和 `attempts`，不签发租约。同页其余任务照常领取。已完成的过期回收仍然生效。

缺载荷的任务占用本页候选名额。脚本不向后翻页补足数量，整页缺失时本桶本轮没有新租约，页外任务可能等到补漏后才被选中。常驻调度只剩一个空位时，本页就只有一个候选。此时若第一条缺失，本次会让出该桶，后续轮转有更多空位或补漏完成后才有机会领取其余任务。

索引式 Fusion 的 [Recovery](../storage/fusion/indexed.go) 在原有轮转中读取超期 Dirty 成员，用带类型的根身份、`save` 和首次应回写时间重建任务。载荷缺失时按 Dirty 的毫秒分值恢复首次应回写时间，后续登记排期仍由 Save 管理。[EnqueueMissing](../storage/task/redis/scripts/enqueue.lua) 在同一次 Save 脚本内按任务键处理。

| Save 现状 | 补漏结果 |
| --- | --- |
| 有 `due`，含失败退避 | `HSETNX` 只补缺失的载荷，保留排期和尝试次数 |
| 有 `busy`，可伴随 `pending` | 同样只补载荷，不续租、不抢占、不追加或改写后续排期 |
| 没有 `due`、`busy`，仅剩 `pending` 排期 | 返回含任务标识的错误，保留现场供核查 |
| 三项排期都没有 | 按首次应回写时间登记 `due`，载荷只在缺失时写入 |

实际领取以有序集合的分值为准，恢复的 `DueAt` 不覆盖退避或后续排期。正常发布仍会更新载荷，执行中再发布仍会登记 `pending`。补漏不覆盖已存在的损坏载荷，解码失败仍报错。缺少可用的 Dirty 成员时，补漏流程不会仅凭任务键推断记录。缺失的 GD 子键仍按[完整性规则](#fusion-fixed-subkeys)处理。

<a id="fusion-expired-dirty"></a>
### 索引式 Fusion 的过期异常回收

Dirty ZSet 按槽共享。不能给整个索引设置 TTL，也不能用首次排期代替最后一次热写时间。正常写入统一刷新主文档、全部子键和 `@v` 的 `dirtyTTL`，后续写入保留首次应回写时间。清洁缓存与脏数据的期限见[热数据生命周期](#fusion-cache-ttl)。

| 消费时观察到的状态 | 处理 |
| --- | --- |
| 正文完整，即使已逾期很久 | 正常回写最新修订 |
| 部分键缺失，或整组消失但距首次应回写时间不足一个 `dirtyTTL` | 保留 Dirty，报错退避。冷读仍禁止用旧 Mongo 补洞 |
| 整组消失，且当前时间已达到首次应回写时间加 `dirtyTTL` | 由 Save 消费者记录错误，再复查并移除该成员，按原租约结算。此分支不写 Mongo |
| 主键是 `@tx:deleted` | 继续[物理删除](#fusion-delete)，不得按过期任务清理 |

[读取脚本](../storage/redis/scripts/find_document.lua)核对主文档、所有声明的子键和修订号。冷加载只报告缺失。[回写处理器](../storage/fusion/handler.go)在取得 Mongo 版本查询结果后处理过期记录。[同槽脚本](../storage/redis/scripts/confirm_fusion.lua)再次核对记录锁、原 Dirty 排期和整组键不存在。失锁、换代或任意键重新出现时不移除成员。Save 端沿用 [Complete](../storage/task/redis/scripts/complete.lua) 保留并发产生的 `pending`。

按错误消息 `fusion dirty record expired before save` 检索，结合日志 `attrs` 中的 `taskType`、`taskID`、`shardKey`、`redisRoute`、`redisKey`、`firstDueAt`、`mongoExists` 对照备份和业务流水。日志在清理前写出，重试可能重复记录。它表明未确认的热数据已经丢失，不代表清理成功或已落盘。回收后只能从 Mongo 现存版本恢复，未曾落盘的记录可能不存在。无需新增扫描任务。无索引、无法解码的载荷及孤立的 `pending` 不适用此规则。

### 多实例消费

<a id="fusion-save-polling"></a>
### Save 分段轮询和并发回写

[Save 键布局](../storage/task/redis/backend.go)由任务标识、桶数和命名空间确定。分桶使用 FNV-1a，分槽复用 [Dirty Index 的反查表](../internal/redisslot/slot.go)。分槽只需本地查表，无需访问 Redis 拓扑。

```text
bucket = FNV-1a(任务标识) % bucketCount
slot   = floor(bucket × 16384 / bucketCount)
key    = <prefix>:<bucket>:{<Tag(slot)>}:<集合名>

同一角色样例
debug / test    64 桶 →  17 号桶 → Slot 4352 → txgame:task:17:{s16389}:due
release        512 桶 → 209 号桶 → Slot 6688 → txgame:task:209:{s44996}:due
```

桶号在标签外，即使多个桶共用一个槽，也有独立的队列键。所有发布、补漏、领取及结算进程须保持相同版本、前缀和桶数。升级和回退均按[空队列切换](adr/0001-fusion-storage.md#save-cutover)。

[Redis 队列](../storage/task/redis/backend.go)按幂等键分桶。每桶的 `due`、`payload`、`busy`、`token`、`attempts`、`pending` 使用相同 hash tag，领取、完成和重试各在桶内用 Lua 原子执行。常驻调度器按实例独立限制并发，多个实例通过 [NewPoller](../storage/task/redis/poll.go) 分摊检查范围。

```text
Save 共有 64 桶，假设游标从零开始
实例 A → 取区段 0～7  → 有两个空位 → 从当前桶最多领取两条 → 各自处理并结算
实例 B → 取区段 8～15 → 整段无任务 → 等待 pollInterval 后取下一段
实例 A → 先完成一条   → 用空出的一个位置继续领取，无须等待另一条
```

| 参数 | 常驻消费行为 |
| --- | --- |
| `concurrency` | 每个调度循环的执行及结算上限，框架默认 1，受 `batchSize` 限制。大于 1 时，后端、处理器和注入的时钟及随机数回调应支持并发 |
| `batchSize` | 单桶连续领取的累计上限，默认 100。每次只领取当前空位数与剩余额度的较小值。已发租约直接交给处理器，不在本地堆积 |
| `pollInterval` | 一段检查完仍无任务或领取报错后的等待时间，默认 1 秒。取得任务后有空位就继续。该值不控制每秒写入条数 |

超过 8 桶时，每段通过 `<prefix>:save:cursor` 的一次 `INCR` 取得区段序号，按总段数循环，每段最多 8 桶。末段可以更短。8 桶以内直接检查。每个队列前缀只用一个常驻计数器，不随记录数量增长。游标只用于发现，进程中途退出时未检查的桶可在后续轮转重新访问。租约归属仍由各桶内的令牌决定。

单实例完全空闲时，一轮至多 1 次游标操作和 8 次领取。按 1 秒间隔计算，64 桶轮转周期约 8 秒，512 桶约 64 秒，均另加 I/O。多个实例各自轮询，游标不保证独占区段或固定发现时限。

每次取得任务立即交付，满页可继续领取本桶，未满、达到配额或出错则轮转。单个慢任务只占一个执行位。处理失败按完成时刻计算退避。取消后停止继续领取，已启动工作退出前不释放依赖。取消或超时导致未结算的租约留待过期恢复。长时间执行仍可能失租，调用方不能假设只执行一次。

[Scheduler.RunOnce](../storage/fusion/scheduler.go) 保留手动单轮语义。它按传入时间调用 `ClaimDue` 跨桶领取至多 `batchSize` 条，顺序执行并汇总错误，不推进共享游标。未实现 [PollingBackend](../storage/task/types.go) 的后端在常驻模式下按空位调用 `ClaimDue`。

两种入口都允许同时返回有效租约和领取错误。`ClaimDue` 在缺载荷的当前页结束后停止跨桶，返回此前各桶及本页的有效租约，错误携带桶号和任务键。调度器先结算这些任务，再报告领取错误。单条结算失败不阻断其他任务。自定义消费者也要保留这一顺序。缺载荷仍占用候选名额，详见[补漏边界](#fusion-save-recovery)。

延迟任务 lease 使用 Redis 毫秒时间戳。配置零值表示采用框架默认值；显式值必须至少为 `1ms` 且使用整毫秒。
例如 `lease: 500us` 或 `lease: 1500ms500us` 会在服务启动校验时失败。若高级调用方直接构造 Redis task backend，
所有操作也会在 Redis I/O 前返回 `task/redis.ErrInvalidOptions`，避免租约到期时间被截断后提前由其他 worker 重领。

```go
leases, claimErr := backend.ClaimDue(ctx, now, limit)
var settleErr error
for _, lease := range leases {
	// 必须先处理并 Complete/Retry 每一份已取得的 lease，
	// 将结算错误追加到 settleErr 后继续下一条。
}
return errors.Join(claimErr, settleErr)
```

整体语义是 at-least-once：同一任务可能因为网络失败、进程重启或租约恢复被再次执行。因此 Mongo 回写必须是幂等的。
当前设计是“按记录键把 Redis 当前热文档 replace 到 Mongo”，重复执行只会覆盖同一条记录，不应产生额外业务副作用。

<a id="runtime-health-metrics"></a>
### 存储准入与服务发现指标

[进程注册表](../metrics/health.go)只读取本地状态，不触发探测。存储闸门按后端聚合同一进程中已登记的实例，每个实例只注销自己的读数。该后端没有来源时序列缺失，不能解释为健康。Discovery 仍读取进程级 Watch。各项独立采集，已开始的抓取可能包含随后注销的来源。

| 指标 | 支持的判断 |
| --- | --- |
| `tx_storage_admission_blocked{backend="redis"}`、`backend="mongo"` | 同一后端任一实例阻断即为 1，所有已登记实例都未阻断才为 0。独立 Save 另看发布、领取和结算。闸门状态不能代替外部服务可用性监测 |
| `tx_discovery_snapshot_ready` | 1 表示当前 Watch 已发布有效目录，空目录也可有效。中断后立即置 0，重建期间不沿用首次就绪状态 |
| `tx_discovery_watch_errors_total` | 本次运行期间每次 Watch 异常退出或重建失败计一次，不含停服取消。两次抓取之间已恢复的短暂中断也能留下计数 |

[服务发现](../modules/discovery/runtime.go)每次异常结束记录 Warn。中断后只有当前轮次成功发布有效目录才记录一次恢复，重试计时器、重复快照或旧轮次迟到的结果都不触发恢复。

<a id="fusion-save-metrics"></a>
### Fusion Save 与 Dirty 指标

每个[索引式 Fusion](#fusion-indexed) 运行时启动调度器后，向[进程注册表](../metrics/fusion.go)登记本实例的 [SaveStats](../storage/task/save_stats.go)。沿用 `metrics.Handler()` 和已有的 `/metrics`。只要有一个来源，`tx_fusion_source_available` 就为 1，含该指标共 21 个指标族、33 条序列。多实例不增加标签或序列。来源可用只表示已登记，判断轮询是否推进还需结合最近成功时间和执行位。

下表名称统一省略 `tx_fusion_`。`_total` 按进程累计。部分实例退出时保留其注销前的累计值，避免计数回退。其他读数只汇总当前登记的来源。最后一个来源退出后清空累计，仅输出 `tx_fusion_source_available 0`。抓取逐项读取本地原子值，不能据此还原同一时刻的队列快照，也不保证退出前的最后一次变化已被抓取。

| 名称 | 读数含义 |
| --- | --- |
| `save_publish_pending` | 各分发器本地去重后的提示数之和，含正在发布的提示。每个分发器上限 4096，进程合计可超过该值。发布成功只移除对应代次 |
| `save_publish_deferred_total`、`save_publish_errors_total` | 分别计满额或停止接收时拒收的提示，以及调用发布队列返回错误的次数。关闭时清空的剩余提示另见排水日志 |
| `save_publish_expired_total` | 已接纳但因本地窗口或重投到期限制退出的提示数，按实际移除计。包含受同批失败阻塞而未能首投的提示，不能据此推断 Save 缺失数或数据损失 |
| `save_claimed_total`、`save_poll_errors_total` | 有效租约数与出错轮次。同一轮可同时增长，例如缺载荷的同页仍有健康任务 |
| `save_handler_errors_total` | 每次处理任务返回错误计一次，包含重试和回写预算超时。正常修订续排和随外层取消退出不计。后续退避结算即使失败也不撤回本次计数 |
| `save_conflicts_total{reason}` | 索引式运行时对锁等待超时记 `lock_timeout`，Mongo 条件写版本冲突记 `version`。已计入处理失败总数，均不触发本实例的后端阻断 |
| `save_poll_last_success_timestamp_seconds`、`save_inflight` | 各实例最近一次无错误轮询完成时间取最早的 Unix 秒，含空轮询。任一实例尚未成功时为 0。执行中数量按实例求和，覆盖 Handler 到结算返回，单个调度器执行位全忙时暂停领取 |
| `save_missing_payload_total` | 领取时发现的缺载荷条次。同一条可重复出现，不推进其排期或尝试次数 |
| `save_confirm_total{result}` | 普通 Mongo 条件写成功后，Redis 确认清脏为 `confirmed`，修订已变为 `revision_changed`。确认报错、空任务、删除和超期回收均不计 |
| `save_settlements_total{result}` | `complete` 完成当前租约，仍可能有后续排期。失败退避登记成功为 `retry`。两种操作遇到旧令牌均记 `lease_lost`，其他结算失败记 `error`。旧令牌 Complete 仍幂等返回 |
| `save_settlement_errors_total{stage}` | 调度器观察到的普通完成、修订续排和退避登记错误，分别为 `complete`、`followup`、`retry`，排除失租与停服取消。`save_settlements_total` 保留后端实际结果，两者不能相加 |
| `dirty_pages_total{result}`、`dirty_slots_completed_total` | 区段游标失败或读页失败为 `error`，正常读页为 `ok`。无错误读到末页计一次槽访问，含空槽，不做跨进程去重。补漏发布失败单独计 |
| `dirty_candidates_total{age}` | 以读页时间减 Dirty 首次应回写时间，满 20 分钟且不足 24 小时为 `20m_to_24h`，满 24 小时为 `ge_24h`。有效候选按发现次数计，含同页局部错误及尚未尝试补漏的候选 |
| `dirty_repair_total{result}` | 复用 [Lua](../storage/task/redis/scripts/enqueue.lua) 已有的排期检查和 HSETNX 返回值。新增排期为 `scheduled`，仅补载荷为 `payload_restored`，原状态完整为 `unchanged`，孤立 pending 或调用失败为 `error` |
| `dirty_expired_total` | Save 消费时发现整组热键已失且超期，在清理前随损失日志记一次。清理失败再遇到时会重复统计 |
| `dirty_last_expired_timestamp_seconds` | 当前已登记实例最近发现上述事件的 Unix 秒取最大值，均未发现时为 0。记录消费端发现时刻，与原排期 `firstDueAt`、回收结果和抓取时刻分开 |

排查时先看来源与轮询，再对照确认、结算和补漏。下面的窗口仅作查询示例，跨进程聚合前要限定同一环境和集群。同一进程内的多个调度器共用指标序列，无法据此定位具体的服务实例。

```promql
sum by (instance, result) (increase(tx_fusion_save_settlements_total[5m]))
sum by (instance, stage) (increase(tx_fusion_save_settlement_errors_total[5m]))
sum by (instance, reason) (increase(tx_fusion_save_conflicts_total[5m]))
sum by (instance, result) (increase(tx_fusion_dirty_repair_total[1h]))
sum by (instance, age) (increase(tx_fusion_dirty_candidates_total[1h]))
```

发布者和消费者可以分属不同进程。一条记录可能多次被发现、领取或写回。确认成功后仍可能失租，完成租约也可能只处理了空任务。不要用领取减完成推算积压，或用候选年龄推算剩余 TTL。切换版本仍须按[排空流程](adr/0001-fusion-storage.md#save-cutover)核对全局数据。

调度器可能先于首次抓取发现过期。首次计数已经为正且随后不变时，单靠增量无法发现该事件。用最近发现时间判断时效，按 `fusion dirty record expired before save` 检索各次发现的原日志。两项读数均随进程重启重置，进程在抓取前退出时只能依靠独立留存的日志。告警窗口、日志采集和通知归部署侧，见 [txgame 示例](../../txgame/monitoring/README.md#fusion-dirty-expired)。

<a id="fusion-save-inspect"></a>
### Save 队列只读排查

[Backend.InspectQueue](../storage/task/redis/inspect.go) 供独立工具按需读取当前队列。和写入方使用相同的 Redis、数据库、前缀与桶数。不要在业务请求或每个进程的指标抓取回调中调用。

```go
snapshot, err := backend.InspectQueue(ctx, time.Now())
if err != nil {
    return err // 任一桶出错都不能使用部分结果
}
fmt.Println(snapshot.Pending, snapshot.Overdue, snapshot.OldestOverdue, snapshot.OldestBucket)
```

每桶对 `due` 做一次只读 Lua 查询。用 `ZCARD` 取等待总量，`ZCOUNT` 取分值不晚于统一截止时间的到期量，有到期任务才用 `ZRANGE 0 0 WITHSCORES` 取最早排期。脚本只返回汇总值。桶内一次读取，跨桶按顺序访问，业务并发更新时不提供全局瞬时一致性。

| 字段 | 口径 |
| --- | --- |
| `Buckets`、`Pending` | 配置的逻辑桶数、所有 `due` 成员数。含未来排期和已退避的任务，不计 `busy` 及 `:pending` |
| `Overdue` | 其中到期未被领取的成员数，含缺载荷的排期。恰好到期也计入 |
| `OldestOverdue`、`OldestBucket` | 到期成员中最大超时时长和对应桶号。无到期成员为零时长、-1。并列取最小桶号 |

本次排期受[重试](../storage/task/redis/scripts/retry.lua)和过期租约回收影响。不能从排期推断首次应回写时间、剩余 TTL 或是否已安全排空。检查长期未落库风险还要结合 [Dirty 观测](#fusion-save-metrics) 和实际存储读回。命令与可选 Prometheus 端点见 [txgame 操作说明](../../txgame/monitoring/README.md#fusion-save)。

### 读取和回填

默认读取顺序：

1. 先读 Redis。
2. Redis 命中，直接返回。
3. Redis 未命中，获取记录级 Redis 锁。
4. 锁内再次读 Redis。
5. 第二次 Redis 命中，直接返回。
6. 第二次 Redis 仍未命中，读 Mongo 完整文档。
7. Lua 原子检查主热文档仍不存在，再回填完整文档并设置 TTL。
8. 若并发热写已经创建主文档，丢弃 Mongo 候选并重新读取 Redis。
9. 按请求字段返回给调用方。

代码示例：

```go
role, exists, err := data.LoadGDRole(ctx, fusionStore, data.GDRoleRecordKey(470001))
```

部分字段读取：

```go
role, exists, err := data.LoadGDRoleFields(ctx, fusionStore, data.GDRoleRecordKey(470001), "Name", "Power")
```

即使只请求 `Name` 和 `Power`，Redis miss 后默认也会从 Mongo 读取完整文档并回填 Redis。这样 Redis 继续承担热数据缓存职责。

这个锁用于合并重复回源。例如两个只读查询同时读取 `role:{1001}` 未命中；第一个查询先拿到锁、从 Mongo 读取并回填 Redis；第二个查询随后拿到锁时会先二次读取 Redis，发现已经有热数据，于是不再读取 Mongo。最终正确性由 Redis 条件回填 Lua 保证：无论调用来自正常回源、恢复工具还是高级存储入口，旧 Mongo 候选都不能覆盖已经存在的 Redis 当前值。

如果明确是低频只读，不希望回填 Redis，可以使用 runtime option：

```go
doc, exists, err := fusionStore.LoadDocumentWithOptions(
	ctx,
	data.GDRoleTypeSpec(),
	data.GDRoleRecordKey(470001),
	fusion.LoadOptions{SkipRedisBackfill: true},
	"Name",
)
```

Redis 未命中时按请求字段读取 Mongo，跳过热文档回填。索引模式仍需在记录锁内复查 Redis 与 Dirty。

## 有状态 Mongo 直接写回

WriteBackManager 合并内存变更，定时调用 Mongo Writer；成功后清除脏状态，失败保留并在后续 Flush 重试。
业务响应表示内存事务执行成功，不表示已持久化。异常退出可能丢失最后一次成功写回之后的内存变化；优雅关闭必须等待最终写回。

Mongo 普通更新使用文档级乐观锁：在根对象锁内先读取 `_tx_version`，再生成当前 GD 字段增量，按基线条件更新并原子推进版本，使用 `majority + j:true` 确认。失败保留变更，后续 Flush 重新读取版本与当前变更，不给旧快照换版本重发。

GD 不需要基础设施字段或逐类型绑定；Mongo 不记录世界槽位、实例身份等部署信息。每次后台写回增加一次版本读取，Redis/Fusion 热写不受影响。路由归属与排水负责约束业务执行者，文档版本不能代替集群归属校验。

该机制不提供跨文档事务或跨服务消息必达。可靠业务消息的消费确认与持久化衔接由后续独立设计负责。

<a id="fusion-cache-ttl"></a>
## TTL 与删除

`delaySaveTime` 表示 Redis 热数据变更后，经过多久触发一次 Mongo 回写。Fusion 延迟保存队列使用这个时间。

`delayDelTime` 表示 Redis 热数据的目标保留时间，但纯净缓存和脏热数据使用不同的安全边界：

- Redis-only 数据使用类型配置的 `delayDelTime`。Fusion 从 Mongo 回源得到、尚未承载业务变更的纯净缓存优先使用正数 `delayDelTime`；未配置或配置为 `-1` 时改用 `dirtyTTL`。
- Fusion 业务写入后的脏热数据先使用 `dirtyTTL`；Mongo 确认回写后，才按 revision 条件把 TTL 收敛为 `delayDelTime`。

类型未配置正数 `delayDelTime` 时不执行 TTL 收敛，热数据继续保留本次写入设置的 `dirtyTTL` 并最终自然过期。该规则使历史上使用 `delayDelTime:"-1"` 表达长生命周期的 Fusion 类型也拥有项目级兜底，不会永久占用 Redis。

Fusion 策略会把业务写入携带的 `ApplyOptions.TTL` 收敛为 `runtime.cmods.fusionStorage.dirtyTTL`；高级调用方不能用显式 TTL 缩短可靠回写窗口。`dirtyTTL` 默认 30 天，配置期要求它严格大于所有 Fusion 类型的 `delaySaveTime` 和 `delayDelTime`。Mongo 回源并回填 Redis 时，缺少正数 `delayDelTime` 的类型也使用 `dirtyTTL`，避免纯净缓存永久占用内存。

`delayDelTime` 不代表 Mongo 删除延迟，也不会触发 Mongo 删除。该参数只控制 Redis 热数据生命周期；显式物理删除由下文的删除入口执行。

常见配置：

```go
// @storage:`mode:"fusion" delaySaveTime:"600" delayDelTime:"86400"`
```

含义：

| 字段 | 含义 |
| --- | --- |
| `delaySaveTime:"600"` | Redis 热数据变更后，约 10 分钟触发一次 Mongo 回写。 |
| `delayDelTime:"86400"` | 纯净回源缓存使用 24 小时 TTL；Fusion 脏热数据确认写入 Mongo 后也收敛为 24 小时 TTL。 |

索引模式下，连续修改会刷新热键的 `dirtyTTL`，不会不断推迟首次回写。成功回写后按 `delayDelTime` 收敛热键期限，到期后下次加载再从 Mongo 回填。故障超过 `dirtyTTL` 时未落盘的数据可能自然过期。应在期限耗尽前告警，超期处置见[过期异常回收](#fusion-expired-dirty)。

Redis 热数据还维护一个生命周期版本键 `<mainKey>@v`，例如 `role:{1001}@v`。这个键不是业务字段，也不会写入 Mongo；它用于 Mongo 回写后的 TTL 收敛并发保护。每次热写都会递增它，并与 main/subKey 使用相同 TTL。运行时的带版本 TTL 原语会在 Lua 中先比对 `@v`，只有版本一致才同时设置 main/subKey/version key 的 TTL；如果版本已变化，说明热数据发生过新写入，handler 跳过本次收敛并重新排一条保存任务。所有附属 key 都从 mainKey 派生：

| Redis key | 示例 | 用途 |
| --- | --- | --- |
| mainKey | `role:{1001}` | Redis 主文档。 |
| subKey | `role:{1001}:items` | 字段级 `redis:"subKey:items"` 拆出的子文档。 |
| version | `role:{1001}@v` | Redis 热数据生命周期版本。 |
| lock | `role:{1001}@lock` | 冷加载回填、条件创建、延迟回写和物理删除共用的记录锁。 |

这些 key 共享 `{1001}` 这个 hash tag；当 `routeBy != idField` 时也会共享 routeBy 生成的 hash tag，例如 `arena_record:{470001}:90001`、`arena_record:{470001}:90001@v` 和 `arena_record:{470001}:90001@lock`。

业务优先在 Procedure 内使用状态字段逻辑删除。现有缓存装配可用 `db.Remove(ctx, role)` 在事务内登记删除，独立对象可在事务外直接删除。未声明事务域的生成方法仍由调用方传入 `DeleteApplier`。具体约束见[实体访问](runtime-access.md#统一-gd-实体访问)。

<a id="fusion-delete"></a>
#### 索引模式按 ID 物理删除（ST5）

对声明 [Fusion 事务域](../../txgen/docs/reference.md#fusion-domain)的根，使用当前宿主提供的维护入口。隔离并备份目标记录，停止相关请求、缓存写者、回源及在途回写后，才允许在 Procedure 外调用。仅有记录锁无法证明此前的 Mongo 请求已结束。

```go
// 示例对应 txgen 的受管根输入，当前 txgame 仍用原装配。
err := data.DeleteGDBagRecordByID(ctx, bagID, roleID)
```

1. [删除入口](../storage/fusion/delete.go)按完整键取得原记录锁。在[同槽脚本](../storage/redis/scripts/delete_fusion.lua)内核对令牌和索引，再写入无 TTL 的 `@tx:deleted` 与 Dirty 成员，移除子键和修订。无需解码旧正文。只有主键能够表达删除意图，子键中的同名标记视为数据损坏。普通读取、投影、批读和带修订的业务 Find 均视为不存在，旧写入、回填及重建不能覆盖标记。
2. 同步删除 Mongo。确认已删或本就不存在后，再核对锁令牌、标记及 Dirty 成员，同时清理 Redis。成功不另发任务。调用期限与取锁前起算的固定租期共同限制删除和收尾，期限无法撤销已经发出的写入。
3. 标记已确认但未完成时返回错误并尝试发布 Save 提示。进程退出或漏发由 Dirty 补漏。后台按当前状态决定删除、普通回写或跳过。任务只携带身份，无法凭旧任务重删新根。仅删除分支允许在 Mongo 版本损坏时按键修复。
4. 脚本应答丢失返回 `storage.ErrCommitUnknown`，保持隔离并检查两端及在途操作，禁止直接重发删除。最终清理可能已经执行。首次 Mongo 插入失锁或结果不明时，核对[首次插入日志](#fusion-failure-logs)中的类型、记录键、修订、失败阶段、尝试次数及相应实例，再对照备份处理。异常进程退出可能没有日志。详见 [ADR 0001](adr/0001-fusion-storage.md#deletion)及[迟到插入反例](../tests/fusion_delete_indexed_test.go)。

集合元素删除属于普通文档变更。以 Procedure 内取得的受管角色为例，删除物品只需通过 Store 标脏。

```go
role.Store().ItemsStore().Delete(1001)
```

这只删除 `GDRole.Items[1001]`。txgame 的根 Procedure 将角色变更与 Dirty 同步提交到数据 Redis，Mongo 由 Fusion 后台回写。

## 测试

```bash
env GOCACHE=/private/tmp/tx-go-build GOTMPDIR=/private/tmp /Users/a47/sdk/go1.26.5/bin/go test ./... -count=1
```

真实 Redis/Mongo 回归统一由 tx 承接，使用固定存储 SPI 变更源，不依赖生成器或示例工程的生成类型：

- `tests/storage_backend_integration_test.go`：TTL、并发回填、延迟落库及发布失败恢复。
- `tests/storage_document_contract_integration_test.go`：特殊 Map Key、数组元素增量、嵌套集合清空、子键替换、TTL 与批量投影。
- `tests/storage_fusion_writeback_integration_test.go`：事务回滚保留已提交状态、写回失败保留待写状态、恢复后经 Fusion 落库。

```bash
TX_REDIS_ENDPOINT=127.0.0.1:6379 TX_MONGO_URI=mongodb://127.0.0.1:27017 \
go test ./tests -run 'Test(RedisVersionKey|RedisConditionalTTL|RedisCollectionElementSet|RedisNestedSet|FusionDelayedSaveRequeues|FusionDispatcherRecoversRedis|FusionConcurrentRedisMiss|FusionBackfillDoesNotOverwrite|FusionBatchRedisMiss|FusionConcurrentBatchBackfill|StorageBackendDocumentContracts|FusionProcedureRollbackPreservesPendingAcrossFlushFailure)' -race -count=1
```

未设置对应变量时跳过；显式指定后依赖不可达会失败。仅使用 Redis `tx:test:storage:*`、本轮 `tx:test:fusion-*` 任务键及 Mongo `tx_storage_integration.storage_integration` 中本轮记录，结束时清理本轮数据，不清空共享库。

## 排查清单

### 读取不到数据

- 确认当前操作上下文携带本实例的 Provider，且该服务直接声明了对应 CMod；默认 Find/Snapshot 必须使用有效 Provider，不提供全局 Reader 回退。独立工具的显式 Load 可以直接传入 Reader，不参与共享缓存。
- 确认 `@storage.mode` 与所属服务已装配的 reader 匹配；Fusion 类型默认读 Fusion reader，Redis 类型默认读 Redis reader，Mongo 类型默认读 Mongo reader。
- 确认 `idField` 和 `routeBy` 使用 Go 字段名，例如 `RoleId`，不是 `roleId`、`_id` 或 msgpack 名。
- 如果 `routeBy != idField`，确认调用的是带 route 字段参数的 helper，或手动构造了带 `ShardKey` 的 `RecordKey`。
- Fusion 从 Mongo 回填 Redis 时优先使用正数 `delayDelTime`；未配置或配置为 `-1` 时使用 `dirtyTTL`，不会生成永久 key。
- 部分读取传入的是 Go 字段名或生成常量，例如 `data.GDRoleFieldName`，不是 JSON/BSON/Msgpack 字段名。

### Redis 中没有热数据

- Redis mode 或 Fusion mode 写入后才会产生 Redis 热数据；Mongo-only 类型不会写 Redis。
- Fusion 读取 Mongo 后默认会回填 Redis，但 `LoadOptions.SkipRedisBackfill` 会关闭回填。
- 检查 Redis 元数据的 routeType 是否能在 yml 存储名称映射中找到 endpoint。
- 检查 `RecordKey.ShardKey` 是否正确；`routeBy != idField` 时缺少 ShardKey 会导致路由或 hash tag 不符合预期。
- 如果只是 Mongo 回源后的纯净缓存，检查 `delayDelTime`，Redis key 可能已经按 TTL 过期。
- 如果已经发生 Fusion 业务写入，对应 main/subKey/`@v` 应带有 `dirtyTTL`；提前缺失通常表示安全窗口耗尽、人工删除、错误淘汰或路由变化，应核对任务、记录锁、修订及 Dirty 状态。索引模式出现 [`txredis.ErrOrphanedRecord`](#fusion-fixed-subkeys) 时先隔离记录并对账。

### Mongo 没有立即更新

- Fusion 写入路径先同步写 Redis，再通过延迟任务回写 Mongo；这不是立即写 Mongo。
- `delaySaveTime` 决定保存任务到期时间，同一条记录在延迟窗口内多次修改会合并为读取 Redis 当前热文档后 replace Mongo。
- 确认 Redis delayed task backend 和 Scheduler 已在服务中启动。
- 确认 Scheduler 日志没有持续 claim、retry、complete 错误。
- `missing payload` 可与本轮成功回写同时出现。按错误中的桶号和任务键核对 Save 排期、数据端 Dirty 成员及[补漏进度](#fusion-save-recovery)。持续领不到任务时检查页首缺载荷的任务是否占满领取额度。孤立的 `pending`、无法解码的载荷或残缺的热文档需隔离核查，不要直接清脏。整组已消失时另查[过期异常日志](#fusion-expired-dirty)。
- 如果业务绕过 Fusion 直接删 Mongo，而 Redis 热数据和延迟保存任务还在，后续回写可能重新写入 Mongo。

### 更新没有字段变化

- 直接字段赋值不会标脏，例如 `role.Name = "bob"` 只改内存，不会进入 Store 变更状态。
- 使用生成代理方法：`role.SetName("bob")`、`role.SetItems(...)`、`role.TouchItems()`。
- 如果已经通过集合 wrapper 生成了 key/index 级变更，再调用 `TouchItems()` 或 `AllTouch()` 时，顶层变更会覆盖并清理更细的路径记录。
- 保存成功后如果继续复用对象，调用 `ClearChanges()` 或 Store 的 `AllUnTouch()` 清掉本轮 Store 变更状态。

### 批量读取报 Redis cross-slot

- 默认批量读取面向单节点或云 Redis 代理 endpoint，直接使用原生 `MGET`。
- 本地原生 Redis Cluster 或直连 cluster 节点调试时，使用 `redis.LoadOptions{ClusterSafe: true}`。
- 不要把跨记录批量读取包进 Lua；Lua 脚本的 `KEYS` 必须在同一个 slot，云代理也不能可靠拆分自定义脚本。


### JetStream 可靠 Actor 任务

<a id="task-cmods"></a>

#### 项目模组接入

项目在自己的[模组清单](../../txgame/server/internal/projectcmod/project.go)中登记 [`taskqueue.Catalog()`](../modules/taskqueue/catalog.go)，包路径为 `github.com/ngnl47/tx/modules/taskqueue`。任务消息和发布接口在 [`github.com/ngnl47/tx/modules/tasks`](../modules/tasks/tasks.go)。`Build` 只列服务，登记定义不会打开连接。

```go
func Project() server.Project {
    return server.Project{CMods: taskqueue.Catalog()}
}
```

服务在 `Spec.Defaults` 提供 `taskqueue.StreamOptions`。仅提供参数不会启用 `task-stream` 或授予访问权。发布和消费都依赖它，同一实例共用一条连接，不同实例各自建连。服务无法直接取得连接或 Worker。

| 用途 | `Spec.Requires` 中的声明 | `s.CMods` 中的字段 |
| --- | --- | --- |
| 仅发布 | `cmod.Require("task-publisher")` | `Publisher tasks.Publisher` |
| 仅消费 | `taskqueue.ConsumerOptions{…}` | 无需字段，直接绑定实例方法 |
| 同时发布和消费 | 同时列出以上两项 | `Publisher tasks.Publisher` |

下例只展示消费接线，实际业务使用的其他能力仍须直接声明。`ConsumerOptions.Timeout` 使用 Go 时长字符串（如 `"30s"`）。选中消费模组后，工厂在预检期间将它解析为正的 `time.Duration`，供普通消费和补漏使用。仅发布的服务无需解析消费参数。

```go
func Registration(cfg Config) server.ServiceRegistration {
    s := &Service{}
    return server.ServiceRegistration{
        Spec: server.ServiceSpec{
            Name: "game",
            Defaults: []cmod.Requirement{
                taskqueue.StreamOptions{URL: cfg.URL, Stream: cfg.Stream, Subject: cfg.Subject},
            },
            Requires: []cmod.Requirement{
                taskqueue.ConsumerOptions{
                    Consumer: cfg.Consumer, DeadLetter: cfg.DeadLetter,
                    RecoveryStream: cfg.RecoveryStream, RecoveryConsumer: cfg.RecoveryConsumer,
                    Timeout: cfg.Timeout, Handle: s.handleTask,
                },
            },
        },
        Instance: s,
    }
}
```

#### txgame 的发布与消费

[`task-demo`](../../txgame/server/examples/task-demo/main.go) 只声明发布能力，无需清空配置中的消费者名。业务将编码后的请求交给发布接口。

```go
err := s.CMods.Publisher.Publish(ctx, tasks.Message{
    UID: roleID, Name: "role.Role.StorageProbe", Payload: payload,
})
```

[Game](../../txgame/server/services/game/registration.go) 未配置 `runtime.cmods.taskQueue` 时不启用任务模组。有配置时按[项目参数](../../txgame/server/internal/projectcmod/tasks.go)选择，`consumer` 留空只启用发布，指定消费者则只启用消费。Game 目前没有发布调用，因此即使启用了发布模组也无需声明 `Publisher` 字段。消费入口直接绑定 [`s.handleTask`](../../txgame/server/services/game/tasks.go)，按 UID 定位 Role，等待生成的 Actor Call 返回。项目自己解释 YAML，宿主不识别任务配置或业务方法。

队列不给回调附加服务授权。Actor 接收入口自行绑定目标 Provider。若回调本身需要操作 GD，服务在 `Init` 取得 `server.ServiceContext(ctx).Runtime()`，在回调中用 `ctx = txruntime.Bind(ctx, s.provider)` 绑定本实例 Provider。保留任务独立期限，不保存启动上下文。参见[发布与消费服务](../tests/assembly_tasks_test.go)。

#### 确认、排水与补漏

`Publish` 返回 nil 表示 JetStream 已确认持久发布，业务可能尚未开始执行。发布超时后结果可能未知，不能盲目重发。消费期限内 `Handle` 返回 nil 后尝试 ACK，返回 `tasks.ErrRejected` 时先持久转存死信再尝试 ACK。普通错误、超时和转存失败均不确认。ACK 不能证明业务成功或 Fusion 已最终写入 MongoDB。

资源须预先部署。源流使用 FileStorage/WorkQueuePolicy 并匹配投递主题。消费需要已有 durable、显式 ACK 和覆盖投递主题的过滤规则。死信主题匹配另一条 FileStorage/LimitsPolicy 流。框架不自动创建、扩容、修改或删除这些共享资源。部署侧配置 AckWait、MaxAckPending、保留时间、磁盘与消息上限和满额策略。选择 `task-consumer` 时必须提供 Consumer、Handle、DeadLetter 和正数 Timeout。

[消费模组](../modules/taskqueue/source.go)先用 JetStream 的 `Messages` 打开订阅，公布成功后依次启动补漏与普通消费循环。第一次调用 `Next` 才拉取。排水先关服务外部准入，通知普通消费和补漏停领。等消费循环与本地 Handler 都结束后才关闭 Actor 的执行入口。处理超时后不依据迟到结果确认，排水等待超时保留依赖并允许重试 Stop。排水成功只说明本地工作结束，未成功确认的任务仍由 JetStream 按策略处理。远端业务可能仍在运行。

当前已有框架及 txgame 正式入口的真实集成验证；示例默认不启用。MaxDeliver 通知捕获与残留恢复已接线；满额边界已有真实验证；生产物理故障域、磁盘同步策略与容量验收、业务死信补偿尚未完成，不作为完整生产可靠任务方案验收。


任务消费者设置有限 `MaxDeliver` 时，必须配置 RecoveryStream/RecoveryConsumer。部署侧提前创建专用 FileStorage/WorkQueuePolicy 通知流，只订阅 `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<源流名>.<源消费者名>`；其恢复 durable 使用显式 ACK，不能设置有限 MaxDeliver。这样恢复处理器离线时通知仍会保存，实例启动后再续领。若源消费者无限重投，可不配置恢复流；保留的通知不能跨同名资源的删除重建直接套用。

恢复顺序是按通知的 stream_seq 读取原任务 → 持久转存死信 → 删除源残留 → 确认通知。错误保留通知重试，响应丢失可能产生重复死信，不建立成功完成表。旧资源代次通知或源已不存在时记录 error 并结束通知，后者可能是之前已清理，也可能是保留策略清除了数据，不能据此断言任务成功。源流/消费者/通知流需要变更或重建时，应先停止消费并处置积压，时间戳核验不替代跨资源事务。

通知捕获依赖通知流当时可写。已验证处理器离线与恢复，不代表通知流磁盘满、保留上限淘汰或 Broker 故障时仍无缺口；部署应为通知与源消息留出足够保留空间并监控积压。

资源配置起点、满额处理与死信处置边界见 [JetStream 任务部署说明](deployment/jetstream-tasks.md)。源流和死信流满额可显式失败并保留原数据；通知流满额已实测存在捕获缺口，不能将恢复处理器上线等同于补回所有耗尽通知。

无通知残留可使用部署说明中的 NATS 原生 INFO / STREAM.MSG.GET 只读核对，不需要新的 tx 管理接口。消费者 pending/ack_pending/redelivered 均为零也不证明源流为空；按序号读取不会领取任务或发送 ACK，但也无法单凭原记录判定业务是否执行。

隔离 Broker 的 `sync_interval=always` / FileStorage / R1 强制终止与重启恢复已验证，复现入口见部署说明；不代表宿主掉电、多副本容灾或生产同步策略已验收。

R3 隔离测试进一步覆盖单节点故障期间的新发布和耗尽恢复、失去多数派时不能成功确认、故障节点重返后的副本追平。该证据来自同机三容器，不替代跨宿主容灾或生产负载验收。

当前正式功能验收由 txgame/txclient 的普通包入口承担；后续吞吐与客户端负载需在 txbot 建设完成后单独授权。tx 保留传输小型基准、任务恢复和存储一致性测试，不维护阶段性任务档位采样入口。

### Actor 身份与可靠任务升级边界

原生 Actor 使用整数 UID、Kind 和服务名；生成 Client/Route 登记负责投递与响应。内部 Call 的完成关联见 `modules/actor/call`，不再使用旧 Delivery/Result 封套或字符串身份编码。

可靠任务使用 `tasks.Message{UID, Name, Payload}`。不支持与旧 Actor 信封混用；升级前须停止旧发布并完成旧任务处置（含待重试项），有存量时单独安排离线迁移，不能仅滚动换程序。队列只调用应用 Handler，成功返回后 ACK；不再推导会话来源。

### 接入业务边界

Login 的 HTTP 协议、渠道认证、选服、建角策略和票据签发由项目完整维护。tx 不提供固定业务字段的 Login SPI。
Gate 通过项目 AccountAccess/IdentityResolver 完成账号验票和原 SID 恢复，角色资格在应用选角与 Role actor 准备流程校验。普通业务帧由 原生 Route 和 UID 绑定分派；业务实体、操作者与参数通过生成接口及业务请求表达，不恢复旧 Actor 信封或逐帧 Claims 转发器。可靠任务通过 UID、业务名称和 Payload 确定入口，不推导玩家会话。

当前 N2 构建不提供旧封套兼容入口，服务端和生成客户端协调升级。

### Mongo 版本条件替换

`Mongo server.MongoStorage` 字段提供 `ReadDocumentVersion` 和 `ReplaceDocumentAtVersion`。先读取版本，再读取完整文档，最后以原版本条件替换。明确的 `mongo.ErrVersionConflict` 表示需要重新读取并重新判断业务条件，不能直接拿新版本覆盖旧快照。两个方法沿用存储路由与健康准入。

该能力不提供多文档事务，也不定义账号、建角、服务器目录或合服规则；这些规则由项目维护。网络错误不能证明条件写未提交，调用方应从持久化状态恢复，而不是盲目重试业务操作。

服务上下文的统一 Actor、Reader、Writer、Procedure 和业务 Redis 入口见 [运行时访问](runtime-access.md)。CMod 由服务显式声明，框架不从 GD 注解推导。

服务可实现 `server.ServiceFlusher` 的 `Flush(ctx)`，在 Actor 和后台任务排空后、CMod 排水前完成独占数据最终保存。失败保留依赖，阻止正常 Stop 成功。成功阶段不重复执行。详见 [服务持久化收尾](runtime-access.md#服务持久化收尾)。


### 共享 GD 访问边界

开启生成期 EntityCache 的持久根必须声明 `@transaction`。完整 `data.FindGD*(ctx, ...)` 仅接受有效 Procedure；普通只读使用 `data.SnapshotGD*(ctx, 完整主键...)`，在记录锁内复制当前内存数据。共享对象的创建、删除和修改通过 Procedure/WriteBack 提交，快照不能用来保存或删除原对象。未声明 `domain` 且关闭缓存或标记 `@noEntityCache` 的独占类型保留直接存取。[同步 Fusion 根](#fusion-procedure)在关闭缓存时仍受管。详见 [GD 实体访问](runtime-access.md#统一-gd-实体访问)。

### Actor 归属与显式回收

Locator 保存实体归属。应用通过 `modules/actor/lifecycle.Entities` 按需激活 Actor，由本代句柄请求停止。Role Actor 驻留至 ActorRuntime 关闭，Room Actor 由对局结束回调请求停止。业务实例生命周期仍由应用管理。参见[归属](actor-placement.md)与[生命周期](service-actor-lifecycle.md)。
