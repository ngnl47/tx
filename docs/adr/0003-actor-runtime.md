# ADR 0003 · Actor 运行时内核与实例生命周期

2026-12-18 · **[A4-F](../IMPLEMENTATION_PLAN.md#actor-a4-f) 已完成四仓本机联合验收。** [原实施顺序](../IMPLEMENTATION_PLAN.md#actor-runtime)和第 5、6 节保留当时的替换条件与证据。现行接入见 [Actor 生命周期](../service-actor-lifecycle.md)、[实体归属](../actor-placement.md)和[生成契约](../../../txgen/docs/due-native-declarations.md)。

[GD3-C2](../IMPLEMENTATION_PLAN.md#gd3-c2) 更新了传输接线。本文中的 Mesh Call 在当前生成代码中通过实例业务 Unary 调用，沿用下述激活、邮箱与完成契约。

[GD4-D4](../IMPLEMENTATION_PLAN.md#gd4-d4) 更新了单向入口。下文共享 Router 的准入职责由[静态直入或有序 Router](../design.md#oneway-messaging)承接，生成入口与手写 `GateRoute` 共用来源、拒绝与清队语义。

[GD5-D3b](../IMPLEMENTATION_PLAN.md#gd5-d3b) 将本地执行独立装配为 [ActorRuntime](../api-reference.md#服务级-node-装配)。旧 Node 的执行职责由该实例的唯一内核承担。过渡期 Node 仍接入单向通信，并负责实体承载登记与正常退出证明。仅有本地 Actor 不授予集群实体承载资格。

## 1. 决策与范围

同步 Fusion 已将数据读写和提交交给 Procedure 与存储层。Actor 负责本地实体寻址、串行执行及执行权交还。A4 在 `due-for-tx` 内演进 Node 和 Actor，[吸收完成](0005-due-absorption.md)后由 tx 维护单一执行内核。实例表、请求池和退出等待归 ActorRuntime，按需挂接单向 Router。

- 一个 ActorRuntime 的一个 Kind 只装配一次方法和共享 Handler，维护一张本地实例表。一个活跃实例一个有界邮箱、一个串行执行者。Handler 可并发服务不同实体，不能保存当前请求或玩家状态。
- Role 按需驻留至 ActorRuntime 退出。业务房间有自己的执行器、Tick、资格与终局流程。通信 Actor 负责分派，停止它不能销毁业务房间。房间示例使用的生命周期规则留在 txgame。
- 沿用 Locator 的 `(Service, UID) → NID` 与首次绑定权限。本地 `(ServiceInstance, Kind, ID)` 只允许一代拥有执行权。实例句柄表示本进程的一次激活，不作为分布式所有权凭证。
- 集群规模按节点分摊。先验证单节点驻留和热点隔离，不引入共享执行池、通用空闲淘汰、虚拟迁移、第二套目录或可靠重投。A4 当时保留的 DRPC 和 Mesh 已由 [ADR 0004](0004-cluster-communication.md) 后续阶段替代。[摘流与 Fleet](0002-service-lifecycle.md)仍暂停。

依据为 [EC-01～03](../engineering-conventions.md#ec-01)、[EC-08～11](../engineering-conventions.md#ec-08)。选择静态装配可消除逐实例登记与初始化屏障。独立执行者在同步等待时只占住本实体，代价是每个活跃实例持有协程和邮箱。A3 没有给出生产邮箱容量或整机容量结论。

<a id="admission"></a>
## 2. 哪些入口可以激活实例

选宿主、激活通信实例、创建业务对象由不同入口决定。按 [EC-01](../engineering-conventions.md#ec-01)，应用装配时明确每个入口允许“取已有实例”还是“按需激活”。Call 和 Tell 只决定等待语义，不授予创建权。发起方按权限定位，接收方不得另选宿主。冷建前的宿主核验在 Kind 锁外进行，锁内复核取消、节点状态和实例身份。并发冷请求可重复核验，首个调用方的取消不能决定其他调用方的结果。

| 入口 | 取目标与准入 | 等待与失败 |
| --- | --- | --- |
| Gate → Role | 已认证玩家 UID 查已有 Role | 共享 Router 只尝试入队一次，拒绝沿用原错误响应出口 |
| Gate → 房间 Play | 已进入玩家 UID 查绑定的具体房间实例，正文 RoomID 只作校验 | 不冷建，不按正文改派。换绑、离开和旧代清理只解除匹配的绑定 |
| 内部 Tell，当前仅 Fightroom.Act | 校验内部来源后，按传输目标 RoomID 查已有实例，不查玩家绑定 | 共享 Router 不等外部 I/O 或邮箱空位。缺失、停止或满载由接收侧记录投递失败，不补发、不回客户端 |
| Game / Sched 的 Actor Call | 按方法权限复用或核验宿主后冷建，保留 Sched 单例 ID 检查 | 独立调用可有限等空位，等待业务结果 |
| Pvp 的 Actor Call | 只有获准建房的 Create 可冷建，其他方法只查已有实例 | 命中后统一入邮箱。确认缺失时的业务结果由 Pvp 负责，见下表 |
| KCP 直连 | 先验票据或现有连接绑定，再查对应本代实例，玩家 UID 与房间 ID 分传 | 独立调用有限等待，结果交回原连接。接入预检不能延长房间寿命 |
| 本地 Post | 仅用已有句柄，不重新寻址 | 单次投递，不等待结果。保留生成器对 local-only Tell 的支持 |

Work 可冷建和复用，Busy 只允许本地热访问，Hang/Shut 拒绝新提交。该规则不扩大权威选址范围。成功取得句柄后仍须经过本代邮箱准入。发现目标正在停止即拒绝，旧句柄不追随后继。

### 2.1 房间由谁创建

[Game 建房](../../../txgame/server/services/game/modules/fightroom.go)为本次操作领取不复用的 RoomID、登记操作号、绑定宿主并定向发送 Create。其他请求只[定位已有归属](../../../txgame/server/internal/routing/resolve.go)。绑定可能早于 Create 到达，也可能在业务结束后仍可查询。找到 NID 不能证明房间存在。

Pvp 在正常服务期间让一个有效房间始终由同一通信实例承接。只有建房入口能发起本次激活。通信准入不替代操作号、房主和地图校验。重复 Create 通过操作校验后仍由[业务执行器](../../../txgame/server/services/pvp/modules/internal/room/manager.go)串行判断，不重置时间轴。业务不得复用已结束的 RoomID、并行建立同 ID 的第二个房间或在结果未知时补发 Create。进程排水允许先停止通信，模块随后完成业务终局。

~~~text
已授权的 Create → 首次激活或复用 → 串行创建或校验原房间
其他房间请求    → 只查已有实例
                   ├─ 命中 → 同一邮箱，保留业务资格检查
                   ├─ 确认缺失 → 应用按方法返回结果
                   └─ 无法确认、准入拒绝 → 保留原失败语义
~~~

当前[声明](../../../txgame/gen/cmd/fightroom.go)中唯一的内部 Tell 是 Act。按传输目标 RoomID 查实例，不能要求已有大厅绑定，[成员首次进入前也允许转发](../../../txgame/server/services/pvp/modules/internal/room/module.go)。缺失时由接收端记录投递失败，发送端仍不等待结果。A3-B 的冷 Tell 夹具假定已授权，证明分派可行，不能据此要求共享 Router 做冷激活。

### 2.2 有业务结果不等于需要创建实例

原设计为保留三种结果允许所有房间 Mesh Call 冷建，继而需要判断何时回收空实例。改由 Pvp 在接收侧处理**已确认缺失**。仅在来源、方法、目标、宿主及节点准入均符合要求且本地确实无该实例时成立。判定只描述查询当时的状态。错宿主、核验失败、正在停止、邮箱满、取消和发送后超时都不能据此推断业务失败。

| 方法 | 已确认缺失时的应用语义 |
| --- | --- |
| Membership | 按[原查询](../../../txgame/server/services/pvp/modules/internal/room/manager.go)返回 `Found=false`，不撤销可能仍在途的操作。[Game Current](../../../txgame/server/services/game/modules/internal/fightroom/module.go) 对 pending 与 confirmed 各沿用原判定 |
| JoinMember | 复用[已知拒绝结算](../../../txgame/server/services/pvp/modules/room.go)，按房间、角色和操作号由 [Directory.Finish](../../../txgame/server/services/internal/fightroom/directory.go) 只释放匹配的 pending，保留已确认关系及其他操作，结算错误仍可见 |
| Leave | 复用原幂等离开与匹配解绑，允许已关闭房间清理残留关系，不解除玩家后来的绑定 |
| Enter、GrantAccess、StartFight | 沿用对应的无房间拒绝，不发资格、不启动对局 |

[Unary 宿主](../../internal/framework/cmod_rpc.go)核验目标实例，[生成模板](../../../txgen/gen/templates/protocol.go.tmpl)将 `call.Request` 交给应用，保留方法编号和已解码的独占请求。[Pvp 分派](../../../txgame/server/services/pvp/binding.go)按方法决定只查或激活。仅在 `Lookup` 返回 `(nil, nil)` 时由[缺失分支](../../../txgame/server/services/pvp/handler/fightroom.go)结算，沿用原响应编码和错误出口。该分支不模拟 Actor Context、不绕过邮箱访问活跃房间。tx 和模板不解释房间语义。

<a id="retirement"></a>
## 3. 创建失败与正常销毁

### 3.1 创建者负责未完成的创建

创建未完成时，Pvp 只负责本次新建的通信实例。借用已有实例的请求无权关闭它。框架提供本代句柄、是否新建和本地执行结果，不查询业务目录。

| 本次建房在接收端的实际进度 | 责任与结束条件 |
| --- | --- |
| 新建后提交被拒绝，或消费者确认未开工 | 拒绝由提交方收尾，转交后由本地完成路径结算。Pvp 只释放此次新建且未交给业务的实例。停止清队已在收尾时无需再启动清理 |
| Create 已进入业务，未建立执行器 | 创建入口在本次执行收尾时请求停止本次新实例，不在 Handler 中等待自己。复用已有实例时无权按创建失败销毁它 |
| 房间管理器已接纳首次任务并负责该执行器 | 由现有房间生命周期收尾，包括任务取消或初始化失败。即使随后[目录确认](../../../txgame/server/services/pvp/modules/room.go)报错，也不能仅凭返回错误停止健康房间 |
| 仅调用方取消或超时 | 结束等待。不能据此释放实例、撤销确认或重新建房 |

[首次提交](../../../txgame/server/services/pvp/handler/fightroom.go)仅给本次新建的实例挂 `NotStarted` 和本代创建者标记。前者覆盖拒绝和确认跳过，后者将已开工的收尾限定在首次 Create 内，由[房间管理器](../../../txgame/server/services/pvp/modules/internal/room/manager.go)现有执行器表判定是否接管。普通查询与 [KCP](../../../txgame/server/services/pvp/battle.go) 没有清理权。无需 `ReleaseAbsent`、队列探测、TTL 或额外观察协程。

### 3.2 正常结束只有一个业务发起方

[房间调度者](../../../txgame/server/services/pvp/modules/internal/room/manager.go)继续负责最终通知、连接宽限和目录收尾。[OnEnd](../../../txgame/server/services/pvp/modules/room.go) 只由房间生命周期发起，清理仍匹配的进入关系，由 [Pvp 服务](../../../txgame/server/services/pvp/binding.go) 请求停止本代。沿用同步的 `OnEnd(id)` 接线，在 RoomID 不复用、结束后不能再冷建的前提下，服务可查已有句柄并请求停止，缺失即返回。确需延后停止时在发起点取得本代句柄，不延后按 ID 重新选目标。业务执行器无需持有 Actor 或独立代号，禁止保存请求 Context。

框架保证按实例停止幂等、旧句柄不追随后继、已开工者收尾。需要确认退出的外部所有者在锁外等 Done。进程停服先等 ActorRuntime 排水，再由 Pvp Flush 完成终局，已回收的通信实例无需重建。Flush 未完成仍按[服务关闭契约](../service-actor-lifecycle.md)保留依赖。

### 3.3 对原两条交错的复核

撤回原先对两条应用推演的 P1 定级。当前代码仍有按 ID 清理入口，不能用目标设计反证现有实现安全，也没有证据把下列推演认定为已发生的业务故障。

- **旧回调命中后继**需要另一条路径先停掉 A，随后有迟到请求再冷建 B。RoomID 不复用只能排除另建业务房间，不能单独排除旧实现重建通信实例。限定唯一建房入口并取消普通请求的销毁权后，这条路径不再是合法编排。旧句柄误停后继仍是独立的内核问题。
- **先判空再误停同代 Create**需要判空与停止分离，且该 ID 仍有合法建房请求。KCP 预检依赖已有票据或连接绑定，不能直接假定它早于首次建房。合法查询确实可能先于在途 Create 到达，因此保留查询结果契约并取消查询方的销毁权。无需为此协调“空队列”和“下一次建房”。

<a id="interfaces"></a>
## 4. 跨仓接口与所有权

以下约定现行输入、输出与完成边界。运行时不加载生成器。

~~~text
生成    txgame/gen/cmd → txgen/gen/templates → txgame/server/gen/cmd
接入    txgame/server/services → 生成代码与 tx/modules/actor
装配    tx/server → actor-runtime → tx/internal/actorruntime
                  → node          → 为同一执行内核接入单向通信（过渡期）
~~~

| 所有者 | 目标接口语义 | 约束 |
| --- | --- | --- |
| tx · [ActorRuntime / Kind](../../internal/actorruntime/kind.go) | 启动前静态装配。Lookup(ID) 区分本地缺失、可用句柄和准入拒绝。获准激活时返回本代句柄与本次是否新建 | 可选 `ActorCounters` 仅在实例增删时做内存递增，不参与准入或执行。每个服务实例、Kind、ID 至多一代执行。方法完整后才开放，内部方法不隐式公开 |
| tx · [Actor](../../internal/actorruntime/actor.go) | 本代句柄允许提交、RequestStop 和观察 Done。执行时提供当前实体身份和可脱离请求持有的停止能力 | 停止幂等，不占邮箱位置，不等待自己。绑定指向实例，移除须核对原实例。Handler 不获得关闭 ActorRuntime 的权限 |
| tx · [Router](../../internal/actorruntime/router.go) / 消费者 | 提交结果只区分转交成功和拒绝。可带单次本地完成出口，执行、跳过、彻底回收由内核保证 | 成功后原栈不再访问池对象。仅消费者结算一次，内核不解释 BON 或房间语义 |
| tx · [location](../../modules/actor/location) / [lifecycle](../../modules/actor/lifecycle/entities.go) | 保留 Resolver、首次绑定与退出核验。接收端按项目装配的宿主核验和方法权限选择只查或激活 | `Entities.Lookup` 仅在 Work 未命中、锁外核验通过且复查仍缺失时返回 `(nil, nil)`。Busy 只复用，未命中拒绝。`Activate` 由 Kind 在同一实例表判定是否新建。实体 ID 与玩家 UID 分传 |
| tx · [call](../../modules/actor/call/call.go) | 借用调用 ctx、结果出口及观测句柄。把执行终态交给原 RPC 或直连出口，负责来源、等待、Trace 和失败统计 | `Do` 用单槽通道接收 `Submit` 的结果。等待者离开不能阻塞消费者，`NotStarted` 仅用于拒绝或确认跳过。`GateRoute` 配对入口与清队回调，丢弃也结束根 Span |
| txgen · [协议模板](../../../txgen/gen/templates/protocol.go.tmpl) | `BindX` 按 Kind 一次装配，运行时注入实体 ID。`RegisterXRoutes` 选择公开方法。`RegisterXService` 在解包后保留方法身份和应用准入决定。`DispatchXClient` 接收本代句柄、玩家 UID 和正文。`PostX` 只向本代投递 | 移除逐实例 ID 闭包和共享 Calls 参数。保留强类型 Handler、Actors/Ref 业务方法、来源限制、失败回调和原有线上协议 |
| txgame · 服务装配 | [Game](../../../txgame/server/services/game/binding.go)、[Pvp](../../../txgame/server/services/pvp/binding.go)、[Sched](../../../txgame/server/services/sched/service.go) 注入共享 Handler、宿主核验、玩家绑定和接入通道。Gate 只持有调用端 | 房间创建、确认缺失时的业务结果和终局由 Pvp 负责。认证、成员、操作号和 KCP 连接代次由应用校验。生成目录只通过[生成入口](../../../txgame/gen/run.sh)更新 |

强类型业务方法使用 `(actor.Context, 实体 ID, 请求)`。提交携带方法、来源 UID 和独立载荷，目标由本代句柄确定。冷建核验和 Submit 都绑定[目标实例的 Provider](../../internal/framework/runtime_access.go)。同一实例沿用原操作，跨实例保留期限与 Trace，隔离来源事务与缓存。同步调用另带 ctx 和单次完成出口，区分未开工、业务返回及结果未知。普通投递不增加 Future。Pvp 在 Create 的本地完成路径处理未开工清理，无需为所有 Actor 增加业务存活检查。

### 请求、调用与退出

~~~text
入口校验 → 取得本代 → 尝试提交
                    ├─ 拒绝 → 提交方报告失败并回收
                    └─ 成功 → 原栈放弃请求，唯一消费者检查开工资格
                               ├─ 未开工 → 跳过业务，结算未执行
                               └─ 已开工 → 执行、编码，panic 记为结果未知
                                         ↓
                          需要应答时发布一次结果 → Defer / PostRoute / 回池

RequestStop → 唤醒写者 → 已开工者收尾 → 等待在途写者 → 清队
            → 同一 Kind 临界区内移除本代、归还执行计数、通知 Done → 可重建
~~~

- 只保证同一实例按实际入队顺序串行执行。禁止隐式重入。入队与停止重叠时，已交付的消息不得改判为提交失败。停止前通过开工检查的 Handler 可完成，未开工的普通消息允许丢弃，Call 必须结算。满载及自停不依赖另一个可用队列槽。
- Unary 服务端只把已解码且所有权独立的请求交给消费者。Gate、Tell 和 KCP 保持各自的字节或缓冲所有权约定。可变响应在串行域内编码成独立字节。网络 Seq、SID DownSeq/Ack 和可靠任务继续遵循各自协议。
- 调用方等待、结果发布、网络送达、请求清理和 ActorRuntime 退出各有完成点。执行后 panic 可能发生在事务已提交之后。仅本地能确定未开工，线上未知结果不按错误文本重试。
- [ActorRuntime](../../internal/actorruntime/runtime.go) 进入 Hang 时临时登记一次等待，通知实例停止并将全部关闭钩子登记为 Task 后归还。各钩子及其追加的 Task 独立计数，最终归零与新登记在同一把锁下决定。宿主先等执行工作实际退出，再按 [EC-08](../engineering-conventions.md#ec-08) 收尾在途响应、已接纳 Procedure、同步后续和待写数据。失败保留资源并沿用既定有限重试，不提前确认正常退出。

### 有限期限与循环等待

操作发起者在首次定位前确定预算，子调用继承更短期限。现有 [Game 操作范围](../../../txgame/server/internal/operation/operation.go)、[调度任务](../../../txgame/server/services/sched/modules/internal/scheduler/module.go)和 [KCP 单次操作](../../../txgame/server/services/pvp/network/server.go) 分别核验。[Gate 准备](../../../txgame/server/services/gate/control.go) 在首次准备定位前从连接 ctx 派生 10 秒期限，登录、恢复共用，继承更短期限和断连取消，不缩短连接寿命。

生成客户端透传 ctx，定位、入队等待与结果等待均响应取消。不逐跳重置，不把项目秒数写入内核。验收实际应用同步调用的有限期限，同时保留无期限底层调用遭清队或 panic 时仍能返回的回归。超时不强杀 Handler，不撤销已提交数据，不保证所有下游调用在排水时成功。

应用遵守[同步调用不得形成等待环](../../../txgame/docs/runtime.md)的约定。跨实体调用复核依赖方向、期限继承和取消响应。两个独立请求也可能互等，框架不承诺全局死锁检测或自动解环。首版不启用 debug 祖先链，不新增 RPC 元数据。

<a id="removal"></a>
## 5. 替换与删除条件

| 范围 | 迁出路径 | 必须先证明 |
| --- | --- | --- |
| Due Actor | 独立 Task 队列、Actor.Invoke 与 goid 自重入、Processor 初始化登记屏障、逐实例路由和重复用户索引、按 ID 杀当前代 | 静态首包、满载、自停、换代及定时器、事件、Context 调用点完成迁移核对。保留 Node / Proxy 自身任务与退出计数 |
| tx 生命周期 | Entities 的实例表和逐实例登记、重复等待、关闭时逐实例起协程、通用 Role 玩家映射 | 等待计数反例已修正，宿主核验、生命周期指标、房间玩家映射和退出确认有唯一责任方 |
| tx 调用 | Calls.pending、本地 Seq、started、仅存通道配置的 Calls、重复覆盖 Context 的包装 | 直接携带 ctx 和单次结果，取消、panic、清队、迟到结果、观测及回池均有证据 |
| txgen / txgame | 每实例 Bind 闭包、Mesh 服务端重复编码解码、旧 Dispatch 和共享 Calls 接线 | 生成整包编译，第二次生成无漂移，正式客户端可访问，原协议、未开放方法、Post、直连和来源检查不变 |
| txgame 房间 | 非创建方法的隐式冷激活、分散的 ReleaseAbsent、KCP 返回方清理 | 确认缺失与调用失败分开，创建各阶段责任明确，正常终局与换绑可验证。保留现有业务 OnEnd、执行器、连接宽限和目录结算 |

不把 A3 的 Kind 双层包装、CTarget / CReply 类型断言、探针、测试计时值和开关带入正式接口。A4-C～E 在四仓同一组修改上衔接，不发布半切换版本，不因迁移保留双运行时。未确认等价覆盖前不得删现有测试。

<a id="evidence"></a>
## 6. 证据与限制

[A4-F 正式实现验收](../acceptance/actor-runtime-a4-f-20261218.md)覆盖原生 Node、生成产物、普通 test 制品、排水与跨 Game 自然回写。相同消息容量下，处理过 Ping 的 Role 每实例堆与栈合计增量中位数由 36.2 KiB 降到 23.2 KiB，仍按实例持有 goroutine。一次 Tell 分配持平，Mesh 服务端 Ping 减少约 12 次分配。下列 A3 数字来自隔离候选，方法和边界均有差异。

2026-12-18 本地隔离基线为 tx `dbda310`、due-for-tx `22848dc2`、txgen `ae33b60`、txgame `99cd2e6`。原始输入、脚本与日志在工作区同级 `tx-artifacts/a3-{a,b,c,d}-20261218/` 的 README 与 `logs/verified/`，不作为正式构建依赖。

| 阶段 | 已验证 | 不能外推 |
| --- | --- | --- |
| A3-A | 153,600 次竞争尝试逐条核对。原生计数可提前关闭，裸旧指针可停后继 | 未验证真实宿主与实际房间生命周期 |
| A3-B | 真实池下发现旧路由栈访问竞争，强制同指针复用可清空在用请求。候选核对 15,360 条并发消息 | 强制复用不代表实际发生率。未覆盖任意中间件或 Handler 再次转交 |
| A3-C | 清队、panic 遗漏通知和人工复用本地 Seq 均可复现。相同候选下直接交付对象较字节中转少 1,008 B 和 16 次分配，含原版客户端回环验证 | 分配对照仅限预选热实例 Role.Enter，不含网络、定位和存储。排队驻留另验 |
| A3-D | 无期限单链可卡住两端关闭，独立根互等仍需期限。已开工下游可在调用方超时后产生一次副作用 | 受控依赖未证明现有玩法存在死锁。事务探针不证明数据库持久化 |

<a id="counterexamples"></a>
### 反例按契约复核

依照 [EC-01](../engineering-conventions.md#ec-01)，先检查实验是否改变了调用权限、操作顺序或系统内部状态。A1 证据见同级 `tx-artifacts/a1-v*/README.md`。保留原始记录，按下表确定 A4 需要证明的结论。

| 反例 | 主张能否成立 | 本期处理 |
| --- | --- | --- |
| A1-V2/V4/V5 · 热点满载、登记超过 Task 容量 | 合法流量可打满邮箱，合法声明的方法不能静默漏登记。人为加路由只证明容量边界 | 共享分派不等待热点，静态装配须完整或明确失败。不按实验调整生产容量 |
| A1-V6/V8/V10-A · 自停早于 Handler 返回，已入队 Call 清队后仍在等待 | 合法自停、清队不能提前交还执行权或遗失结果。任务填满的夹具未证明当前玩法会制造同样的 Task 洪峰 | 保留本代停止与实际退出、逐次结算。不替将被移除的 Actor Task 队列另建保证 |
| A1-V8/V10-A · 原生 Start 中从外部按名 Kill | 实验绕过 tx 托管入口。按名命令无法表达旧代意图 | 禁止混用原生按名管理与托管生命周期。不为该组合维护第二套启动协议。静态首包和旧句柄隔离仍须通过 |
| A1-V5、A3-B · 玩家换绑时旧消息已排队 | 正常换绑可发生。已交付请求仍归原实例，新绑定不能被旧实例清理 | 框架保证目标身份与条件解绑。业务判断成员资格，不保证跨实体完成顺序 |
| A3-A · 共享准备者取消、计数归零与新登记交错 | 前者来自候选共享准备设计，后者可由允许的 Node 任务触发 | 不共享首个请求的失败，不增准备状态。修正登记与最终退出决定 |
| A3-B/C · 强制池复用、序号回拨、panic、取消与迟到结果 | 控制指针或序号用于放大条件，不能推断发生率。原生池另有真实 race。按约调用不能串台、漏结算或提前回收 | 保留请求独占和一次完成。业务承担超时后结果未知，不推导自动重投或事务回滚 |
| A3-D · 无期限回环、独立根互等、丢失或复用旧上下文 | 无期限循环与复用过期上下文违反应用约定。独立根可绕过祖先检查 | 保留诊断实验和有限期限验证，不把构造死锁或检查开关列为正式交付条件。无期限底层 Call 遇明确终止仍须结算 |

旧证据只用于确定设计和反例。正式通过标准见 [A4 验收矩阵](../IMPLEMENTATION_PLAN.md#actor-acceptance)。
