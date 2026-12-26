# tx 目标模型与框架术语表

本页是 [U4](IMPLEMENTATION_PLAN.md#ubiquitous-language) 的统一语言来源。先确定上下文，再用名称指明对象、谁负责它、它何时失效。图解见[服务装配与运行](design.md#model-evolution)，现行用法见 [API 参考](api-reference.md)。[声明式装配](adr/0006-service-assembly.md)和[实例授权](design.md#assembly-delivery)已接入正式服务。实例资源归属与集群通信见[现行装配](design.md#actor-runtime-assembly)，标准玩家接入保留为[后续计划](IMPLEMENTATION_PLAN.md#gateway-cutover)。表中的英文名用于描述职责，不要求逐个增加 Go 类型、CMod 或目录。

| 要回答的问题 | 查阅 |
| --- | --- |
| 哪个进程承载哪次运行，地址变了还是实例换了 | [服务与部署](#topology) |
| 谁装配、谁使用、谁关闭，项目如何扩展 | [装配与资源](#assembly) |
| 该发给谁，发送成功说明什么 | [发现、归属与通信](#communication) |
| 谁串行执行，谁对数据负责 | [执行与存储](#execution) |
| 换连接后哪些状态还在 | [玩家接入](#access) |
| 现有类型如何对应新概念 | [旧称对照与命名](#names) |

<a id="topology"></a>
## 服务与部署

| 术语 | 所指对象与职责 | 所有权与生命周期 |
| --- | --- | --- |
| Process · 进程 | 承载服务实例的操作系统进程，也是故障和整体关闭的边界。宿主按项目选择启动服务，协调预检、回滚与排水 | 进程持有信号处理、独立运维 Control RPC、日志和观测出口。服务收尾所需的出口保留到最后使用者退出 |
| Service · 逻辑服务 | 项目定义的一项稳定服务，如 `game`。声明名称及构造方式 | 项目维护声明，服务名跨发布稳定。一个服务在集群内可有零到多个运行实例 |
| ServiceInstance · 服务实例 | 某个 Service 的一次具体运行。拥有本代身份、能力、业务运行状态和准入边界 | 只属于一个进程和一个服务。独立装配，随启动创建，收尾后释放。重启产生新身份，即便地址没变 |
| Endpoint · 通信端点 | 某项通信用途可访问的地址，如玩家接入、单向投递、业务 RPC | 由提供入口的所有者监听和关闭。实例可提供零到多个端点，监听成功后才能公布。一次连接仅使用端点，断链不销毁端点 |
| Registration · 发现登记 | 对外发布的成员事实，含实例标识、服务名、可用端点及必要属性 | 每个需要被发现的服务实例有一份可更新的逻辑描述。登记随注销或租约失效而消失，不能据此断定业务已停止 |

**身份按用途区分。** 进程身份用于进程管理，服务实例身份用于定向、归属和换代。身份可以有共同的生成来源。一个进程可以承载多个不同服务的实例，无需承诺同名服务可在同一进程重复装配。登记记录的物理条数由后端决定，参见[当前服务实例与发现登记](design.md#member-identities)。

<a id="assembly"></a>
## 装配与资源

| 术语 | 所指对象与职责 | 所有权与生命周期 |
| --- | --- | --- |
| Assembly · 装配框架 | 宿主执行的装配规则。按服务声明构造依赖、校验权限、协调阶段并保存收尾所需的对象 | 每个实例有自己的装配范围。构造计划只用于启动，宿主负责运行期的生命周期管理。装配框架本身不登记成 CMod |
| CMod · 受管能力模组 | 服务选择的一项需要宿主独立管理的能力。框架内置和项目自定义 CMod 遵循同一契约 | 在实例内登记所有者，依赖先启动。宿主驱动必要的排水与逆序释放。使用者只取得强类型的借用能力 |
| Component · 内部组件 | 服务或 CMod 为完成自身职责选用的实现，如客户端、缓冲区或协议适配器 | 直接所有者负责创建、等待和释放。内部可以有启停步骤，无需向宿主再登记一层依赖图 |
| Input · 工作入口 | 需要晚于业务就绪才开始接收工作、排水时先停止取新工作的可选角色，如任务消费者 | 所属 CMod 提供，宿主分阶段通知停领、等待已领取工作，最后由所有者关闭。仅发布任务时无需消费入口 |
| Module · 业务模块 | 项目组织领域规则的入口，如房间或排行榜 | 服务实例管理有状态模块及其后台工作。无状态代码可复用。具体房间等业务对象按业务身份另行创建和结束 |
| Provider · 运行时能力视图 | 向当前执行范围提供获授权的读写、事务等能力。只借用所属实例已装配的资源 | 接收方在执行入口绑定本实例的视图，后台任务有自己的执行范围。请求结束后不保留请求上下文，资源关闭后视图失效 |

**先判断谁需要协调生命周期。** 只在一个模块内使用的审核 SDK 可作为内部组件。若项目需要宿主统一管理 SDK 初始化与关闭，或异步上报器需要等生产者结束再排空，就可提供自定义 CMod。任务队列可同时提供发布能力和消费入口。宿主只协调通用阶段，重试、续期、死信和确认由[任务适配器](deployment/jetstream-tasks.md)处理。

**按直接依赖授权。** [现行装配](../server/assembly.go)使用[同一个实例计划](adr/0006-service-assembly.md#graph)，由服务的直接依赖同时决定强类型字段注入和执行期 Provider 权限。例如只借用 Fusion 的模块不能直接取得底层 Redis 客户端。模组定义可复用。项目模组各自构造，内置资源仍有进程共享范围。参见[装配和收尾顺序](design.md#instance-lifetime)。

<a id="communication"></a>
## 发现、归属与通信

| 术语 | 负责回答的问题 | 所有权与生命周期 |
| --- | --- | --- |
| Discovery · 服务发现 | 如何发布和查找成员 | 各实例按需装配登记和查询能力，使用同一成员信息源 |
| Registry · 登记能力 | 如何让其他服务发现本实例 | Discovery 内部负责发布、更新、续租与注销。进程持有租约，通信入口只能更新本实例的工作状态。实体归属由 Locator 管理 |
| Directory · 成员目录 | 哪些实例可见，某个实例提供哪些端点 | 订阅者持有本地视图，随成员变更更新或失效。先停止使用者，再释放订阅 |
| Locator · 实体定位 | 既有的 `(Service, UID)` 归属指向哪个服务实例 | 调用实例持有定位客户端。权威绑定独立于成员目录，当前存放在 Redis。断链、Actor 卸载或本地缓存失效均不自动解除绑定 |
| Allocation · 分配 | 哪个候选可接纳新增归属 | 有权分配的入口按策略选择，目标决定能否接纳。Fleet 是服务内的候选分组，只影响分配，不进入归属键。详见[后续生命周期设计](adr/0002-service-lifecycle.md) |
| OneWay · 单向投递 | 能否提交上行、普通下行、连接事件或 Actor Tell | 实例按需装配发送和接收。发送方持有有界资源与连接，接收方负责准入。提交成功只证明本地接纳。发现字段 `oneway` 公布接收端点 |
| RPC · 业务调用 | 需要等哪个操作的结果 | 服务实例按需持有业务 RPC 宿主和客户端。宿主登记本实例的方法并核验授权，客户端按目标实例管理连接。收尾须处理在途响应 |
| Control RPC · 运维控制 | 如何在业务通信之外控制进程生命周期 | 进程独立持有监听与关闭入口。跨 Gate 会话控制属于业务 RPC |

**先找实例，再按用途找端点。** 已知实例的定向 RPC 可以直接查端点。实体请求还要核验归属，方法另行决定能否激活 Actor。多个获授权的入口竞争首次绑定时，以原子绑定的获胜者为准。成员缺席、连接退役或 Actor 消失都不能单独授权接管。清理已退役宿主的旧绑定，需要有效成员视图确认缺席和正常退出记录，再按旧值条件清理。见[现行归属契约](actor-placement.md#退出与旧绑定清理)。

**通道与宿主分开判断。** 沿用 [ADR 0004 的完成语义](adr/0004-cluster-communication.md#completion)。Actor Call 等待方法结果，确认型推送等待目标 Gate 接纳，会话控制等待对应操作结果。超时不能证明未执行，结果未知不自动重投。U4 将原方案的进程共享业务 RPC 宿主调整为实例独占。同一实例内按需复用通信管理，保留定向授权、[同址换代隔离](adr/0004-cluster-communication.md#connection-lifetime)及响应交付要求。[GD3-C1](IMPLEMENTATION_PLAN.md#gd3-c1) 已接入实例宿主和定向客户端。Actor Call 与跨 Gate 会话控制的迁移按 [GD3](IMPLEMENTATION_PLAN.md#shared-rpc-acceptance) 分批验收。

<a id="execution"></a>
## 执行与存储

| 术语 | 所指对象与职责 | 所有权与生命周期 |
| --- | --- | --- |
| ActorRuntime · Actor 运行时 | 按 Actor 类型（Kind）装配静态方法与共享 Handler，管理本地 Actor、准入及退出等待 | 承接 Actor 执行的服务实例持有。只调用远端 Actor 的服务无需本地运行时 |
| Tell / Call · 投递与调用 | 分别表示调用方无需等待和需要等待方法结果。两者共用目标的准入及执行规则 | 等待由发起方限定期限。激活权限由方法决定，调用方停止等待不会撤销已开始的执行。命名沿用 [EC-09](engineering-conventions.md#ec-09) |
| Actor / Actor Mailbox · 执行实例与邮箱 | 在本地按 Kind 和实体 ID 区分执行实例，每代各有一个串行邮箱。Kind 区分方法与执行权，不进入服务归属键 | 仅授权入口可激活。停止后旧句柄不能转向新代。普通 Tell 未开工可丢弃，已开始的工作必须等待，Call 还须结算 |
| Handler · 方法处理器 | 在准入后执行一次方法，按入口权限使用当前身份、参数与上下文 | 方法可共享处理器。玩家、事务和请求状态只在本次执行内使用 |
| Procedure · 事务执行 | 在声明的一致性边界内管理锁、变更和提交 | 执行能力归服务实例，事务上下文归本次操作。关闭新根后等待已接纳的调用和提交任务，随后才可做业务最终写入 |
| Storage · 存储能力 | 将业务数据读写映射到相应存储路径，按契约提交和写回 | 各实例拥有各自的客户端与收尾责任。可访问同一权威数据源，跨服务不共享可变实体缓存或接管对方的待写数据 |

定位到 Pvp 不能证明房间已创建。通信 Actor 和业务房间的生命周期见 [ADR 0003](adr/0003-actor-runtime.md#admission)。Game 的同步 Fusion 提交与最终 MongoDB 回写是两个完成点，沿用 [ADR 0001](adr/0001-fusion-storage.md#layout)。服务独占运行时资源不改变数据库中的并发控制与条件写入。

<a id="access"></a>
## 玩家接入

| 术语 | 所指对象与职责 | 所有权与生命周期 |
| --- | --- | --- |
| Gate · 项目服务 | txgame 的逻辑服务，选择标准玩家接入，定义认证、选角、准入、顶号及业务准备策略 | 各 Gate 实例持有自己的接入资源。服务名不决定通用接入能力的名称或实例身份 |
| Gateway · 标准接入能力 | tx 按项目策略协调握手、会话绑定、旧连接隔离、业务准备、Ready 与下行恢复 | 由选用它的实例管理。服务直接持有或经 CMod 托管属于装配选择。玩法可以独立接入 |
| Connection · 玩家连接 | 一次物理接入，以接入实例及 CID 区分 | 建连后可尚未选角。断开结束本次连接，重连取得新 CID |
| Session · 玩家会话 | 一次逻辑接入，以 SID 标识。可暂时没有物理连接，同一时刻只认当前绑定 | 接入实例接纳并持有。原会话有效时可换 CID 恢复，登出、撤销或过期结束会话。新登录的 SID 与旧 SID 隔离 |
| SID Mailbox · 会话邮箱 | 按 SID 保留待确认下行，以 DownSeq 排序，按客户端累计 Ack 裁剪 | 跟随原会话，短断保留。旧 CID 的迟到响应只能交给可核验的原 SID。跨 Gate 撤销旧会话不搬迁旧邮箱 |

[Ready 时序](design.md#gateway-boundary)要求项目准备成功后才开放该连接的业务下行。玩家身份、服务实例身份和业务实体归属分别核验。玩法自行定义 KCP 凭据、恢复与追帧，无需承诺大厅邮箱语义。

<a id="names"></a>
## 旧称对照与命名

同一概念沿用上表名称。离开所属上下文时写全限定词，如“服务实例”“Actor 实例”“业务房间”“玩家连接”“集群连接”。讨论拓扑时可口称“Game 节点”，正式模型写“Game 服务实例”。下表帮助阅读[迁入来源](due-fork-retention.md)及[当前装配](design.md#runtime-ownership)，不要求逐词替换旧代码。

| 现行名称或历史用法 | 在目标模型中如何理解 |
| --- | --- |
| [ServiceRegistration、server.Service](../server/service.go) | 前者登记服务声明和本次运行的业务对象，后者承接实例的业务生命周期。发现记录才称 Registration |
| [装配入口](../server/assembly.go)、[内部 CModSpec](../internal/framework/cmod.go) | 实例计划决定直接授权与注入，宿主据此登记资源所有者。内部规格只记录身份及组件诊断信息 |
| [cmodHost](../internal/framework/cmod_host.go)、[cmod.Context](../cmod/cmod.go) | 前者协调生命周期，后者只向项目所有者提供启动上下文和自己的任务入口。两者都属于装配机制 |
| [cmod.Module](../cmod/cmod.go)、[component.Starter](../component/spec.go) | 前者为项目模组启动契约，后者由资源宿主执行。只需父级管理的内部 Component 无需单独登记 |
| [ActorRuntime](design.md#actor-runtime-assembly)、[EntityHost](../server/cmod_entity_host.go)、[OneWay](../server/cmod_oneway.go) | 分别负责实例内串行执行、实体承载与交接、单向通信。`CModNode` 和 `actor.Node` 已退役。拓扑中的节点指服务实例。`kind=node` 仅标记接收 Actor 单向消息的端点 |
| [discovery.Instance](../modules/discovery/directory.go)、[membership.Member](../internal/discovery/membership/registry.go) | 启用 Discovery 后，两者读取[同一实例登记](design.md#member-identities)的发现视图与通信视图。单向通信中的 GID、NID 均使用所属服务实例 ID，端点地址可以在换代后复用。ProcessID 关联进程观测和租约 |
| [Locator](../modules/cluster/locator.go)、[Link](../internal/cluster/link/)、[实例 RPC](../modules/rpc/) | Discovery 提供成员目录。Locator 管理归属，Link 只在内部提供目标访问，业务 Unary 按实例独立授权和关闭。`cluster.Config` 保存配置，`cluster.Owner` 供独立宿主和工具使用。服务分别借用直接授权的能力，见 [D3d](IMPLEMENTATION_PLAN.md#gd5-d3d-wiring) |
| [gate](../modules/gate/gate.go)、[agent](../modules/agent/types.go)、[msgq](../modules/msgq/) | 当前分别提供连接与委托、身份契约、会话与邮箱支持。复用标准接入时由 Gateway 协调，项目不重复实现一致性逻辑。MsgQ 与可靠任务队列分开命名 |
| [oneway.Session](../internal/transport/oneway/types.go)、请求 Seq、DownSeq | 依次是按连接或用户寻址的枚举、请求响应关联号、会话下行序号，均不能代替 SID |
| [ServerDirectory](../../txgame/server/services/directory.go)、Discovery 的 Directory | 前者解析业务服务器与合服关系，后者解析运行中的成员与端点 |
| GD | 数据上下文写“游戏数据”或具体类型如 `GDRole`。通信选型中的“GD 方案”指 Go net 单向通道与符合条件的静态直接准入，需结果时配合 gRPC Unary |

实现切换时同步代码、生成源、产物、配置和文档。旧版证据沿用当时的符号，阶段安排与待验证事项只在[实施计划](IMPLEMENTATION_PLAN.md#ubiquitous-language)维护。
