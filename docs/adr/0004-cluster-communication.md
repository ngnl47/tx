# ADR 0004 · 集群内部单向投递与 gRPC Unary 调用

**[GD1-A～D 契约已收口](../IMPLEMENTATION_PLAN.md#gd1)。** 延续 [C5-E 的 GD 决策](../IMPLEMENTATION_PLAN.md#cluster-communication)和 [C6 的 N1 选型](../IMPLEMENTATION_PLAN.md#communication-components)。本文说明目标及切换条件。[服务实例与发现登记](../IMPLEMENTATION_PLAN.md#gd2-identity)已归并，[GD3-C1](../IMPLEMENTATION_PLAN.md#gd3-c1) 已按 [SA 装配](0006-service-assembly.md)接入实例独占业务 Unary。[生成的 Actor Call](../IMPLEMENTATION_PLAN.md#gd3-c2)、[跨 Gate 会话控制](../IMPLEMENTATION_PLAN.md#gd3-c3)和 [Gate 确认命令](../IMPLEMENTATION_PLAN.md#gd3-c4)已共用实例级 Unary。[GD3-C5](../IMPLEMENTATION_PLAN.md#gd3-c5) 已退役旧 Mesh、DRPC 业务回执和远程会话查询。[GD4-C 决策](../IMPLEMENTATION_PLAN.md#gd4)已收口。D1 统一了实例参数，新增[线格式和握手](#wire)。[D2](../IMPLEMENTATION_PLAN.md#gd4-d2) 已完成[单向发送内核](#connection-lifetime)。[D3](../IMPLEMENTATION_PLAN.md#gd4-d3) 已切换正式收发，[D4](../IMPLEMENTATION_PLAN.md#gd4-d4) 已按 Node 选择直接准入或有序 Router。[D5](../IMPLEMENTATION_PLAN.md#gd4-d5) 已移除旧 DRPC 包。当前用法见 [API 参考](../api-reference.md#actor-communication)和 [Actor 执行契约](0003-actor-runtime.md#admission)。

<a id="decision"></a>
## 1. 决策

**当前 Actor Call 边界。** 定位器决定实体宿主，定向客户端只按实例 ID 借用该代连接。接收端核对唯一目标，按本地注册类型选择准入阶段，使用目标 Provider。生成服务建立集群来源，应用决定是否允许激活。指定实例不授予激活权。已领取输入排空后才封闭 Actor 执行入口，等 Unary 交付在途响应后再进行最终写回、撤登记。见[调用与关闭时序](../design.md#instance-unary)。

只有本机可证明发送前的失败才归入定位错误。RPC 状态码和文本无法证明对方是否执行。下游缺席允许本实例独立就绪，普通调用不自动重投。持久任务按原执行标识和自身策略恢复。

> **宿主作用域更新。** [U4 目标模型](../domain-model.md#communication)按[部署一致性](../engineering-conventions.md#ec-02)将业务 Unary 宿主从原定的进程共享调整为服务实例独占。通道选型、完成语义、定向授权、同址换代隔离和独立运维入口继续适用。原共享方案的[验收场景](../IMPLEMENTATION_PLAN.md#shared-rpc-acceptance)保留为对照，切换顺序与验收条件见 [GD 集群通信重构](../IMPLEMENTATION_PLAN.md#communication-cutover)。

按调用者需要知道的结果选择通道。普通投递采用 Go 标准库 `net` 和分向 TCP 长连接。需要远端回执或执行结果的调用统一采用 grpc-go Unary。业务继续使用生成方法和已有会话接口，不暴露传输选项。

实验名 **GD** 中 G 表示 Go net，D 表示符合条件的静态 Actor 路由直接尝试入邮箱。本文的 GD 仅指通信方案，与存储文档中的游戏数据类型无关。**SD** 将普通投递换成 grpc-go 客户端流，D 及 Unary 保持相同。只交付一种普通投递实现。运维 [Control RPC](../../modules/control/server.go) 保留独立监听和关闭入口。

~~~text
Gate 上行、连接事件、Actor Tell、普通下行
  → 按目标实例提交 → 有界队列 → 单写者即时批写 → 收端解帧
     ├─ 业务消息 → 核验来源、归属与方法 → Actor 邮箱 → 串行执行
     ├─ 连接事件 → 接收实例已登记的事件入口
     └─ Gate → 按会话或订阅选择接收者 → SID 邮箱 → WebSocket

需要结果的操作 → 目标服务实例的业务 Unary 宿主
     ├─ Actor Call → 方法授权与实例准入 → 同一 Actor 邮箱 → 返回执行结果
     ├─ 实例定向业务 RPC → 授权的方法 → 返回方法结果
     └─ 绑定、确认型下行、跨 Gate 控制 → 对应服务 → 返回该操作的结果
~~~

一个进程可组合多个服务。业务 RPC 宿主由各实例按需独占，组件只借用注册与端点能力。Gate 可以调用远端方法，无需启动 ActorRuntime。新旧模型对照见[架构图](../design.md#gd-identity)。

<a id="identity"></a>
### 1.1 实例身份与登记（GD1-A）

- **寻址。** ProcessID 关联进程、Control 和观测。Service 名跨部署稳定。每个 ServiceInstance 每次启动取得独立、不复用、不要求解析的不透明 InstanceID。现行 GID、NID 表达的通信目标统一使用实例身份，实体 UID、连接 CID、逻辑会话 SID 各有作用域。见[统一术语](../domain-model.md#names)。
- **公布。** 每个需要被发现的实例拥有一份逻辑登记，按用途提供零到多个业务通信端点。先登记方法、准备监听、取得实际端口（含 `:0`），区分监听地址与公布地址。Login 单启无需业务 RPC，选 Gate 看接入资格和公开 WebSocket 端点。项目可独立交付 KCP 地址。保留[同批公布](../../modules/discovery/publication.go)及启动回滚，公布成功才允许新增归属和主动领取。
- **资格。** Discovery 回答成员及端点是否可见，分配规则选择能否新增归属，Locator 解析存量归属，目标按当前状态、来源与方法决定是否接纳。成员存在不能推出其余三项。每份登记只由一个所有者负责续租、更新和撤销。区分 Watch 暂时失效、连接中断和登记失租，保留[身份失效时停发号](../../internal/framework/session_id.go)的约束，禁止另一登记路径重新公布已失效身份。摘流与故障策略归[生命周期专项](../IMPLEMENTATION_PLAN.md#node-lifecycle)。
- **实体承载。** `entityHost` 表示本实例可以承接集群实体归属。只装配本地 Actor、定位、发现及普通 Unary 的实例可执行本地方法，无权据此争取归属或签发退出证明。[D3c](../IMPLEMENTATION_PLAN.md#gd5-d3c) 将资格与退出交接合为显式的 `entity-host`。Sched 无单向端点仍能承接实体。[D3d](../IMPLEMENTATION_PLAN.md#gd5-d3d-wiring) 起，Game、Pvp 和 Sched 均直接声明该模组。实例用 `EntityHost.BindLocal` 申请条件绑定，只有宿主可在排水与写回后签发退出证明。
- **单向收发。** `oneway` 按实例装配。仅发送定向 Tell 时只借用目标成员目录，首次投递才准备发送器。调用方完成定位，发送器只按明确的实例 ID 投递，不按 UID 和路由重新分配。Gate 分开借用 OneWay 与 Locator，建立自己的接入端点。Game 和 Pvp 使用 `server.OneWayOptions{ReceiveActors: true}`，同时直接声明 `actor-runtime`、`entity-host` 与 `locator`。只有显式接收才挂接 Actor 路由。确认型扇出按 Gate 的业务 Unary 端点选择目标，不依赖单向地址。
- **同址换代。** 单向连接握手核对来源、预期目标及实际应答实例，成功后绑定本代。Unary 随调用传递预期实例元信息，接收方在方法分派前核对，即使同进程或连接重建也不能绕过。新实例已接管同一 UID 仍须拒绝发给旧实例的请求。目标核对不代替来源认证或方法授权。

**[实例登记](../IMPLEMENTATION_PLAN.md#gd2-identity)与[端点切换](../IMPLEMENTATION_PLAN.md#gd4-d3)。** Discovery 按实例统一登记。[D3d](../IMPLEMENTATION_PLAN.md#gd5-d3d-discovery) 将受管登记、状态更新及撤租收归同一所有者。本机认领、远端 Watch 和独立观察工具按同一份[登记结构](../../modules/discovery/publication.go)投影。Gate 与接收 Actor 消息的实例用 `oneway` 公布 `oneway://主机:端口`。服务、观察工具与就绪探针只识别这套单向登记。握手核对目标实例与方向，连接按身份与地址复用。`endpoint` 仍属于业务 Unary，按次传递 [`tx-target-instance-bin`](../../internal/transport/grpctarget/)，目标核验不再提供裸地址例外。新旧目录和握手不支持混用。[GD5-E](../IMPLEMENTATION_PLAN.md#gd5-e) 将内部包、端点、配置工具和观测名称一起切换，部署时使用同版制品与工具。

<a id="ownership"></a>
### 1.2 归属与本地准入（GD1-B）

采用 **L3**，即发送侧按需定位，满足前提的静态 Actor 在接收侧使用本地实例或关联。对照 **L2** 在收发两侧都查 Locator。两者仅是本次缓存方案代号。[隔离证据及迁移前提](../IMPLEMENTATION_PLAN.md#ownership-cache-and-drain)限定了 L3 的适用范围。

| 操作 | 谁作决定 |
| --- | --- |
| 普通实体寻址 | 每实例 Locator 按 `(Service, UID)` 缓存实际访问的有效归属。同键冷读合并，等待者可独立取消，空结果不长期保留。容量有界、按写入时间过期，热读和同值通知不续期 |
| 变更与失效 | 通知只影响已有条目，未访问不填充。旧目标条件失效，迟到通知最多触发重查。查询期间若已观察到变更，迟到的旧值或空值不得回填或作为当前结果交付。漏收通知仍可能读到旧归属，缓存不能授予执行权 |
| 首次分配、获准冷激活、退出接管 | 读权威目录。首次以[原子条件写](../../internal/cluster/locator/bind_node_if_absent.lua)的实际获胜者为准。旧宿主须同时有正常退出证明且已从有效成员视图消失，再[按旧值清理](../../modules/actor/location/location.go)。失联不授权接管 |
| 静态 Actor 上行及内部 Tell | 稳定归属在执行期间不得强制换主。核验本代目标、来源、方法、身份后用 [Lookup 或 LookupBound](../../internal/actorruntime/request.go) 查已有实例，再尝试入邮箱。普通上行与 Tell 不冷建。非 Actor 的 Stateful 入口保留归属检查 |
| 可变业务关联 | 应用在资格就绪后开放关联，撤销时先阻止后续使用。[`Actor.Unbind`](../../internal/actorruntime/kind.go) 只撤销后续关联查找，不能追回已取句柄或已入箱的工作。需要持续资格的操作由应用在执行时核验。tx 不解释玩家进房、换房或房间终局 |

**[发现与定位交接](../IMPLEMENTATION_PLAN.md#gd5-d3a)。** 受管服务的通信订阅与定位共用 Discovery 的同一份有效快照。显式的 `entityHost` 和服务、状态共同决定宿主资格，通信端点只用于寻址。Locator 独立持有权威归属和退出证明。进程收齐全部实体宿主的正常退出证明后统一撤租，任一证明成功都不单独撤销登记。旧实例只有从有效快照消失且有证明时才能条件清理。

**当前实施边界。** [GD2 第 3 项](../IMPLEMENTATION_PLAN.md#gd2-locator)已把服务归属缓存移入 Locator。Gate 发现旧端点缺席时，在首次发送前重查。若仍是不可达的旧主，按短期限复用该结果，并逐包核对最新端点。未绑定不缓存。[第 4 项](../IMPLEMENTATION_PLAN.md#gd2-binding)已为可变关联接入原子条件申请。两种静态 Actor 路由均由当前实例完成本地准入，是否省去 Router 由[整组入口](#send-scheduling)决定。

**条件申请与退出。** 本实例申请须已公布、允许新增（Work）且未被取消，在关闭准入处登记这次工作，等待权威操作和必要通知结束。Busy 可复用已有 Actor，拒绝新增申请和冷建。Hang、Shut 拒绝新业务。调用后的工作归外层 Actor、Task 或服务。[GD2 第 1 项](../IMPLEMENTATION_PLAN.md#gd2-outbound)已让后台任务借用所属实例的出站客户端并移除实体绑定等待与关闭扫描。保留关闭钩子登记期间的临时等待、实际工作计数及 Procedure 独立排水。

| 条件写结果 | 可据此采取的动作 |
| --- | --- |
| 明确未提交 | 未公布、准入拒绝或在提交前取消时不产生待清理记录 |
| 有权威应答 | 以返回的宿主为准。`created=true` 只证明获得该应答的脚本执行新建了关系。仅在能证明本次新增且仍有权释放时按条件回滚 |
| 已提交但结果未知 | 不宣布成功，不自动重投或按本实例身份撤销。保留已有关系，按业务所需事实核对后再决定 |

[EntityHost.BindLocal](../../internal/cluster/entityhost/host.go) 复用首次绑定脚本。首次执行写入后丢失应答，Redis 客户端重试可能返回 `owner=self, created=false`。不能据此推断申请前已有关系，也不能凭同一宿主推断有清理权。释放按本实例 ID 条件执行，同一实例内由调用方串行协调同一关联的申请、公布与撤销。重复进入、失败后恢复哪些业务资格，由项目编排。

<a id="completion"></a>
## 2. 通道与完成语义

### 2.1 谁需要结果（GD1-C）

旧 DRPC 的 17 个命令按下表迁移。按完成点选择通道，四类下行的普通与确认入口共用 [Gate 本地投递](../../internal/cluster/gate/delivery.go)。这些条目不规定 RPC 方法数量。

| 旧命令与使用方 | 目标职责及完成点 |
| --- | --- |
| Handshake · 通信双方 | [连接管理](#connection-lifetime)核验两端身份和版本，不产生业务回执 |
| Deliver · [Gate 上行](../../internal/cluster/gate/gate.go)、[生成的 Actor Tell](../../../txgen/gen/templates/protocol.go.tmpl) | 单向提交。通信层准确返回本地接纳或拒绝，Gate 决定如何处理未绑定的上行。客户端回复独立下行，内部 Tell 不回业务结果 |
| Trigger · 订阅连接事件的实例 | 单向通知。未订阅无需发送。现行首次 Bind 也可能产生 Reconnected，不能据此判断 SID 已恢复。Disconnected 只表示物理断开 |
| Push · [请求回复](../../internal/actorruntime/request.go)、[角色通知](../../../txgame/server/services/game/handler/role_system.go) | 普通走单向，回复定向原 Gate 和 CID。确认走 Unary，等待 Gate 接纳 |
| Multicast、Broadcast、Publish · [公开发送能力](../../internal/cluster/link/gate_client.go)、[批量验收](../../../txgame/server/services/gate/native_batch_test.go)及频道通知 | 普通按目标 Gate 提交，不返回远端人数。确认用 Unary 汇总已知接纳数与完整性。组播按目标集合处理，间接 UID 和指定 Gate 两条路径都要防止重复目标造成重复投递 |
| Bind · [Role.Enter](../../../txgame/server/services/game/handler/role.go) | Unary 核验原 CID、完成玩家绑定与权威 Gate 定位更新，发起方可立即用新定位。项目在 Ready 前等待成功，无需等事件处理或所有缓存同步 |
| Subscribe、Unsubscribe · [频道订阅](../../../txgame/server/services/game/handler/role_system.go)和[退订验收](../../../txgame/server/services/gate/native_login_lifecycle_test.go) | Unary 确认对应会话的订阅变更。拒绝旧 CID 操作，退订不撤销已入箱消息。多目标可能部分生效 |
| IsOnline · [在线核验](../../../txgame/server/services/gate/native_login_fixture_test.go)，供后续在线互动使用 | **保留 Unary**。按 UID 或指定 Gate 的 CID 观察查询时的物理映射。短断时 SID 可仍有效。区分明确无映射、无法定位与通信错误，换绑时旧视图可能过时。不能据此认定 Ready、终止 SID 或回收 Actor |
| GetIP · 风控及接入审计 | 保留受限的接入来源获取需求。原方法只读套接字对端，代理识别归可信接入方。取址限接入侧内部使用，[Conn](../../modules/gate/gate.go) 未公开地址，不在每帧附带 IP |
| Disconnect · 物理断链、顶号与封禁 | 保留按原实例和 CID 精确关闭的能力。区分发起关闭、连接实际退出、终止指定 SID 和项目禁止重登。[受管下行](../../../txgame/server/services/gate/downlink.go)只在接纳成功且指定断链时关闭原 CID。频道汇总不提供原 CID，不据此断链 |
| Stat · 在线统计与容量选择 | 保留本地物理连接及绑定 UID 计数。监控按自身口径采集，业务定义在线人数。容量与分配另议，不在登录热路径跨 Gate 求和 |
| Unbind · 换角色及退出 | 保留按原身份解除关联、释放 SID 资格及条件清理。退役仅按 UID 解除当前连接的远程操作 |
| GetState、SetState · 成员观察与维护 | 复用 Discovery、本地状态及授权的生命周期入口。Busy 不保证停止接入，业务通信不开放通用状态改写 |

**显式确认的依据。** [系统通知](../../../txgame/server/services/game/handler/role_system.go)按单播和频道接纳数回答 Delivered。[双 Gate 用例](../../../txe2e/tests/test_dual_gate.py)还核对退订后接纳为零和通知先于响应。实收样本无法证明零匹配。组播、广播沿用现有显式确认能力和相同的[批量结果](../api-reference.md#gate-commands)，不增加普通发送的等待义务。

**短断时的接收者。** 沿用[受管下行](../../../txgame/server/services/gate/downlink.go)的选择规则。按 User 或频道投递可进入短断保留的有效 SID，按 Conn 广播仅覆盖物理连接候选。原 CID 的迟到回复只能进入仍有效的原 SID，禁止改投新 SID。换 CID 后[旧 Ack 不得裁剪回放](../../../txgame/server/services/gate/network_pvp_delivery_test.go)。

GD3-C5 已核对 GetIP 至 SetState 的六个旧远程入口，无独立调用方。[接入地址、连接及用户计数、精确断链与条件解绑](../../internal/cluster/gate/gate_test.go)由接入侧本地处理。成员状态由目录读取，资格变更由本地宿主管理。内部能力不扩大 `gate.Conn` 的公开权限。

| 现有 RPC | 目标契约 |
| --- | --- |
| [Actor Call](../../modules/actor/call/call.go) | Unary 等方法执行结果，复用单邮箱及调用结算。指定实例的实体调用仍须核验实体。无实体的实例定向 RPC 按方法授权，无需创建 Actor。玩法负载与预占留给项目及 [Fleet / Allocation](0002-service-lifecycle.md) |
| [跨 Gate 会话控制](../../modules/msgq/admission_client.go) | TerminateLogicalSession 精确撤销旧 SID，不影响新登录。本地 InspectSession 直读权威许可。[远端接口](../../modules/msgq/proto/msgq.proto)仅提供原 SID 终止 |
| [Control RPC](../../modules/control/lifecycle.go) | 进程独立入口。Status 观察，Drain 发起，WaitDrained 等待交接。等待者退出不取消排水 |

### 2.2 失败、确认与重投

1. **提交和执行分开。** 定位、编码或本地入队失败可证明该目标消息未提交，定位本身可能已写归属。远端只有明确拒绝或确认跳过才可判未开工。业务返回错误仍可能已生效。同步调用在首次定位前确定期限，沿途继承更短期限。grpc-go 负责请求关联、期限传播和响应交付。取消能结束等待，不能证明远端未执行。发送后超时、断链、应答丢失或解码失败都可能结果未知，不自动重投，不撤销已开工业务。可靠工作沿用 [JetStream](../deployment/jetstream-tasks.md)。
2. **单播例外。** 普通投递仅在发送前有限重定位。按 UID 间接寻址的确认单播，仅当旧 Gate 明确因会话不存在而零接纳，条件失效后重查到不同 Gate，且仍有期限时，才可再提交一次。Unary 期间保留同一份只读帧直到调用结束。同目标保留拒绝。`ErrSessionChanged` 也可能包含部分跳过，不能直接当作零接纳。指定原 CID 的回复不改投。
3. **接纳数与完整性分开。** 确认指 Gate 委托的 SID 邮箱或适用的原生连接接纳。受管目标被拒绝后不回退到裸连接。累计 Ack 由客户端另行推进。保留已知接纳数，区分完整零匹配、完整成功、部分拒绝和含未知目标。各目标共用总期限，单个失败不主动取消其他健康目标，不重投整批。[错误回执](../../internal/cluster/gatecmd/receipt.go)保留部分接纳数，未知时零值也不能证明全部未入箱。
4. **上行反馈。** 合法来源的 Actor 缺失、未绑定或满载可经[现有错误出口](../../modules/actor/call/observe.go)尝试一次有界、非阻塞回复，保留原 Gate、CID、Seq 和 SID 隔离。项目定义错误码。共享接收路径不等待拨号或队列空位，不执行无约束项目回调。无可信回复目标、非法帧、未知路由或反馈自身失败只计数和回收。停服清队走 Discard，Call 仍结算。

<a id="wire"></a>
## 3. 通信头与业务序列化解耦

~~~text
单向帧    [公共头][命令所需投递字段][可选载荷]
业务载荷                           [业务 Route、请求 Seq 等][正文字节]
~~~

- **通信层**定义紧凑的二进制头。长度、命令和固定宽度字段按约定字节序及偏移读取，标志按位提取。按命令携带所需的 CID、UID、目标集合或频道等。按声明长度分配前先核对帧长上限，变长字段逐段校验边界后取用。握手核对两端实例，收端校验命令与投递方向。握手不充当业务回执。
- **路由与会话适配**读取必要的业务包头，沿用 Route、客户端请求 Seq 和 SID DownSeq/Ack 各自的语义。禁止为选择宿主或投递目标反序列化业务正文。连接事件可以没有业务正文。Gate 自己消费的登录、恢复和 Ack 控制消息仍由对应端点解析。
- **发送与消费端**按生成契约编解码正文。现有 [Tell 发送与接收](../../../txgame/server/gen/cmd/fightroom_handler.go)以及 [Gate 普通上行](../../../txgame/server/services/gate/control.go)说明了边界。通信内核只取得字节或分段缓冲，不依赖 BON、Protobuf、业务类型注册表或字段编号。Unary 的服务协议由其生成工具管理。

**GD4-C 确定的第一版协议。** [握手](../../internal/transport/oneway/handshake.go)先读 `TXGD` 四字节标识、版本 `1` 和方向。方向 `1/2/3` 依次为 Gate → Node、Node → Node、Node → Gate。请求依次带来源、预期目标实例 ID，应答带实际目标 ID，每个 ID 以大端 u16 标注非空字节长度。应答方向叠加 `0x80` 表示通过，`0x40` 表示目标不符。版本、监听端方向或目标不符均结束本代。握手只识别协议与目标实例，不能证明来源已获业务授权。拨号与握手共用本代期限，握手最多 3 秒，成功后不保留空闲读期限。

[单向帧](../../internal/transport/oneway/frame.go)的大端公共头为 `Length:u32 | Command:u8 | Flags:u8`。Length 不含自身。仅下行允许标志位 0 指示投递后断开，其他位必须为零。连接方向在握手时确定，逐帧核对命令。去掉 DRPC 请求序号。保留业务 Seq、SID 序号及现有 Trace 入口，普通帧不追加发送 Actor 或 Trace 字段。

| 方向 | 命令与编号 | 公共头后的字段 | 1 MiB 正文时的最大整帧 |
| --- | --- | --- | ---: |
| Gate → Node | Uplink 16 | CID、UID、完整客户端业务帧 | 1,048,611 B |
| Gate → Node | Trigger 14 | 事件 u8、CID、UID，无正文 | 23 B |
| Node → Node | Tell 17 | 目标实体、Route i32、Seq i32、原始正文 | 1,048,598 B |
| Node → Gate | Push 8 | 目标类型 u8、目标 ID、客户端业务帧 | 1,048,604 B |
| Node → Gate | Multicast 9 | 目标类型 u8、数量 u16、目标 ID 列表、客户端业务帧 | 1,572,878 B |
| Node → Gate | Broadcast 10 | 目标类型 u8、客户端业务帧 | 1,048,596 B |
| Node → Gate | Publish 11 | 频道字节数 u8、频道、客户端业务帧 | 1,048,851 B |

CID、UID 和目标 ID 占 8 B。组播最多 65,535 个 ID，频道最多 255 B。上行的 22 B 外头可复用客户端[预留区](../../internal/transport/packet/packet.go)。接收时先核对外长、变长字段及适用的内层帧头，上行与 Tell 分读固定头和正文，按正文长度取池。下行保留完整客户端业务帧交给 Gate。截断、非法方向或长度错误结束本代，部分读取的缓冲由读者回收。业务正文允许为空。事件无正文。客户端协议和 [BON 替代研判](../IMPLEMENTATION_PLAN.md#protocol-serialization)各自独立。

**验收方法。** 同一命令分别传送两组不同的不透明字节以及分段正文，核对身份、路由、顺序和正文逐字节一致，通信层不安装业务解码器。独立覆盖短读、连续多帧、长度越界、错误方向和不合法目标。正式 BON 全链路另验，不要求为本项引入第二种业务编码。

<a id="kernel"></a>
## 4. 单向内核的责任上限

**N1 是 GD 的单向通道实现选择。** 每条内部 TCP 连接的发送端使用一个有界 channel、一个常驻串行写协程和一个握手后监视断开的读协程。复用 Go 的拨号、网络轮询、连接期限、分段写和关闭能力。tx 管理实例资格、预算、顺序和资源归还。业务 Unary、独立 Control、客户端连接不使用这套发送调度。[N2 对照与决策依据](#component-evidence)保留在实验记录中。

<a id="buffer-ownership"></a>
### 4.1 按待写缓冲的来源决定所有权

| 实际交给发送端的内存 | 提交与归还 |
| --- | --- |
| 独立、只读且寿命足够的字节 | 直接持有并跨目标共享，生产者也不得改写。各目标单独构造头，写完解除引用，无须包装引用计数 |
| 可移交的池块 | 单目标独占移交。多个异步目标共享时，首次提交前按实际使用份数调用 [Buffer.Share(n)](../../internal/transport/buffer/buffer.go)，每份调用一次 `Release()`。没有接收者时由持有者直接释放 |
| 借用期短且无法移交的字节 | 在借用期内复制一次，随后共享只读副本。收端异步交付同样不能留用下次读取会覆盖的切片 |

每次提交接管一份使用权，拒绝当场归还。接纳后，写入返回或退役丢弃且不再访问时恰好归还一次。调用方超时、出队或开始写均不能提前归池。`net.Buffers.WriteTo` 会修改向量，保留原始归还依据，批次结束清除复用槽中的引用。按最终待写内存判断，即使正文已独立编码，后续封包仍可能换成池块。

<a id="send-scheduling"></a>
### 4.2 有界准入与即时发送

- **顺序。** 只在同一发送实例、目标实例、方向、连接代及稳定键内按实际成功提交顺序发送。每个目标使用稳定种子散列选槽，满载不绕行。上行和事件按 CID，普通单播按寻址类型和对应 CID 或 UID。内部 Tell 采用 **T1 + I0**，按目标实体选路，不传递发送 Actor 身份。普通组播、广播及频道发布向每个 Gate 独立提交，可轮转选槽，无跨批全序。
- **交付。** 同一 Actor 在邮箱中串行执行，连接事件与 Handler 完成无先后承诺。SID 按实际接纳顺序分配 DownSeq，业务拒绝可能先于较早请求的成功回复。原 CID 回复不改投，换 CID 后旧 Ack 不得裁剪新接入的回放。不同通道、连接代、寻址方式及并发 Unary 之间没有全序。强依赖由业务等待前置操作成功，例如先确认订阅再发布。
- **直接准入。** [D4](../IMPLEMENTATION_PLAN.md#gd4-d4) 在公布前按[整个 Node](../../internal/actorruntime/router.go)选择路径。[本地免查](#ownership)不自动授予直入资格。普通入口全部由框架以静态方法装配且没有 `PostRoute` 时，连接读者核验来源，按实体或本代玩家绑定查找并立即尝试入箱。只要有手写路由或后置处理，所有普通入口统一排队，避免后来者抢先入箱。事件按订阅独立处理。两条路径共用[交接点](../../internal/actorruntime/request.go)，成功后只有邮箱能执行或丢弃并归还请求。保留退出计数、Trace 与 Call 独立结算。
- **拒绝反馈。** [生成入口](../../../txgen/gen/templates/protocol.go.tmpl)只在装配时调用应用编码器。[框架](../../modules/actor/call/routes.go)复制常见准入错误的响应正文，编码失败则登记失败。可信上行入箱失败时按值补 Seq，向原 Gate、原 CID 非阻塞提交至多一次。来源不合法或内部 Tell 被拒绝时只计数。读者不执行业务 Handler 或项目错误回调，也不等待建连、写入或重投。
- **背压。** **Static** 将每目标 1,024 帧、8 MiB 按槽整除分摊。额度从接纳到最终归还，包含冷建连、队列、在途批次及未回收的旧代，换代不得倍增预算。满载立即拒绝，不等待空位、拨号或慢写。同槽共享压力，不同目标独立。
- **调度。** 冷、热发送共用一条队列。连接可写时首条立即发送，只顺带合并已就绪的帧，用 `net.Buffers.WriteTo` 分段写出。[单批上限](../../internal/transport/oneway/batch.go)为 64 帧、4 MiB，超出者按序留给下一批。超过批次字节上限的合法单帧独占一批。禁止等定时器、凑条数或字节才发。
- **结果。** 接纳和写完均为本地事实。部分写失败后结束本代，已交给网络的消息结果可能未知，不补发。无逐条回执、等待表或跨代恢复队列。区分提交、写入、远端准入、执行与结果交付，保留实例身份、失败计数及 Handler Trace。各消息上下文独立，不逐条记录高频日志。
- **[单向失败观测](../../../txgame/docs/design.md#消息投递与本地拒绝)。** 发送方区分本地提交拒绝 `send_rejected`、已接纳但未交给网络 `send_discarded` 和写入结果未知 `send_unknown`。向量写失败时按尝试写入的整批逐帧记未知，预取和队列余帧记丢弃。接收方独立记录解帧、准入与本地投递失败。

**装配与预算。** 每个服务实例从 [通信配置](../../modules/cluster/resources.go)取得 `connectionsPerTarget`，零值使用 4 槽，每槽 256 帧、2 MiB。按实际发送方向检查每槽能容纳最大合法整帧，增槽不扩总额。单批最多 64 帧、4 MiB，超过批上限的合法单帧独立写出。4 槽是隔离试验后的起点，不能由回环吞吐推出云端容量。D1 在启动时核对参数，D2 实现预算占用与归还，D3 接管流量。

**内存边界。** 逻辑发送额度不等于进程驻留内存，也无法限制接收端邮箱。B6 隔离试验中，32 份 1 MiB 的上行或 Tell 正文分读后，池块占用由约 64 MiB 降至 32 MiB。发送额度归零时接收侧仍可持有这些正文。当前复用邮箱准入，待有实例内存硬上限或真实积压证据后再评估接收字节限额，避免单个热点耗尽共享额度阻断健康实体。

[当前模板](../../../txgame/server/assets/release/runtime.yml)的 1 MiB 约束客户端正文。[SID 回放](../../../txgame/server/services/gate/downlink.go)正文还包含 8 B 下行序号与原 13 B 业务帧头，故单条业务正文最多 1,048,555 B，还须满足邮箱剩余预算。旧 DRPC 的 16 MiB 整帧上限不能直接替代上述任一限制。

<a id="connection-lifetime"></a>
### 4.3 连接代与实例资格

~~~text
首次接纳 → 写者异步拨号 → 登记可关闭的连接 → 限时核验预期实例
  核验通过 ┬→ 读协程阻塞等待断开
           └→ 写协程按序写帧

连接失效、有效目录确认摘除或换址、最终关闭
  → 封闭旧代准入 → 取消拨号、关闭套接字 → 等待读写退出、结清本代
~~~

1. **建连。** 复用 Discovery 和 Locator 解析出的目标，内核不保存 Actor 句柄。每个目标按槽按需建连，同槽首批并发提交共用本代拨号，按连接设期限和取消信号，独立于首条消息。拨号成功后先让退役方能中断握手，再核验身份。迟到的连接直接关闭。拨号失败、核验不符或超时均退役本代，核验成功后清除握手期限。
2. **断开。** 握手后保留 TCP 双向读写能力，业务帧只沿一个方向发送。接收端不主动半关闭写端。发送端用一次阻塞的单字节 `Read` 等待 EOF 或错误，意外反向数据也结束本代。EOF 按本协议约定触发退役，TCP 半关闭本身仍可能允许继续写入。此机制不做心跳，不承诺静默失联的发现时限。断链仅结束该连接，目录仍允许时后续新提交可建新代，不修改实体归属或触发节点退出。
3. **换代。** [有效目录](../../modules/discovery/directory.go)确认摘除、同址换实例或同实例换址时，在实际准入处封闭旧句柄，再发布本地通信视图。物理关闭可在发布锁外异步完成。旧帧不交给新代，迟到清理只移除仍指向自身的记录。排水或目录暂时失效不作为摘除证据。[发送器](../../internal/transport/oneway/sender.go)在目录失效时暂停新增提交，保留现有连接及已接纳的工作。有效目录恢复后，未变目标继续复用原句柄。确认摘除后即使同一实例重新登记，旧句柄也不再可用，未归还的额度仍按实例和槽核算。
4. **收尾。** 关闭须能中断拨号、握手、阻塞读和慢写。最终等待所有代，包括已移出目录但尚未回收的连接，核对待归还使用权和额度归零。单条连接退役不承担业务排水。

**退出按依赖排序。** 先关闭新工作准入，已开始的 Handler、已接纳 Procedure 和待写数据按 [EC-08](../engineering-conventions.md#ec-08) 收尾。未开工的普通消息可丢弃，Call 仍须结算。保留已接纳工作需要的下游能力，待在途操作结束对 Gate、邮箱和其他依赖的访问后再释放它们。在正常退出期限内让业务 Unary 宿主交付剩余响应，再取消触发强停的根上下文。只延后宿主停止无法弥补 Provider 已关闭。超时或持久化失败沿用既有失败收尾，不报告正常交接。

<a id="retain"></a>
## 5. Due 吸收阶段保留清单

以下保留迁移前的目录和名称，用于追溯 [Due 修复与测试](../due-fork-retention.md)、[A4-F 应用基线](../acceptance/actor-runtime-a4-f-20261218.md)和[构建依赖闭包](../IMPLEMENTATION_PLAN.md#due-absorption)。迁入范围见 [ADR 0005 的迁移分类](0005-due-absorption.md#scope)。

~~~text
due-for-tx/
├── cluster/{gate,node,client}     Gate 委托、Actor 单邮箱、路由、退出计数及客户端接入
├── internal/{link,transporter}    定位与投递，含当时仍在使用的 DRPC 收发和请求响应
├── transport/grpc                 现有 Mesh 注册、调用、定向连接和收尾
├── registry/etcd、locate/redis    登记、Watch、首次绑定与条件清理所需能力
├── network/{ws,kcp,tcp}           WS、KCP 及测试实际使用的 TCP 依赖
├── crypto/rsa                     KCP 服务端和 txbot 共用的独立子模块
└── core、packet 等                缓冲池、分段与头部预留、端点、包头及共用依赖
tx/
├── internal/framework、server     容器装配、进程身份、服务启动、排水及持久化顺序
├── modules/{actor,msgq}           方法准入、归属、SID、Ack、回放与订阅
├── modules/{rpc,control}          现有业务宿主与独立运维入口
└── internal/discovery/membership   原独立模块的注册与注销回归
txgen/{gen/templates,tests}        Actor 与协议模板、原生夹具及临时生成包编译
txgame/server/                     应用装配、登录恢复、生成产物、拆分与组合部署回归
txbot/                             客户端、WS、KCP、握手及互通取证
~~~

迁移按实际依赖保留了生命周期钩子、编解码、握手、日志和观测接线等能力及回归用例。无调用的插件和隔离原型未纳入正式构建。

[DA4-B4b](../acceptance/due-absorption-da4-b4b-20261220.md) 已将物理接入、UID 绑定及会话委托迁入 [Gate](../../internal/cluster/gate)，将独立拨号与安全握手迁入 [Client](../../internal/transport/client)。SID、累计 Ack 和回放继续由 [msgq](../../modules/msgq) 管理。

[DA4-B4c](../acceptance/due-absorption-da4-b4c-20261220.md) 已迁入 [Node 与 Actor](../../internal/cluster/node)。迁入时使用 DRPC 共享 Router、单邮箱和 Mesh 定向调用。迁入时 Link 按绑定增减 Node 等待计数。[GD2 第 1 项](../IMPLEMENTATION_PLAN.md#gd2-outbound)已解除这项耦合，保留本地位置缓存与 Redis 权威归属。

[DA4-C](../acceptance/due-absorption-da4-c-20261220.md) 已将正式入口切换到 tx 内核，[DA6](../acceptance/due-absorption-da6-20261220.md) 已验证无旧仓构建和跨进程运行。通信替换由 GD 分批实施。

**旧版反例。** C3-A 在旧 DRPC 复现满载关闭阻塞，C4-B1 复现按 UID 确认推送超时后过早归还正文、定位未变掩盖拒绝。[DA4-B3](../acceptance/due-absorption-da4-b3-20261220.md) 已在 Due 工作副本修复两处问题，并在 tx 传输层复验满载关闭及在途正文所有权。[DA4-B4a](../acceptance/due-absorption-da4-b4a-20261220.md) 已在迁入的 Link 上复验 UID 重定位与写者暂停。当前[单向写入与退役](../../internal/transport/oneway/generation_test.go)及 [UID 确认反馈](../../internal/cluster/link/gate_test.go)分别验证对应的所有权与交付边界。

<a id="remove"></a>
## 6. 正式重构后的删除清单

[GD3-C5 联合验收](../acceptance/cluster-communication-gd3-c5-20261226.md)已验证业务 Unary 替代路径。旧 Mesh 注册、拨号、监听、裸地址入口与 DRPC 请求应答设施已删除。[D3](../IMPLEMENTATION_PLAN.md#gd4-d3) 已用 [OneWay](../../internal/transport/oneway/) 接替剩余单向收发，[D5 联合回归](../acceptance/cluster-communication-gd4-d5-20261226.md)后已移除旧 DRPC 包。线上没有旧协议回退入口，部署边界见[同版交接](#cutover)。[D1](../IMPLEMENTATION_PLAN.md#gd4-d1) 已将成员状态收归[发现模块的成员定义](../../internal/discovery/membership/state.go)，目标类型、事件和投递上限收归 [OneWay](../../internal/transport/oneway/types.go)。现有公开别名沿用同一组值。旧握手身份 Kind 随旧协议退出。

| 可删除的旧机制 | 替代与删除条件 |
| --- | --- |
| DRPC 通用 Call、调用序号生成、`pending`、逐请求等待与超时关联、回执编解码、应答写队列及跨连接回执缓存 | 需要结果的命令逐项迁至 Unary 或确认无受支持调用方。验证部分成功、拒绝、超时、迟到、取消及关闭。保留客户端请求 Seq、SID 序号、Actor 结果结算及可靠任务确认 |
| 旧连接池、同步等建连、整组预拨、主动重连、旧代队列与冗余状态 | [握手与同址换代](../../internal/transport/oneway/sender_tcp_test.go)、[退役与满载关闭](../../internal/transport/oneway/generation_test.go)已验证。保留必要的连接存活检测、读写退出与新提交建连能力 |
| 旧握手、心跳与配套空闲读超时、请求号槽、Deliver 复合帧、旧命令编解码及收发分派 | 新帧在两端共同切换，验证长时间空闲、断开感知、分段、大小边界、普通上下行、Tell 和事件。不得据此移除投递字段、业务包头或客户端协议 |
| 重复的业务 RPC 服务端启动、监听、注册和关闭接线，重复的发现及拨号适配 | 各实例复用同一套宿主装配代码，独立持有资源。按方法验证实例定向、生成代码、连接回收、Trace、服务组合与排水。只删已被接管的部分，保留实例定向业务调用、会话控制与独立 Control |
| 静态 Actor 入口的共享 Router 二次排队 | D4 沿用装配期已解析的方法，符合条件的 Node 不再分配普通队列。混合入口继续排队，事件按需保留 |

早期 C5-B 只覆盖 Bind、Subscribe、确认 Push 与 Publish。现行替代契约见[完整命令表](#completion)。实体缓存和关闭扫描按 [GD2 前置条件](../IMPLEMENTATION_PLAN.md#gd2)单独收敛。

**观测命名。** 业务一元调用统一使用 [Unary 观测](../api-reference.md#unary-rpc)。进程开关为 `--metrics-unary`，Actor 远端调用使用 `channel="unary"`。底层 gRPC 指标沿用原有名称。告警和仪表盘与服务同时切换，不注册旧开关或双写标签。发现字段、监控查询及真实调用的核验结果见 [GD5-E 复验](../acceptance/cluster-communication-gd5-e-20261227.md)。

<a id="cutover"></a>
### 6.1 新版部署与同版交接

[GD5-D4 复验](../acceptance/cluster-communication-gd5-d4-20261227.md)只覆盖新版。服务、配置和工具使用同一版，首次部署使用独立环境。不混用不同内部协议，不双写登记或自动降级。滚动发布另属生命周期专项。

- **定位空间。** [txgame](../../../txgame/server/internal/config/model.go) 在部署配置的原始发现前缀后追加 `/locator`。同一环境的服务和探针共用定位 Redis 路由与前缀。[实体归属、Gate 绑定、变更通知](../../internal/cluster/locator/locator.go)和[正常退出证明](../../modules/cluster/locator.go)使用这一个前缀。etcd 成员目录、发号键和 Fusion 调度键保持独立。
- **数据边界。** 不读取、复制或清理旧 `/due` 数据，不交付前缀迁移或跨版本回退工具。空定位空间会将已有实体当作首次分配，不能靠更改前缀接管存量集群。[GD5-C 往返记录](../acceptance/cluster-communication-gd5-c-20261226.md)仅适用于当时共用原前缀的两套制品。
- **同版换代。** 在同一份新版数据上完成排水、必要写回、正常退出确认和登记撤销。核对进程 Drained，旧进程停止后再启动后继实例。清理旧归属仍须[有效目录中原实例缺席、退出证明齐全且按旧值解绑](../../modules/actor/location/location.go)。启动失败按原契约回滚，交接失败时保留现场，不切空前缀绕过检查。
- **连续性。** 保留 Fusion、Dirty Index、可靠任务及消费状态。会话[许可记录](../../modules/msgq/session_redis.go)仍由 [Lua 按原始字节比较](../../modules/msgq/scripts/compare_admission.lua)。核对退出后的票据水位、原 SID 失效和 [etcd 发号修订](../../sessionid/etcd.go)连续性。

<a id="evidence"></a>
## 7. 取舍与证据

### 7.1 C5-E · 通道划分

按 [EC-01](../engineering-conventions.md#ec-01) 分开判断可用性和择优。GD 与 SD 均满足已测的本机负载。选择 GD 的依据是普通消息的单位资源开销、已有分段缓冲可复用，以及自研范围限于单向通道。两组都需要实例寻址、有界发送、单写者、即时合批、缓冲生命周期与业务准入。需要结果的操作均受益于 grpc-go 的维护与升级。

| 同口径样本 | GD | SD 分离部署 |
| --- | ---: | ---: |
| 1 KiB，每秒 2,000 条，四轮各 2 秒，窗口内实收 | 16,000 / 16,000 | 16,000 / 16,000 |
| 同档发起至实收 P99 / 进程 CPU 每条 | 81.5 / 85.3 μs | 134.1 / 203.0 μs |
| 同档新增堆分配 | 18.7 B/条 | 3,094.6 B/条 |
| 混合窗口 32 的 Ping 往返/s 中位数 | 16,489 | 14,874 |
| 同窗口含其他操作的分配 / Ping 往返 | 7,106 B | 8,807 B |
| 24 条独立数据连接，双端合计新增 goroutine / FD | 72 / 48 | 288 / 48 |

**保留反证。** 混合吞吐有波动，GD 在 12 对中有 9 对更高，分配量 12 对均较低。SD 可以复用 HTTP/2 流控、外层协议生成和数据监听，组合部署中少两个 FD。C5-D 的 SD 额外复制正文，接收端也有 Protobuf 解码分配。结果只适用于该组合。如果非 Go 节点直接接入数据面、维护自定义帧的成本或目标环境证据改变取舍，可复核 SD。SD 分离部署可独立停流，共用 Server 的原型则依赖实验性 `InTapHandle`，两者都不作为运行时备用开关。

**其他路线。** 合批 Unary 在维持单路顺序时需处理批次等待，单向投递无需承担结果关联。统一自研 DRPC 会重新承担已由 Unary 覆盖的调用机制。Kitex、tRPC-Go 等提供了可参考的分层。C4-D2 的 Netpoll、tnet 组合可接入 Actor，仍需处理目标退役和资源边界，且有本机验证限制。现阶段使用 Go 标准库和已有 grpc-go，未增加网络依赖。若重评，按[成熟依赖替代评估](../architecture_audit_standard.md#成熟依赖替代评估)比较完整组合及目标平台。

**证据范围。** 2026-12-19 的隔离样本基于 tx `87719c5`、Due `41ca232c`、txgame `175bdf8`、txgen `7e57011`，Go 1.27.0、darwin/amd64，应用测试二进制使用 grpc-go v1.83.1。工作区归档位于仓库外 `tx-artifacts/`，复核下列目录的 README 与原始记录。

- `c3-a-20261218`、`c4-b1-20261219` 至 `c4-b3-20261219` 分别保留旧路径反例、定位及所有权、退役和局部顺序。不同阶段的原型证据不能相互替代。
- `c4-d3-20261219`、`c5-b-20261219`、`c5-c2-20261219` 覆盖静态准入、命令完成、绑定缓存、组合部署与关闭窗口。仅将绑定移回 Gate 的对照中，Game 仍可能命中旧定位。先关闭 Network 的对照中，即便宿主仍在线，Provider 也可能无法接纳。
- `c5-d-20261219/RESULTS.md`、`PACED.md` 与 `logs/profiles/` 区分六轮交错、定速复核与分配画像。使用真实回环 TCP，混合链路含 WebSocket、Redis、etcd 和登录夹具。双方及发生器同进程。契约回归普通和 race 各 60 次顶层执行，另有补充用例。原型额度、连接数和批次上限不进入默认配置。

<a id="component-evidence"></a>
### 7.2 C6 · 单向基础设施

**N1 保留显式队列、向量合批和每条内部连接的读写协程。** N2 采用 CloudWeGo Netpoll v0.7.2 的单分片 `mux.ShardQueue`、`LinkBuffer`、`Flush` 和 `TCPConnection.SetOnDisconnect`，可把热队列、调度、合批与断开通知交给库，省去每连接常驻读写协程。以下为 2026-12-19 本机回环证据，原始日志与汇总在工作区 `tx-artifacts/c6-c{1,2,3}-20261219/`。

| 取舍 | 隔离观察与判断 |
| --- | --- |
| 缓冲来源 | C6-C1 的 1 KiB 独立 BON 字节直接传递每源条省约 80 B 和一次包装分配。四目标池块共享与每源条复制一次的分配分别为 3.7 和 1,029.3 B。按来源移交，通道无需新增通用引用计数组件 |
| 写者与调度 | C6-C2 的 1 KiB 池块、单目标、窗口 64 下，N1 / N2 每源条新增分配 0.8 / 190.3 B。仅发一条后每连接对增量堆约 64.7 / 13.4 KiB，经历 1,024 条积压并排空后约 67.3 / 136.6 KiB。N2 主动清空帧指针的补测降至 80.7 KiB。按需启动 Go 写者能省空闲协程，队列仍在，稀疏发送还要反复启动 |
| 断开感知 | C6-C3 无监视对照中，对端关闭后 N1 仍有 12 次提交和本地写入成功。加读者后 48 对连接的进程增量中位数相比无监视组多约 23 KiB 堆和 96 KiB 栈。两组启用监视后均能在无新投递时回收已收到断开信号的连接。成本按内部连接数评估 |

**维护边界。** N2 多分片取出顺序可能变化，`Add` 无拒绝结果，队列 `Close` 返回时最后一次 `Flush` 仍可能未结束。限额、在途归还和退出等待仍需 tx 协调，冷拨号适配与具体类型回调增加升级复核点。选择 N1 主要依据写入完成点清晰和高频投递分配较少。[N2 在本机换代时的失败](../IMPLEMENTATION_PLAN.md#c6-c)单列，不外推到其他平台。若内部拓扑变为大量轻载连接，或组件能连同准入与完成管理一起接管，可重新比较。N2 不作为运行时开关。

本记录未证明最终帧、全量命令、真实多进程关闭与持久化、观测接线、跨语言互通或[两万玩家大厅容量](../client-protocol-txbot-plan.md#lobby-capacity)。正式验证及切换顺序见[实施计划](../IMPLEMENTATION_PLAN.md#communication-cutover)。
