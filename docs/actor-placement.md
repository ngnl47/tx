# Actor 归属与定位

实体归属独立于服务登记和 Actor 实例。Locator 记录实体属于哪个服务实例，服务发现提供该实例的端点，接收方决定是否允许执行。

```text
tx/
├── internal/actorruntime/          # 本地实例、单邮箱、执行准入和退出等待
├── internal/discovery/membership/  # 通信成员视图和订阅，受管实例借用发现目录
├── internal/cluster/
│   ├── entityhost/                 # 将本机条件绑定纳入执行准入和退出等待
│   ├── locator/                    # Redis 权威归属与实例内按需路由缓存
│   ├── link/                       # 按服务路由与实例 ID 选择通信端点
│   └── node/                       # 单向 Actor 接收入口及有序分派
├── modules/actor/
│   ├── location/location.go        # 首次绑定、正常退出确认、旧绑定条件清理
│   ├── lifecycle/entities.go       # 既定宿主的冷路径核验与本地激活入口
│   └── call/call.go                # 内部 Call 的完成关联
├── server/cmod_locator.go          # [L3] 实例独占定位资源，按声明借用
├── server/cmod_actor_runtime.go    # [L3] 实例独占 ActorRuntime，负责执行生命周期
├── server/cmod_entity_host.go      # [L3] 实体承载声明、条件绑定和正常退出交接
├── server/cmod_oneway.go           # [L3] 定向投递与可选 Actor 接收入口
└── modules/discovery/              # [L2] 运行身份、实体承载资格、通信端点与统一租约
```

## 首次绑定与后续调用

全局实体 UID 不重复。同一 UID 的不同 Actor Kind 可共享同一服务实例的归属，邮箱仍各自独立。同机与跨机采用相同业务流程，不通过同机检测直接修改其他实体的 GD。

**实体承载资格由服务声明。** [`entity-host`](../server/cmod_entity_host.go) 把本实例的条件绑定与退出交接关联起来，受管服务[公布](../internal/framework/publication.go)时才写入 `entityHost`。单独运行 Actor，或同时启用 Locator、Discovery 和 Unary，均不能代替这项声明。见[装配对照](../server/locator_test.go)。

```text
Gate        OneWay + Locator                 接入和转发，不承载实体
Game / Pvp  EntityHost + OneWay 接收入口     承载实体，接收上行和 Tell
Sched       EntityHost + Unary               承载实体，不接收单向消息
```

上图只列区别。三个实体宿主均使用本实例的 ActorRuntime 和 Locator。[Sched 验证](../../txgame/server/services/sched/communication_test.go)表明，实体承载资格与单向接收地址可以独立存在。

发起方先确定实际宿主，再定向发送请求。首次缺失时从同服务已公布、明确声明 `entityHost` 且处于 Work 的实例中选择，通过 Locator 的 `BindNodeIfAbsent` 原子返回获胜实例 ID。并发请求沿用同一获胜归属，已有绑定不随成员数变化重新散列。

服务启动期间，本地 Actor 可执行准备工作，但 [EntityHost.BindLocal](../internal/cluster/entityhost/host.go) 不能提前建立本机归属。本进程所选服务启动、本地准入及输入准备成功后，宿主才[整批公布 Work](../internal/framework/server.go)。[启动失败回滚](../server/node_startup_test.go)不向远端暴露本批候选，也不为失败实例签发正常退出证明。公布后仍可能发生运行期状态变化，发起方的候选快照无法保证目标在投递时仍接纳请求。[目标侧分配门禁](adr/0002-service-lifecycle.md#allocation-contract)保留在后续设计阶段。

Role actor 负责建房意图校验、选择 Pvp 实例并通过内部 RPC 建房。房间是否存在、玩家能否加入由房间业务判断。玩家进入绑定与房间实体归属分开。

大厅通过 `FightRoom_Current` 按需查询。Role actor 按房间 ID 调用 Room actor 的 `Membership`，由 Fightroom 返回成员与对局快照。战斗状态和终局走绑定的 KCP 连接。大厅短断、直接登出与战斗连接各自独立，详见 [R2](IMPLEMENTATION_PLAN.md#r2)。

## 按实体 ID 调用

发起方的装配层决定能否首次绑定。服务端生成的 `Actors.WithResolver` 接收 `location.Resolver`，业务只传目标实体 ID、调用上下文和 DTO。根接口的 `@route service` 决定内部逻辑服务，方法级客户端路由不影响该选择。创建引用不查询，复用引用不会复用上次的实例 ID。

```text
Fightroom(roomID).Membership(ctx, req)       → 定位已有归属 ─┐
FightroomAt(instanceID, roomID).Create(…)    → 指定宿主 ─────┴→ 按实例借用 Unary 连接 → Room actor
```

生成方法先检查请求和对应发送能力。Call 缺少 Unary 客户端或 Tell 缺少发送函数时直接返回错误，不触发首次绑定。按实体调用时只执行一次装配方的定位器。指定宿主时跳过定位器。两种入口都要按实例 ID 在本地目录查端点，冷建连接后复核该代，接收方仍核验目标与冷激活权限。

生成引用将宿主定位失败、调用 gRPC 前无法借到目标连接返回为 `*location.ResolveError`。用 `errors.As` 识别阶段，`errors.Is` 检查原始原因。它只证明本次业务请求未发送，之前的绑定可能已成功。远端返回同码同文错误也不能据此清理。入房前已有业务占位时，定位失败可按操作号撤销本次占位。发送后超时则保留占位，后续查询成员资格，不重发 Join。

| 定位入口 | 已有归属 | `create=false` | `create=true` |
| --- | --- | --- | --- |
| `location.Authority.Resolve` | 查 Locator 后按实例 ID 核对 Discovery 中的服务、承载资格与状态 | 可按正常退出确认清理旧绑定，禁止新建 | 缺失时原子竞争，使用 Locator 返回的获胜实例 ID |
| `location.Resources.Resolve` | 借用调用方显式提供的 `location.View`，归属和端点均可用时直接返回 | 只查，不改写绑定 | 本地缺失时转交 Authority 核验，获胜宿主还须在本地视图可见 |

[location.View](../modules/actor/location/location.go) 只要求 `LocateNode` 和 `HasNode`。条件清理由 `Authority` 通过 `Bindings.UnbindNode` 执行。仅提供 Unary 的实体宿主不会出现在单向接收名单中，因此 Sched 等宿主按 Discovery 的实体资格定位，不能从 `OneWay.HasNode` 推断是否可承接实体。

首次分配与接管共用权威判断。不能用本地成员缺席代替有效目录核验。普通客户端经 Gate 的转发、KCP 直连和本地投递均不走这条内部寻址路径。

### 普通投递与本地准入

[RouteNode](../internal/cluster/locator/route.go) 仅缓存实际访问的服务归属。同一服务实例内，同键重叠的冷读共享一次查询，等待者可独立取消。绑定通知只让冲突的条目或查询失效，不把通知内容当作权威值。已观察到换主时，迟到的旧值或空值不能交付，最多再查一次。首次分配和获准冷激活直接查权威归属。

[接收侧](../internal/cluster/node/router.go)对静态 Actor 由[直接入口和有序 Router 共用的准入逻辑](../internal/actorruntime/request.go)查找本代实例。稳定归属按实体 ID 查找，执行期间不强制换主。可变关联按 UID 查找本地已公布的绑定，仅有 Redis 归属不能入箱。普通上行和 Tell 找不到实例时不激活，入邮箱时还要通过停止检查。非 Actor 有状态路由仍查归属。见[关联的公布与撤销](design.md#binding-publication)。

### 权威定位如何判断能否换宿主

[Authority.Resolve](../modules/actor/location/location.go) 按下图处理本次调用。第一步查绑定，第二步取当前成员快照。任一步查询失败都返回错误。

```text
Locator(uid, service) → Discovery.EntityTargets(service, owner)
  ├─ 目录失效 → 保留原绑定，返回错误
  ├─ 已绑定且宿主仍在
  │    ├─ 同服务、可承载且 Work → 沿用实例 ID
  │    └─ 其余情况 → 拒绝，不清理
  ├─ 已绑定且有效目录确认旧实例缺席
  │    ├─ 缺少正常退出确认 → 拒绝接管
  │    └─ 已确认 → 按旧实例 ID 条件解绑 ─┐
  └─ 尚未绑定 ───────────────────────┤
                                     ↓
                            本入口允许首次绑定？
                              ├─ 否 → 返回无归属
                              └─ 是 → 筛选同服务可承载的 Work 实例
                                       → BindNodeIfAbsent
                                       → 使用实际获胜实例 ID
```

**旧绑定如何清理。** 下段只在有效目录按 ID 确认原宿主缺席后执行。同址的新实例有独立 ID，不能沿用原身份。两个请求同时恢复，同伴可能已经绑定新实例，因此解绑必须带上读取到的 `owner`。无候选时不建立绑定。

```go
if err := requireExit(ctx, a.Exits, owner); err != nil {
	return "", err
}
if err := a.Bindings.UnbindNode(ctx, uid, service, owner); err != nil {
	return "", err
}
```

**如何授予权限。** 调用方只在装配时选择策略。已有房间走 [Existing](../../txgame/server/internal/routing/resolve.go)，即使旧绑定已清理也不为原 RoomID 重新选址。允许准备角色的 `PrepareGame` 还会先核对目标服务名。

```go
func Existing(a location.Authority) location.Resolver {
	return func(ctx context.Context, uid int64, service string) (string, error) {
		return a.Resolve(ctx, uid, service, false)
	}
}
```

## 退出与旧绑定清理

进程关闭先关外部准入并排空已领取的可靠任务，再等 [ActorRuntime 的已接纳工作](../internal/actorruntime/runtime.go)、服务后台任务、在途响应、Procedure、服务收尾与必要写回。正在申请的 `BindLocal` 需要等本次操作结束。存量实体归属不占退出计数，关闭不扫描归属缓存或批量删除 Redis 中的 UID 绑定。

全部成功后，各[实体宿主](../server/cmod_entity_host.go)通过本实例 Locator 记录正常退出。[进程宿主](../internal/framework/drain.go)收齐全部证明后才撤销发现租约，一次移除本进程的登记。证明失败保留登记和已完成进度，撤租失败只续做撤租。独立登记仍由原所有者注销。Stop 阶段释放通信与存储资源。

后续请求发现旧实例 ID 已摘除时，须读取正常退出确认；已确认才按旧实例 ID 条件解绑，再竞争首次绑定。缺席、暂时不可达、确认查询失败均不能解释为允许接管；异常节点接管后置。条件解绑不得删掉其他请求已建立的新归属。

[Gate 发送前](../internal/cluster/link/node_client.go)若发现缓存指向的端点缺席，先重查归属，再按最新路由核对目标。Redis 仍指向缺席实例时，短暂复用这次核验结果，期间每包仍能发现该实例端点恢复。未绑定不缓存，消息发出后不重投，也不按其他实例是否空闲自动改派。

## 保留与删除

保留 JetStream 可靠任务、SID/CID/Ack、原 SID 短断回放、Procedure、EntityCache 与 WriteBack。通信 Actor 卸载不删除 Locator 绑定，也不销毁房间业务实例。

旧 `CModActor`、`NewType`、Slot SPI、PlacementQuery、激活 Probe/Ensure/Retry、NATS 归属失效通知及 `txctl create-slot/promote-slot/prepare-handoff` 已删除。当前容量调度后置，不恢复 assignment 配额或另一套目录。

现行接线见 [API 参考](api-reference.md#actor-communication)。[N2 证据](acceptance/due-n2-capability-evidence.md)和 [N3 总表](../../txgame/docs/acceptance/n3-entry-map.md)保留对应历史阶段的验收边界。
