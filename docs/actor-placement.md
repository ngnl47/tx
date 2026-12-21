# Actor 归属与 Due 定位

N2 已删除旧 Slot、Generation、MainServerID 分组放置及其控制面。当前正式链路复用 Due Registry、Locator 和原生 Actor，不保留旧宿主或兼容入口。

```text
tx/
├── modules/actor/                  # [L2] Due 增强，不维护第二套邮箱或成员目录
│   ├── location/location.go        # 首次绑定、正常退出确认、旧绑定条件清理
│   ├── lifecycle/entities.go       # 原生 Actor 按需创建、显式销毁与关闭排水
│   └── call/call.go                # 内部 Call 的完成关联
├── server/cmod_node.go             # [L3] 服务级 Node 装配、完整关闭与退出登记
└── modules/discovery/              # [L2] 进程成员、公开端点与发号依赖

Due Registry                       # Node 的 NID、地址、状态
Due Locator                        # UID + 服务名 → NID；绑定与成员租约分离
Due Node / Actor                   # Route 分派、串行执行与原生生命周期
```

## 首次绑定与后续调用

全局实体 UID 不重复；同一 UID 的不同 Actor Kind 可共享同一服务 Node，邮箱仍各自独立。取消 MainServerID 共节点规则，同机与跨机采用相同业务流程，不通过同机检测直接修改其他实体的 GD。

发起方先确定实际宿主，再定向发送请求。首次缺失时从同服务的 Work 候选中选择，通过 Locator 的 `BindNodeIfAbsent` 原子返回获胜 NID。并发请求沿用同一获胜归属，已有绑定不随成员数变化重新散列。

服务启动期间，本地 Actor 可执行准备工作，但 [BindLocal](../internal/cluster/node/view.go) 不能提前建立本机归属。全部服务启动、本地准入及输入准备成功后，宿主才[整批公布 Work](../internal/cluster/node/server.go)。[启动失败回滚](../server/node_startup_test.go)不向远端暴露本批候选，也不为失败实例签发正常退出证明。公布后仍可能发生运行期状态变化，发起方的候选快照无法保证目标在投递时仍接纳请求。[目标侧准入](adr/0002-service-lifecycle.md#allocation-contract)保留在后续设计阶段。

Role actor 负责建房意图校验、选择 Pvp node 并通过内部 RPC 建房。房间是否存在、玩家能否加入由房间业务判断。玩家进入绑定与房间实体归属分开。

大厅通过 `FightRoom_Current` 按需查询。Role actor 按房间 ID 调用 Room actor 的 `Membership`，由 Fightroom 返回成员与对局快照。战斗状态和终局走绑定的 KCP 连接。大厅短断、直接登出与战斗连接各自独立，详见 [R2](IMPLEMENTATION_PLAN.md#r2)。

## 按实体 ID 调用

发起方的装配层决定能否首次绑定。服务端生成的 `Actors.WithResolver` 接收 `location.Resolver`，业务只传目标实体 ID、调用上下文和 DTO。根接口的 `@route service` 决定内部逻辑服务，方法级客户端路由不影响该选择。创建引用不查询，复用引用不会复用上次的 NID。

```text
Fightroom(roomID).Membership(ctx, req) → 定位已有归属 ─┐
FightroomAt(nid, roomID).Create(ctx, req) → 指定宿主 ─┴→ 定向 RPC 一次 → Room actor
```

没有定位器或宿主为空时拒绝发送。定位阶段失败返回 `*location.ResolveError`，可用 `errors.As` 识别阶段，`errors.Is` 检查原始原因。入房前已有业务占位时，定位失败可按操作号撤销本次占位。发送后超时则保留占位，后续查询成员资格，不重发 Join。

| 定位入口 | 已有归属 | `create=false` | `create=true` |
| --- | --- | --- | --- |
| `location.Authority.Resolve` | 直接查 Locator 和 Registry，核对服务名及 Work 状态 | 可按正常退出确认清理旧绑定，禁止新建 | 缺失时原子竞争，使用 Locator 返回的获胜 NID |
| `location.Resources.Resolve` | 借用 Due Node 的本地视图 | 只查，不改写绑定 | 可条件清理并竞争，获胜宿主还须在本地视图可见 |

两者共享退出确认、候选筛选与原子绑定逻辑。只有旧宿主已摘除且确认正常退出才允许清理。接收侧仍核对当前归属。普通客户端经 Gate 的转发、KCP 直连和本地投递均不走这条内部寻址路径。

### 权威定位如何判断能否换宿主

[Authority.Resolve](../modules/actor/location/location.go) 按下图处理本次调用。第一步查绑定，第二步取当前成员快照。任一步查询失败都返回错误。

```text
Locator(uid, service) + Registry(Node)
  ├─ 已绑定且宿主仍在
  │    ├─ 服务匹配且 Work → 沿用 NID
  │    └─ 服务不符或非 Work → 拒绝
  ├─ 已绑定但宿主已摘除
  │    ├─ 缺少正常退出确认 → 拒绝接管
  │    └─ 已确认 → 按旧 NID 条件解绑 ─┐
  └─ 尚未绑定 ───────────────────────┤
                                     ↓
                            本入口允许首次绑定？
                              ├─ 否 → 返回无归属
                              └─ 是 → 筛选同服务 Work 候选
                                       → BindNodeIfAbsent
                                       → 使用实际获胜 NID
```

**旧绑定如何清理。** 下段在已遍历成员、仍未找到原宿主时执行。两个请求同时恢复，同伴可能已经绑定新 NID，因此解绑必须带上读取到的 `owner`。无候选时不建立绑定。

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

进程关闭先关准入、排空已领取可靠任务，再等完整 Node.Close、Procedure、最终写回及服务收尾。全部成功后由 [Node 宿主](../server/cmod_node.go)通过 Cluster 登记正常退出，再 Destroy/注销。`ReleaseNodeBindings` 只释放本地关闭等待，不批量删除远端 UID 绑定。

后续请求发现旧 NID 已摘除时，须读取正常退出确认；已确认才按旧 NID 条件解绑，再竞争首次绑定。缺席、暂时不可达、确认查询失败均不能解释为允许接管；异常节点接管后置。条件解绑不得删掉其他请求已建立的新归属。

Gate 的旧端点缓存修正沿用 Due：发送前找不到旧 NID 端点时，条件清缓存并重定位一次；有效则完成当前请求的首次发送。消息已经发送后不重投，不根据成员缺席自动改派。

## 保留与删除

保留 JetStream 可靠任务、SID/CID/Ack、原 SID 短断回放、Procedure、EntityCache 与 WriteBack。通信 Actor 卸载不删除 Locator 绑定，也不销毁房间业务实例。

旧 `CModActor`、`NewType`、Slot SPI、PlacementQuery、激活 Probe/Ensure/Retry、NATS 归属失效通知及 `txctl create-slot/promote-slot/prepare-handoff` 已删除。当前容量调度后置，不恢复 assignment 配额或另一套目录。

当前能力与验收边界见 [N2 证据](acceptance/due-n2-capability-evidence.md)和 [N3 总表](../../txgame/docs/acceptance/n3-entry-map.md)。
