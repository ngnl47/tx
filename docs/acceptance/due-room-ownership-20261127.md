# Room actor 归属建立权限收敛（2026-11-27）

## 本批范围

只修改 txgame 的 Room 建房接线、对应回归及活动文档。Due fork、txgen、tx 运行时代码未改；保留既有未提交迁移。不进入 N3、不压测、不提交。

## 实际路径

```text
Role actor 收到建房意图
  → 校验角色 → 分配唯一新 RoomID
  → Due Registry 筛选 Work 状态的 Pvp node
  → 随机选择宿主 → Due Proxy.BindNode(RoomID, pvp, NID)
  → 定向 Start(RoomID, RoleID, CreatedAt)
后续进入／操作／离开
  → Resolve(RoomID, pvp, false) → 既有宿主
```

- 建房方独占新 RoomID 的归属建立权限，不再走通用原子首次绑定。
- BindNode 或 Start 失败直接返回。结果未知不改派、不删除绑定、不重投，原有退出确认和按需清理规则保持不变。
- 玩家进入绑定仍由 Pvp node 的原生 BindNode/BindActor 管理，不与 RoomID 归属混用。
- Account／Role actor 存在多 Gate、建角或离线任务的首次加载入口，保留 BindNodeIfAbsent。
- 本批不增加容量管理、第二套目录或新的 Due API。

## 断言迁移

| 原断言 | 当前承接 |
|---|---|
| 人工 Room 双候选首次绑定 | TestNativeRoleFirstBindingRace：两个调用方经正式 Resources.Resolve 取得相同 Game node，分别请求候选，非归属拒绝、获胜宿主只激活一次 |
| 取消与同邮箱顺序 | TestNativeQueuedCallCancellationAndOrder 保留；测试 Room 初始化改用原生 BindNode |
| 唯一建房方参数 | TestCreateFightRoomUsesAllocatedIDAndOriginalTime：过滤其他服务与 Hang 节点，验证 ID、选中宿主、创建时间和单次 Start |
| 失败边界 | TestCreateFightRoomStopsBeforeStart、TestCreateFightRoomDoesNotRetryUnknownStart |
| 查询不能建房 | TestRoomOperationsOnlyLocateExistingOwner；原 RoomCreationKeepsOriginalDeadline 等业务回归保留 |

Role 用例模拟两个实际入口共用的定位调用，不代表本轮同时启动完整 Login 与 JetStream 流程。随机候选不保证每轮发生不同 NID 的 CAS 冲突；确定性竞争由仍保留且本轮复跑通过的 TestNativePrepareCompetition 承接。未修改 Due 的原子绑定测试。

## 本地验证

工作目录为 txgame/server，GOCACHE=/private/tmp/tx-go-cache；监听器、Redis、etcd 与 Mongo 使用本机已有依赖。

- 新声明测试先因 Resources 缺少 Registry/BindNode 接线编译失败，实施后通过。
- `go test ./services/game/modules -run 'Test(CreateFightRoom|RoomOperations)' -count=1`：通过。
- `go test ./services/tests/duegame -run 'TestNative(RoleFirstBindingRace|QueuedCallCancellationAndOrder)' -count=1 -timeout=60s`：通过。
- `go test ./... -run '^$'`：全包测试编译通过，不表示全包测试执行。
- `go test -race ./services/game/... ./services/pvp/... ./services/tests/duegame -run 'Test(CreateFightRoom|Room|NativeRoleFirstBindingRace|NativeQueuedCallCancellationAndOrder|InternalRPCGame)' -count=1 -timeout=120s`：通过；包含新失败边界、既有 Room 过期／成员关系、真实建角及 Role actor 建房接线。
- `go test ./services/gate -run 'TestNativePrepareCompetition|TestNetworkPVPDeliveryAndSIDReplay' -count=1 -timeout=90s`：通过。
- 本轮差异 ponytail-review：未发现具体实现缺陷；已修正主线计划中仍把 Room 归属写成原子首次绑定的活动表述。

首次沙箱测试被禁止写默认 Go cache／监听 loopback；改用临时 cache，并在获准的本地网络执行环境复跑通过。这不是业务用例失败。

## 后续边界

Room 创建使用原生 BindNode 不意味着可以删除 Account／Role 的 BindNodeIfAbsent。剩余 fork 保留项按各自契约单独评审；本批不改变关闭、SID/Ack 或持久化语义。N3 当前结果见[分类总表](../../../txgame/docs/acceptance/n3-entry-map.md)，本页结果仍属于 2026-11-27 的专项构建。
