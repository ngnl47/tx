# Procedure 锁与对象登记分离

本页维护锁与对象登记的当前契约及该批验收证据。根调用、后续工作与异步执行另见 [Procedure 调用](procedure-calls.md)和 [Submit](procedure-submit.md)。

- `Lockey` 表示锁类型、类型顺序和业务键，不持有 Store；`Procedure.Locks` 返回 `Lockeys`。
- 业务输入以 Go `LockType` 枚举集中定义顺序；值越大先获取，同类整数键按数值排序。GD 使用 `@transaction` 的 `lock` 参数引用常量，不再读取锁顺序 YAML。
- 多个 GD 可以共享同一把锁。每个 Store 独立登记 undo 和提交预留，同一记录不允许换锁或换 Store。
- 已知键在 Process 前预加锁。未知键动态补锁，保留等待图检测。标准根调用成为死锁受害者时最多重试一次，详见[锁表](lock-registry.md)。

```text
Procedure.Locks → 排序取得 Lockeys（无需对象）
    → Process → 完整查询或创建 → 登记 Store
    → 持锁提交或回滚 → 解绑、解锁 → 业务回调 → OnFinish → 释放本轮引用
```

## ST1 根事务内的 GD 访问

根事务的一次执行决定对象使用期，无需创建 EntityCache 或提前加载实体。txgame 的同步角色根使用[生成入口](../../txgame/server/gen/data/gd_role_store.go)，例如在 `Procedure.Process` 中修改角色名称。

```go
role, found, err := data.FindGDRole(tx.Context(), roleID)
if err != nil { return err }
if !found { return storage.ErrNotExists }
role.Store().SetName(name)
return nil
```

[生成访问层](../../txgame/server/gen/data/support_entity_access.go)检查存储权限并通过 [txn.FindFusion](../modules/txn/fusion.go) 绑定一致性域，加载时保留修订。[txn.Find](../modules/txn/find.go) 供通用事务加载完整根使用，不提供同步 Fusion 的修订与提交能力。两者共用以下锁与对象登记流程。

```text
完整根查询 → 校验活跃事务、记录键 → 按完整类型名 + ID + ShardKey 查本轮登记
    ├─ 命中 → 校验本轮对象和 Lockey → 复用已持锁的根
    └─ 未命中 → 预声明锁或动态补锁 → 加载完整根 → 校验身份与锁 → 登记一次
tx.Call / tx.Do → 共用本轮登记 → 子回滚恢复值和标脏，锁仍由根持有
独立根 / 死锁重试 / CallAfterCommit → 新的登记表，按需重新加载
```

- 加载器只返回新建的干净完整根。查询未命中、失败或等待期间取消，不发布对象。不能将投影、共享缓存对象或跨事务保存的引用作为加载结果。事务结束后不得继续使用根和子引用。
- 根事务成功仅证明对应提交参与者完成。未绑定参与者的 `txn.NewRuntime()` 只做内存事务。内置 WriteBack 拒绝延迟持有 `TransactionLocal()` 目标。txgame 选用 [Fusion 参与者](api-reference.md#fusion-procedure)，根提交等待 Redis 确认。多把本机锁不能放宽同域、同后端和同槽要求。
- 关闭准入后，已接纳的 Call、Submit 和同步后续过程继续排水，包含加载、回调和使用权清理。等待超时不等于执行结束。同步生成入口见 [ST4](api-reference.md#fusion-procedure)。

`domain` 约束业务一致性范围，`Lockey` 约束本机互斥。示例中的角色按 `RoleID` 定位，另一个背包根按 `ID` 定位并以 `RoleID` 分片，两把锁共用同一个业务域。未命中的完整查询也约束本轮读域。根结束释放私有引用，子过程回滚不会释放已经取得的锁。

## 本地验收（2026-10-29）

- tx、txgen、txgame/server、txgameslg/server 的 `go test ./...` 全部通过；两组 gen module 回归通过，生成入口已重跑。
- txn、EntityCache 及相关事务/写回测试的定向 `-race` 通过。覆盖预加锁无需 Store、同锁多 Store、回滚、创建、动态死锁与重试。
- 实际启用本机 Redis/Mongo：`TestProcedureFirstInsertStorageIntegration` 的 Redis、Mongo、Fusion 三条路径通过；`TestFusionProcedureRollbackPreservesPendingAcrossFlushFailure` 通过。使用测试自有记录，没有清库或重置依赖。
- 差异审查修复两项：数字键与文本键混排的全序，以及动态补锁死锁报告缺失事务调用路径；新增回归均通过。最终无剩余阻断项，四个工程 `git diff --check` 通过。
- 锁表微基准冒烟显示单键串行取得/释放零分配；本轮没有同环境旧版对照，不能据此声称吞吐无回退。不跑云压测，也未重跑完整多进程滚动验收；默认跳过的其他外部集成用例不计入通过范围。

## 接入检查

业务已知身份预声明锁，多个对象共享一致性域及动态锁边界见 [工程约定 EC-05](engineering-conventions.md#ec-05)。后续调用与异步 Submit 已独立完成，不再作为锁解耦的待办。
