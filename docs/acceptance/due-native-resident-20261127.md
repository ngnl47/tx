# Role 驻留与节点独立关闭回归（2026-11-27）

## 本批范围

N2 内替换上一轮显式使用期方案：Role 按需创建并驻留至 Node 关闭；删除 SID 结束通知对 Game 的依赖、离线调用完成自动回收；Room 保留业务结束显式销毁。本批未修改 Due fork、未进入 N3、未压测、未提交。

## 实际替换和删除

- tx lifecycle：`Prepare(ctx, UID)` 取得唯一原生 Actor；删除 Acquire 释放闭包、uses/holds/executed、Retain/Release、collect 和 Handler 包装回收。Destroy 仅对已存在的 Actor 执行原生串行销毁并等待完成，不隐式创建，不中断已开始 Handler；关闭 Hook 仍等待原生串行执行结束。
- tx Call：删除 finish 回调，保留原请求上下文、结果关联、取消与重复执行保护。pending 是 Call 的等待记录，不是 Actor 使用计数。
- txgen：生成服务只接受 Prepare 的 Actor/error 返回；客户端保持 Context.Next，内部调用保持实体 ID。更新模板、生成包行为夹具及正式 Go/TS 产物，无兼容签名。
- txgame：删除 Role.EndSession、Enter 中仅供驻留的 SessionID、RoleHandler 的生命周期引用；Gate 删除远端结束通知及迟到 Enter 的远端回收补偿。本地结束 SID 检查、SessionDone、Due 用户绑定保留/释放、Ack/回放和订阅不变。
- Room：删除创建时 Retain 回调，只保留业务 OnEnd → Entities.Destroy；通知失败记录后仍结束业务，不重投。通信 Actor 不负责创建/销毁业务 Room、缓存或写回数据。

## 测试与证据

先更新生命周期契约测试：旧实现因无 Prepare/Destroy、Calls 仍要求释放参数而失败，见 `/tmp/n2-resident-red.log`。随后完成实现与全部调用方迁移。生成器第一次回归暴露动态生成测试仍使用旧 acquire 字段和三返回值，已从测试输入修正并完整复验。

| 工程 | 命令 | 结果 |
| --- | --- | --- |
| tx | `go test -race ./modules/actor/... ./server -count=1 -timeout=180s` | 通过，包含取消/迟到结果、Node 关闭、Procedure 排水及写回失败返回 |
| txgen | `go run .`；`go test ./... -count=1 -timeout=180s` | 通过，tests 52.097 秒，包含完整生成包编译与原生调用行为 |
| txgame/gen | `go run ./main/txgen generate` | 通过，正式 Go/TS 由源声明重新生成 |
| txgame/server | `TX_ETCD_ENDPOINT=127.0.0.1:2379 go test -race ./internal/duecluster ./services/tests/duegame ./services/gate ./services/pvp/... -count=1 -timeout=180s` | 通过，duegame 20.550 秒、Gate 11.763 秒、PVP 5.379 秒；覆盖驻留、显式销毁、取消与顺序、会话恢复/隔离及业务 Flush |
| tx、txgame/server | `go test ./... -run '^$'` | 全包及测试编译通过，不等同于运行全部测试 |
| txgame/server | `TXGAME_ACTOR_LIFECYCLE=1 TXGAME_ACTOR_ARTIFACT_ROOT=/tmp go test ./cmd/internal/deploytest -run '^TestPackagedActorLifecycle$' -count=1 -timeout=5m` | 通过，最终版本 78.315 秒 |

本轮包证据：`/tmp/txgame-actor-lifecycle-260664510/summary.json`，`passed=true`、`drainedAndStopped=true`。

- 解包后从异于工程目录的工作目录启动 Login/Gate/Game/PVP。
- 建角、选角、领奖、建房与操作，Room 第 60 帧结束，actions=1。
- 短断恢复原 SID；登出后新登录，背包数量仍为 1。
- Role `ready=1`，跨 SID 仍复用；Node 关闭前无 unloaded，关闭后 unloaded=1。
- Room 正常结束显式回收一次。
- 关闭顺序明确为 Game → PVP → Gate → Login；Game 已结束时，Gate 仍可清理自身 SID 与绑定并正常退出。

`internal/duecluster` 新用例验证：Call 取消后 Actor 仍在，Handler 真正结束后 Prepare 仍返回同一激活，Node.Close 后才消失；业务显式 Destroy 排在已开始 Handler 之后，旧句柄失效。原首次消息/Close、Hang 拒绝、归属拒绝用例继续保留。服务级 `TestFlushWaitsForNotificationBeforeReleasingModules`、通知失败及并发 Flush 用例继续覆盖业务收尾。

带独立环境开关的其他集成用例可能跳过；本记录的实际解包功能结果不由跳过项替代。本批没有执行新的滚动发布或故障压测。

## 验证限制与后续

Role 常驻内存随本次 Node 生命周期内访问的角色数增加，本轮不测容量、不加 TTL。Actor 常驻不改变 GD 缓存、Procedure 或 WriteBack 策略。

PVP 正常停服沿现有“Node.Close → 业务 Flush 提前结束对局”边界；不承诺自然打完、迁移或崩溃恢复。正常 Room 最终通知返回不等于客户端必达。SID 异常结束不再是远端 Actor 回收问题，不再规划可靠 EndSession 协议。

当前 N2 状态与客户端直达验收统一见[主线计划](../due-native-routing-plan.md)；本报告只证明上述构建的生命周期结果。

## 后置复审发现与修复

按 ponytail-review 对本批调用链复审，发现不存在/过期 Room 的请求会先准备通信 Actor，再被业务拒绝，之后没有业务 worker 发出结束回调。新增断言先复现 `Actor 4` 残留，再在 Room Manager 的既有业务结束入口清理没有实例承接的通信 Actor；已有健康房间不因此销毁，没有添加通用的调用结束回收。回调在 Manager 业务锁外执行；采用 Due 同步 Invoke，同 Actor 内直接执行，避免旧清理决定越过后续创建。

`TX_ETCD_ENDPOINT=127.0.0.1:2379 go test -race ./services/pvp/... -count=1 -timeout=90s` 已通过（PVP 5.366 秒），显式启用真实 Actor 集成断言，覆盖不存在房间、过期 Start、迟到 Act 的通信清理，以及健康房间保持。初次失败见 `/tmp/n2-room-reject-red.log`，修复后见 `/tmp/n2-room-reject-green.log`。

随后复审指出异步销毁可能越过同 Actor 后续消息；最终改为 Due 原生 `Invoke(..., true)`。同 Actor Handler 内直接执行销毁，外部结束等待串行收尾；Manager 回调先释放业务锁，避免持锁等待 Handler。最终 Actor/server race 与启用真实 Room 集成的应用 race 均通过。二次只读复核未发现新的阻塞问题。最终日志为 `/tmp/n2-resident-tx-final.log`、`/tmp/n2-resident-app-final.log`。

最终同步销毁版本重新打包回归通过，日志 `/tmp/n2-resident-package-final.log`；Room 正常结束回收、Role 跨 SID 驻留、Game 先停后 Gate 独立关闭断言保持，最终 summary 全部通过。
