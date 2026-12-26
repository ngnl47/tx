# DA4-B4d 内核联合验证

2026-12-20，`feature/due-absorption`。按 [B4c 交接要求](due-absorption-da4-b4c-20261220.md#handoff)验证两条链路。第一条经过真实 WS 和双向 DRPC，第二条让现有 [Server.Stop](../../internal/framework/shutdown.go)驱动新 Node、Procedure 和真实存储。两条链路分别验证，尚未切换正式进程。

## 1. 真实接入、拒绝与回包

[发包与回包用例](../../internal/cluster/roundtrip_test.go)使用回环端口、独立 etcd 前缀和 Redis 定位。由夹具首次绑定 Game、激活 Role，并根据接入事件的 CID 通过 Link 绑定 Gate。静态路由要求已授权且归属本机。

~~~text
Client → WS → Gate → Link → DRPC → Node → Next → Role 单邮箱
                                     │              │
                                  满载拒绝       已开工回复
                                     └──────┬───────┘
Client ← WS ← Gate 原 CID ← DRPC ← Link ← Response
~~~

| 请求序号 | 受控条件 | 客户端与内核实测 |
| --- | --- | --- |
| 1、2、3 | 1 已开工，2 占满唯一邮箱槽位，3 被拒 | 入口用原请求回复 3「繁忙」，解除阻塞后按 1、2 顺序回包，3 未进入业务方法 |
| 4 | 邮箱恢复 | 正常回包，继续使用原连接 |
| 5、6 | 5 已开工，6 已入队后关闭准入并解除本地绑定等待 | Node 仍为 Hang，5 完成并回包，6 只触发 Discard |

客户端逐条核对 Route、Seq 和 BON 正文，Gate 委托核对目标类型及 CID 后交给物理连接。6 条请求各触发一次 PostRoute，收到 5 条回包。断开并关闭 Gate 后，物理计数归零，未申请短断保留的 Gate 绑定清除，原 Game 归属仍在。帧引用归还由同轮 [TestRequestHandoff 与入口失败用例](../../internal/cluster/node/router_test.go)持有额外引用直接检查。

本例的拒绝正文由测试入口决定。排水期间 Gate 保持可用，未覆盖同时断开时的必达、业务登录和完整 SID 协议。[SID 短断回放](../../modules/msgq/gate_test.go)作为独立回归。

## 2. 排水、退出确认与后续写回

[持久化用例](../../tests/kernel_shutdown_test.go)通过测试 CMod 将内部 Node 接入现有宿主。Actor 直接 Submit 到本地实例，方法内接纳异步 Procedure。测试服务另有一份需要 Flush 的快照，用来制造可恢复的最终写入失败。该快照独立于同步 Fusion 根，未给正式 Game 增加 Flush。

~~~text
Actor 已接纳异步事务 → Stop → Hang，等待已开工 Actor
  → Actor 返回 → Node.Shut → 根事务准入拒绝，已接纳 Submit 仍可完成
  → Redis 原子提交正文、修订、Dirty → 服务 Flush → 服务 Stop
  → 正常退出确认 → 释放登记和存储连接
  → 独立写者领取原 Save 任务 → MongoDB 读回 → 核对 Dirty 与任务已清理
~~~

| 显式调用 | 故障与观察结果 |
| --- | --- |
| 第一次 Stop | 等到根事务返回 ErrDraining 才放行此前的 Submit。Flush 看到 Future 已完成，快照 HSET 遇到真实 WRONGTYPE。服务未停、未确认退出，Redis、MongoDB 原连接可用，登记与 UID 归属保留 |
| 第二次 Stop | 清除占位值，快照成功。服务停止后在确认入口注入一次失败，无退出记录。原连接仍可用，登记与归属保留。正文与修订未变，Dirty 和待执行 Save 各一条 |
| 第三次 Stop | 真实 RedisExits 确认成功。累计 Flush 两次、确认尝试两次。Node 登记清除，原 Redis 与 MongoDB 客户端均已关闭，原修订与 Dirty 仍在 |

三次调用用于验证宿主从失败阶段恢复，未给进程入口增加重试。确认退出后由另一组连接调用现有 Scheduler，推进领取时间，处理一条原任务，直接读回 MongoDB 正文并核对 Dirty、Save 状态清零。正常退出确认不证明 MongoDB 已写入。未等待 600 秒自然到期。

<a id="handoff"></a>
## 3. DA4-C 必须复验的错误分流

[内部 Node](../../internal/cluster/node/node.go)先关闭本地准入，再公布 Hang。公布失败的错误会由 Quiesce 和 Close 重复返回。[宿主](../../internal/framework/shutdown.go)收到排水错误会保留资源并在事务排水和最终写回前返回。直接把两个返回值接到宿主，会让一次登记失败持续挡住写回。

通过临时 Go overlay 在 [Registry.Register](../../internal/discovery/membership/registry.go) 首次收到 node 的 hang 登记时返回一次 `context.DeadlineExceeded`，后续恢复正常。未修改正式源码，未中断 etcd。

- 直接透传时，连续两次 Stop 都返回该错误，Flush 累计 0 次。此为候选接线反例，正式进程尚未使用新 Node。
- [测试 CMod](../../tests/kernel_shutdown_test.go)复用 [CModShutdownReporter](../../internal/framework/cmod.go) 汇总已发生的登记和关闭错误。仍等待本地 Close，绑定释放失败或等待期限错误照常阻断排水。首次 Stop 同时带回登记错误与 WRONGTYPE，Flush 已执行一次。解除快照和确认故障后，退出记录与最终写回均通过核对，Stop 仍带回原登记错误。故障注入的普通和 race 各通过一次，单列于回归总数之外。

DA4-C 接线时按错误来源区分登记结果和真实未完成的工作。只有本地义务、必要写入及服务收尾均成功后，正常关闭才可走退出确认。若 Node 增加其他关闭失败来源，须重新区分，不能把所有失败转为只读报告。正式宿主须复验单次登记失败、排水未完成和写入失败三个分支，保留 [ADR 0005 的关闭边界](../adr/0005-due-absorption.md#lifecycle)。

## 4. 回归口径

Go 1.27.0，darwin/amd64，GOMAXPROCS=4。使用本轮专用 etcd 3.5.15、数据与 Save 两个 Redis 8.8 实例、MongoDB 8.0。普通与 race 各通过 **261 项**顶层测试，集合相同，无跳过。内核及相关模块 238、宿主 17、既有存储 5、新增持久化联合用例 1。两条联合用例另以随机顺序执行 race 各 10 次。所列包 go vet 通过。

在 tx 根目录运行。需指定专用 `TX_DUE_REGISTRY_DEDICATED_ETCD`、`TX_LOCATOR_TEST_REDIS`、`TX_REDIS_ENDPOINT`、`TX_ST2_REDIS_URI`、`TX_ST3_SAVE_URI` 和 `TX_MONGO_URI`。本次定位使用数据实例 DB 13，数据和 Save 使用各自 DB 0，MongoDB URI 使用无库名的实例地址。etcd 回归会执行压缩，勿共用开发或生产集群。

~~~bash
export GOWORK=off GOPROXY=off GOMAXPROCS=4
unset TX_ST2_CLUSTER_ADDR
set -- ./internal/cluster/... ./internal/transport/... ./modules/actor/... ./modules/txn ./metrics ./tracing ./modules/msgq ./protocol/...
for mode in plain race; do
  flags=()
  if [ "$mode" = race ]; then flags=(-race); fi
  check_suite() { go test -mod=readonly "${flags[@]}" -count=1 -timeout=120s "$@"; }
  check_suite "$@"
  check_suite -run '^Test(Actor.*|LocatedNodeClosePrecedesWriteBackAndExit|ProcessDrainWaitsAllProcedureBeforeServiceFlush|ShutdownJoinsRecordedErrorWithFlushFailure|StopRetainsResourcesUntilDrainAndPersistenceSucceed|ServiceFlushFailureRetainsRuntime|CModStopRetryDoesNotRepeatFinishedStages|BuiltInStorageCModsWaitForFusionWorkerBeforeRollbackConnections|StopWaitsForSubmitBeforeServiceFlush|ServiceTaskShutdownDeadlineRetainsResources|ProcedureDrainWaitsBeforeFinalWriteBack|SubmitInitFailureRetainsResourcesUntilWorkExits|SubmitStartupCleanupWithoutActorsRetainsDependencies)$' ./server ./internal/framework
  check_suite -run '^Test(FusionCommitAtomic|IndexedExitRecovery|IndexedRuntimeSaveRecovery|IndexedDispatcherDrain|FusionProcedureRollbackPreservesPendingAcrossFlushFailure)$' ./tests
  check_suite -run '^TestKernelFusionShutdown$' ./tests
done
go test -mod=readonly -race -shuffle=on -count=10 -timeout=120s -run '^Test(WSActorRoundTrip|KernelFusionShutdown)$' ./internal/cluster ./tests
go vet -mod=readonly "$@" ./tests ./internal/framework ./server
~~~

不含同级 Due 仓的临时副本中，内部 cluster 与 transport 的测试依赖图无 Due，cluster 根包 3 项 race 通过。两个包树的 Linux amd64、arm64 禁用 CGO 交叉构建通过。五个 Go 模块测试依赖可解析，三个服务端入口各 83 个 Due 包，txbot 和 txbench 各 52 个，逐项匹配 [DA4-A 基线](evidence/da4-a-20261220/due-packages.tsv)，均未引用新内核。未执行正式制品切换、重新生成、跨进程联合排水或容量验收。
