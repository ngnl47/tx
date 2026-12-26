# DA4-B4c · Node、Actor 与静态分派

> 本文保留验收当时的结果。文中 `drpc/` 指当时的 `tx/internal/transport/drpc/`，该包已在 [GD4-D5](../IMPLEMENTATION_PLAN.md#gd4-d5) 退役。

> 历史验收。文中旧 Mesh 源码可在 tx 的 `8ac1871f2293` 查看，替代路径见 [GD3-C5](cluster-communication-gd3-c5-20261226.md)。

2026-12-20，`feature/due-absorption`。按 [DA4](../IMPLEMENTATION_PLAN.md#da4)、[B4b 交接要求](due-absorption-da4-b4b-20261220.md#handoff)和 [Actor 契约](../adr/0003-actor-runtime.md)迁入 tx 内部。来源为 due-for-tx 的 cluster/node、cluster/cluster.go，基线见 [DA4-A](due-absorption-da4-a-20261220.md) 和 [MIT 许可](../../third_party/due/LICENSE)。保留 [B3 工作副本修复](due-absorption-da4-b3-20261220.md)。本批只改 tx，未切换正式入口、模板、生成物和配置。

## 1. 分派与所有权

~~~text
Gate 上行、跨 Node Tell → DRPC → Node 校验 → 共享 Router → 静态入口 → Next ┐
本地 Tell → 本代句柄 Deliver                                              ├→ 单邮箱 → 串行执行或未开工收尾
Mesh / 直连 Call → 入口核验 → 本代句柄 Submit                            ┘           └→ Call 完成一次
~~~

- [Kind](../../internal/actorruntime/kind.go) 在启动前一次登记共享方法，只有显式 Expose 的方法进入 Router 和服务发现。Gate 可按玩家绑定查找，内部 Tell 按目标 ID 查找，均不隐式冷建。宿主与方法权限仍由 [lifecycle](../../modules/actor/lifecycle/entities.go) 和[可信入口](../../modules/actor/call/source.go)负责。Busy 只复用已有实例。停止中的本代不算缺失，旧句柄不能操作后继。
- [Router](../../internal/cluster/node/router.go) 核验有状态路由的本地归属，按原入口分别处理消息和连接事件。事件只在显式 Next 后分发给订阅者。普通投递只尝试一次邮箱准入。[Next](../../internal/actorruntime/request.go) 失败由入口反馈和释放，成功即移交请求与帧，原栈不再访问。Gate 回包沿用原 CID、Route、Seq。Node 内部投递与 Gate 下行共用 [Message.Pack](../../internal/cluster/link/gate_client.go)，发送后不得复用在途正文。
- [Actor](../../internal/actorruntime/actor.go) 每代一个消费协程和一个邮箱。停止独立于邮箱容量。等待在途写者离开后由消费者清队，已开工处理照常收尾。只有带期限的 Submit 可以等空位。拒绝不触发完成回调，接纳后由消费者恰好结算一次，区分未开工、已返回和执行异常。调用方取消等待不代表业务未执行。
- [Node](../../internal/cluster/node/node.go) 复用退出计数，异步 Task 与关闭钩子独立执行。活动工程中的 Node Task 用于关闭和测试接线，未找到 Node.Invoke 或依赖其 Tasker 的调用。内部实现不引入 goid、额外 Actor 任务队列或兼容 Proxy。正式依赖与旧实现留待成套切换。
- [服务端](../../internal/cluster/node/server.go) 仅在登记 gRPC 服务时启动本地 Mesh 监听，复用进程的定向客户端和宿主传入的观测选项。Node、Mesh 同 NID，Gate、Node、Mesh 复用原状态名称（`drpc/control.go`）。服务发现的两次登记各自完成，无跨记录原子性保证。

## 2. 实测与修正

Go 1.27.0，darwin/amd64，GOMAXPROCS=4，独占 etcd 3.5.15、Redis 8.8。仓库内定向普通与 race 各 **237 项**顶层测试，集合相同，无跳过。含 B4b 范围 169 项、新 Node 16 项、原 call 4 项、txn 37 项、metrics 11 项。新 Node 16 项均通过随机顺序 race 10 轮，go vet 通过。

| 路径 | 证据与边界 |
| --- | --- |
| [执行权与完成](../../internal/actorruntime/actor_test.go) | 同 ID 32 路激活只发布一次。验证 Busy、绑定切换、满载自停、旧句柄隔离、提交与停止竞争、有限等待、取消、业务错误和 panic 后继续处理 |
| [入口与交接](../../internal/cluster/node/router_test.go) | Gate 侧真实 Link 与 DRPC，回包端使用测试 GateProvider。验证 BON、内部 Tell、玩家与实体身份、事件、路由可见性和原 CID 回包。在本地控制排队顺序，逐帧核对拒绝、清队、执行和归还。七类分派前失败各上报一次。Shut 后迟到的 Gate 回复从错误寻址修正为直接返回 ErrNodeShutdown |
| [退出计数与启动回滚](../../internal/cluster/node/node_test.go) | 位置订阅可能早于 Work。自订阅建立就计入本地绑定，避免只记录释放。并发激活、任务和关闭最终计数相符。Mesh 监听冲突释放已开的 DRPC 端口 |
| [排水](../../internal/cluster/node/drain_test.go) | 使用真实 txn.Runtime，Hang 后已接纳根事务仍可嵌套及执行同步提交后过程。清队只结算未开工 Call。重复释放本地绑定等待仍保留 Redis 归属，关闭钩子可继续登记收尾任务。未连接持久化后端 |
| Mesh 与观测（`internal/cluster/node/mesh_test.go`） | 两个 Node 共用定向客户端，真实生成的 gRPC Health 服务接入 Actor。验证期限、测试 StatsHandler 提取的 W3C 父链、业务错误、拦截器恢复 panic 后两端 Internal 各增加一次，以及 Hang 期间的在途调用。未使用正式应用的 Trace 导出链路 |

**两项临时竞争探针均先失败后通过。** 使用 Go overlay 注入时序，未向生产代码增加测试开关。暂停真实 etcd Work 登记的返回，原迁入版本首帧被拒为 shutdown。改为队列和分派就绪后公布，在探针中让首条消息进入 Actor，再模拟登记回执丢失，回滚保持 Hang 直到 Handler 结束并撤销登记。另一探针在冷激活初查后占住计数锁并取消请求，原迁入版本仍会发布实例。取得锁后复核取消，返回 context.Canceled 且实例表为空。两项最终普通与 race 均通过。

**分开统计的对照。** [原宿主 Actor](../../server/actor_call_test.go)及[绑定与写回顺序](../../server/node_location_shutdown_test.go)普通与 race 各 6 项通过，仍走 Due 和测试写回实现。临时副本将现有 call、lifecycle 接至新 Node，适配身份、状态、类型和包路径，普通与 race 各 9 项通过。覆盖宿主核验、NotStarted、迟到结果、提交后 panic、来源限制和 Gate 根段收尾。该副本的 Gate 路径从 provider.Deliver 注入帧，未经过玩家网络。临时探针及适配均不计入 237 项。

**依赖与构建。** 在没有同级 Due 仓库的临时副本中，内部集群和传输的测试依赖不含 Due，新 Node 16 项 race 通过。两目录在 Linux amd64、arm64 关闭 CGO 交叉构建通过。五个模块的测试依赖可解析。[冻结清单](evidence/da4-a-20261220/due-packages.tsv)中三个服务端入口各 83 个 Due 包、两个工具入口各 52 个，集合不变，均未链接新内核。

## 3. 仓库内复验

在 tx 根目录执行，使用独占实例。Registry 测试压缩 etcd 历史，Locator 使用 Redis DB 13。下列命令不含临时探针和适配副本。

~~~sh
export GOWORK=off GOPROXY=off GOTOOLCHAIN=local GOMAXPROCS=4
: "${TX_DUE_REGISTRY_DEDICATED_ETCD:?请设置独占 etcd 地址}"
: "${TX_LOCATOR_TEST_REDIS:?请设置独占 Redis 地址}"
export TX_REDIS_ENDPOINT="$TX_LOCATOR_TEST_REDIS"
set -- ./internal/cluster/... ./internal/transport/... ./modules/actor/... ./modules/txn ./metrics ./tracing ./modules/msgq ./protocol/...
go test -mod=readonly -count=1 -timeout=120s "$@"
go test -mod=readonly -race -count=1 -timeout=120s "$@"
go vet -mod=readonly "$@"
go test -mod=readonly -race -shuffle=on -count=10 -timeout=120s ./internal/cluster/node
go test -mod=readonly -count=1 -run '^Test(LocatedNodeClosePrecedesWriteBackAndExit|Actor.*)$' ./server
go test -mod=readonly -race -count=1 -run '^Test(LocatedNodeClosePrecedesWriteBackAndExit|Actor.*)$' ./server
~~~

<a id="handoff"></a>
## 4. 排水与交接

[Node.Quiesce](../../internal/cluster/node/node.go) 进入 Hang、通知 Actor 停止并登记关闭钩子。宿主在所有服务封闭准入后调用 ReleaseNodeBindings，仅解除 Link 上的本地等待。Close 仍须等 Actor、钩子与已登记任务结束。有绑定时不可串行地先等 Close 再释放绑定。Router 和事件队列的积压不计入业务排水，最终 Destroy 先停止生产者再回收队列和 Link。Registry、Locator、Mesh 客户端仍归进程。

DA4-B4d 串起新 Gate、Link、Node、Actor 与回包，验证失败归还和[进程关闭次序](../adr/0005-due-absorption.md#lifecycle)。特别核对最终写回失败时保留依赖、成功后才正常退出确认。DA4-C 再成套切换公开入口、观测、模板和生成物。本批未做正式进程联合排水、真实 MongoDB 写回或容量验收。
