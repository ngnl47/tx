# DA4-B3 · DRPC 与 Mesh 传输迁入验收

2026-12-20，`feature/due-absorption`。按 [DA4](../IMPLEMENTATION_PLAN.md#da4) 先在 Due 原链路复现并修复两项缺陷，再将现行传输迁入 tx 内部。**正式入口仍通过本地 replace 使用 Due 工作副本**，本轮修复已作用于该路径。新包独立验证，未切换 Gate、Node、Link 或生成物，未提前实施 [ADR 0004](../adr/0004-cluster-communication.md#remove) 的协议替换。

## 1. 旧版失败与复验

以 due-for-tx `41ca232c095a49214e107c1aacf8054dba285fb0` 为对照。用临时 Go overlay 重放 C3-A、C4-B1 的阻塞写者、队列及定位场景。探针只用于取证。下列修复在工作副本用相同条件跑普通和 race，关闭断言要求无需外部取帧。

| 场景 | 修复前观察 | 本轮修复和复验 |
| --- | --- | --- |
| 写者退出，4096 个队位全部占用，另有发送者持读锁等待 | Close 等待写锁，必须人工取帧才能退出 | [队列](../../../due-for-tx/core/queue/queue.go)在队满时监听连接取消。[客户端](../../../due-for-tx/internal/transporter/internal/drpc/client_conn.go)先取消再等锁，自动退出，4098/4098 份全部归还。[服务端](../../../due-for-tx/internal/transporter/internal/drpc/server_conn.go)在等写者前关闭套接字 |
| UID 确认推送超时，写者仍暂停 | 正文已归还 1 次，外层帧尚未归还。声明 63 字节，恢复后仅写出 24 字节 | [GateLinker](../../../due-for-tx/internal/link/gate.go)每次实际单播单独打包。写者暂停时归还数为 0，恢复后写出完整 63 字节。排队超时、投递后取消、直接指定 Gate 对照均通过 |
| 原 Gate 明确拒绝，重查 UID | 同址拒绝被掩盖，异址重复使用旧正文 | 同址返回 `ErrNotFoundSession`，换址只补一次，旧新 Gate 各收到完整正文，共写出 126 字节。条件删除保留并发写入的新绑定。解绑沿用原幂等结果，间接组播只归还未交接的份额 |

常驻用例见 [满载关闭](../../../due-for-tx/internal/transporter/internal/drpc/client_close_contract_test.go)、[重定位](../../../due-for-tx/internal/link/gate_relocate_test.go) 及 [tx 在途帧](../../internal/transport/drpc/stream_test.go)。只有明确的会话拒绝允许 UID 推送重定位。超时和断开后执行结果未知，调用方不得据此自动重发。

## 2. 迁入契约

~~~text
Link 选择目标 → 复用地址连接池 → 选连接 → 交接一份帧
    单向命令    → 入队返回                 → 写者完成或关闭清理后归还
    确认命令    → 入队前登记 Seq           → 收到匹配回执或结束等待
                                          └─ 超时不取回已提交的正文
Mesh 定向调用 → 成员快照或指定地址 → gRPC Unary → 业务结果或调用错误
~~~

- [DRPC 客户端](../../internal/transport/drpc/client.go)沿用现行 17 个命令和帧格式。上行与连接事件按 CID，普通单播按目标固定选路。确认命令沿用原分配方式。单向成功只表示本地接纳。只保证同一连接的投递交接顺序，控制操作允许乱序完成。没有新增跨连接排序、远端取消或业务重投。
- [发送队列](../../internal/transport/drpc/stream.go)分开处理写入等待和回执等待。`CallTimeout` 从入队成功后计算，调用者上下文也能中止队满等待。[批写](../../internal/transport/buffer/batch.go)与 TCP、KCP 共用，首帧就绪立即写，最多顺取 64 帧，写返回才释放。关闭先唤醒等待、中断网络，再等读写者并清队列。未写帧允许丢弃。
- [接收端](../../internal/transport/drpc/server.go)完成握手后分派。[解码](../../internal/transport/drpc/dispatch.go)失败由传输层释放，成功交给 Provider 的正文由它负责，包括拒绝分支。响应按逻辑连接和 Seq 关联并校验命令。重连可在一秒窗口内接续同来源同代、仍在队列的回执，已被写者取出的批次不重发。迟到响应释放，重连耗尽唤醒等待者。关闭等待已分派的控制操作返回。
- [Mesh](../../internal/cluster/mesh.go)借用 Registry，首次使用取得完整快照并持续观察。按 `direct://NID` 或 `direct://host:port` 复用 [gRPC 客户端](../../internal/transport/mesh/client.go)，使用每个连接独立的手动解析器。只迁入实际使用的定向访问。[服务端](../../internal/transport/mesh/server.go)复用原生服务描述和拦截器，保留错误码、元数据及 panic 堆栈，GracefulStop 等待在途调用。业务退出和存储排水由宿主负责。

## 3. 本轮实测

Go 1.27.0，darwin/amd64，GOMAXPROCS=4，GOWORK=off，GOPROXY=off。用独占 etcd 和 Redis 实例。下表按顶层测试去重，普通和 race 的通过集合相同，均无跳过。

| 范围 | 普通 | race | 证据 |
| --- | ---: | ---: | --- |
| due-for-tx | 442 | 442 | Queue、Transporter、Link、Gate、Node，含满载关闭、换址、解绑和原有生命周期回归 |
| tx | 65 | 65 | [真实 TCP](../../internal/transport/drpc/live_test.go)覆盖握手、上下行、事件、控制和共享正文，慢连接不阻塞另一条连接。[回执](../../internal/transport/drpc/recovery_test.go)覆盖重连、迟到、命令错配和服务端满载关闭。[Mesh](../../internal/transport/mesh/mesh_test.go)覆盖取消、错误、恢复和停服。[成员变化](../../internal/cluster/mesh_test.go)覆盖地址切换、撤销、重新登记及关闭顺序 |
| txgame/server | 6 | 6 | 原接线的 Role 首绑、排队取消与顺序、Unary 错误、Gate Mesh Trace、子调用 Trace、内部 panic Trace。仅用 overlay 将测试的两个固定地址指向专用实例 |

复验命令分别在两个仓库根目录执行。**etcd 必须使用独占测试实例**，Registry 回归会压缩历史。未提供专用地址时部分用例会跳过。

~~~sh
# due-for-tx
set -- ./core/queue ./internal/transporter/... ./internal/link ./cluster/gate ./cluster/node
go test -mod=readonly -count=1 -timeout=120s "$@"
go test -mod=readonly -race -count=1 -timeout=120s "$@"
go vet -mod=readonly "$@"

# tx
: "${TX_DUE_REGISTRY_DEDICATED_ETCD:?需要独占 etcd}"
: "${TX_LOCATOR_TEST_REDIS:?需要测试 Redis}"
set -- ./internal/transport/... ./internal/cluster/... ./protocol/...
go test -mod=readonly -count=1 -timeout=100s "$@"
go test -mod=readonly -race -count=1 -timeout=100s "$@"
go vet -mod=readonly "$@"
go test -mod=readonly -race -shuffle=on -count=10 -timeout=90s ./internal/transport/drpc ./internal/transport/mesh ./internal/cluster
~~~

- 两仓上述范围的 vet 通过。DRPC、Mesh、集群接线乱序 race 各 10 轮通过。临时独立目录只带 tx 模块文件、内部新包及日志依赖，测试依赖中无 Due，race 通过。Linux amd64、arm64 关闭 CGO 的新包交叉构建通过。
- 临时互通副本使用 txgame/server 的依赖选择（grpc-go v1.83.1），原版 Due 仅加测试访问入口。新客户端连旧服务端、旧客户端连新服务端均通过普通和 race。实测来源身份、Deliver、Trigger、GetState、确认 Push 拒绝、Publish 数量及 gRPC Health。tx 独立回归使用 grpc-go v1.82.1。未修改模块选择。
- 五个正式入口的 Due 依赖集合与 [DA4-A](due-absorption-da4-a-20261220.md) 一致。普通、txbench 标签和合服 server 各 83 个，txbot、txbench 各 52 个，均未链接新包。未重新生成、切换制品、做容量测试或复验持久化。

**小样本分配对照。** 临时回环基准用一条已建连接，发送队列 4096，每帧预留 30 字节、池化正文 256 字节。每次提交 64 帧 Deliver 并等待接收端全部释放，预热 8 次，`-benchtime=160x -benchmem -count=5`。旧版复测每组 4124～4153 B、66 次分配。迁入初版每组 6183～6244 B、65 次分配。逃逸分析定位到投递和异步控制共用了逃逸闭包。同步投递改为直接调用后每组 68～112 B、1 次分配。该结果仅用于定位分配，不能推算集群吞吐或端到端延迟。

<a id="handoff"></a>
## 4. DA4-B4 接线约束

1. 迁入 Link 时以本轮修正后的 UID 推送为准。重定位留在 Link，传输层每次只接管一份，按原命令保留确认、计数和拒绝。用真实 Link 复验定位变化、写者暂停与超时，不能仅凭传输单测判定集群接线通过。
2. [连接池](../../internal/transport/drpc/pool.go)由 Link 持有。装配时核对原连接数、队列容量、拨号和写入时限、重试次数及发布模式故障冷却。旧版 TCP 已连、握手无响应时，250 ms 的建立期限后再等 30 ms 仍阻塞。本轮未改旧版冷握手。迁入版的拨号期限覆盖握手，调用方可退出等待，池关闭中止共享建连。单次建连按配置重试，耗尽返回错误，旧版 Establish 外层持续补足连接的策略留给装配时核对。
3. 监听成功后再公布地址，宿主接收 Serve 或 Wait 返回的错误。停止业务入口并等待已接纳工作后再关闭借用的传输，Mesh 观察者和客户端先于共享 Registry 退出。传输 Close 的完成不能代替 Actor、Procedure 或持久化完成确认。
