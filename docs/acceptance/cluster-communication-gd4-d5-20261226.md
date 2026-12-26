# GD4-D5 · 单向通信联合回归与 DRPC 退役

2026-12-26 · [实施计划](../IMPLEMENTATION_PLAN.md#gd4-d5) · [通道与完成点](../adr/0004-cluster-communication.md#completion) · [退役条件](../adr/0004-cluster-communication.md#remove)

## 删除依据

五仓核对 tx、txgen、txgame、txbot 和 txe2e 的源码、模板、生成物、脚本及配置。五个 Go 模块为 tx、txgen、txgame/gen、txgame/server 和 txbot。以 `GOWORK=off` 及各模块自身的本地替换执行 `go list -mod=readonly -deps -test`，逐包比较路径和直接导入。删除前仅旧包自身及其测试引用该包。删除后仅 tx 减少旧包、附带包内测试的变体和测试入口三个条目。其他模块的依赖图一致。

[GD3-C5](cluster-communication-gd3-c5-20261226.md) 已退役请求关联和回执恢复。D5 移除 `tx/internal/transport/drpc/` 剩余 14 个文件，包括旧连接池、同步拨号、重连、心跳与空闲期限、命令编解码、收发分派和专属测试。旧实现可从本轮开发基线 `tx@8ac1871` 查阅。历史报告保留各自的验收时点。保留 [Messaging](../../internal/transport/oneway/)、[实例 Unary](../../modules/rpc/)、独立运维控制、客户端包头、SID/Ack 与可靠任务各自的完成契约。

## 从提交到执行

[同一房间的联合回归](../../../txgame/server/services/tests/gamecluster/internal_rpc_business_test.go)以入房快照的零次操作为起点。两条修改命令各提交一次。查询与 Tell 可以经不同连接到达，只重复读快照，不能因尚未读到结果重复发操作。

~~~text
Gate ── PVP_Act ─────────────────→ Pvp 按玩家绑定入箱 → Play
Gate ── FightRoom_Current → Game ── Unary ──────────→ 房间快照 1
Gate ── FightRoom_Act ────→ Game ── Tell ───────────→ 同一 Room Actor 执行 Act
Gate ── FightRoom_Current → Game ── Unary ──────────→ 房间快照 2
  ↑                           │
  └────── 原 CID、请求 Seq ────┘
~~~

校验 `Fightroom.Act` 的 Tell Handler 样本只增加一次。操作数由业务快照验证，不能只根据发送端返回或 Handler 指标推断操作成功。退出后在本地关联尚未公布的窗口再试直达，确认原 CID 和原 Seq 收到拒绝。

| 观测位置 | 本轮核对的事实 |
| --- | --- |
| 本地接纳 | [Link](../../internal/cluster/link/peers.go) 同步拒绝记 `send_rejected`。提交成功只交出缓冲和额度，不保证对端已读 |
| 异步写入 | [部分写失败](../../internal/transport/oneway/generation_test.go)中一批 64 帧记 `send_unknown`，还在队列的 6 帧记 `send_discarded`。未知不自动重投 |
| 远端准入 | [静态准入](../../../txgame/server/services/tests/gamecluster/static_admission_test.go)中 3 条上行有 2 条入箱。第 3 条满箱拒绝先回，停止时第 2 条未开工清队。两条各记一次 `delivery` |
| 实际执行与响应 | 第 1 条已开工并完成响应，三个 Gate 根 Span 都结束，两个错误，一个 Handler。另由[真实 WS 往返](../../internal/cluster/roundtrip_test.go)验证混合入口的回包顺序 |
| 确认与关闭 | [会话控制](../../../txgame/server/services/tests/gamecluster/gate_retirement_test.go)验证在途 Unary 响应交付前保留登记。[实例客户端](../../modules/rpc/client_test.go)区分停止借用与最后一位归还后的物理关闭 |

## 连接换代与资源归还

- [线格式](../../internal/transport/oneway/frame_test.go)逐字节分段读两帧，核对大小边界和释放。[握手](../../internal/transport/oneway/handshake_test.go)拒绝旧前缀、错误方向、版本和目标。额外用本机 TCP 隔离夹具串接 Sender 与 Server，先后发送两条 Tell，中间实际空闲 33 秒，超过旧读期限 30 秒。普通和 race 各拨号一次、无失败，远端关闭后发送端感知 EOF 并结清额度。此项只验证跨越旧期限的行为。
- [并发公布和关闭](../../internal/transport/oneway/generation_test.go)使用 8 个并发提交者，各提交 256 次，穿插目录失效、换址、摘除和重建。固定增加一次成功与一次关闭后拒绝，确保用例始终经过两条路径。拨号始终未成功，接纳数与异步丢弃数一致，没有写入未知，所有已公布目标的连接与额度均结清，共享正文回到独占状态。普通和 race 各另跑 30 轮。
- [换址与迟到写](../../internal/transport/oneway/sender_test.go)验证旧代在途与新代合计不能超过 8 MiB，缓冲不能提前归还。[同址换实例与独立广播](../../internal/transport/oneway/sender_tcp_test.go)验证旧句柄失效，新连接核对新身份，其他目标继续投递。
- [已领取输入](../../../txgame/server/services/tests/gamecluster/actor_input_test.go)在 Actor 关闭准入前完成收尾。[最终写回](../../../txgame/server/internal/writeback/process_shutdown_test.go)覆盖正常、恢复与重试耗尽。[交接](../../tests/kernel_handoff_test.go)覆盖控制端收到 Drained 后正常 Stop 或立即终止，两种情况都由下一代接管。

## 回归范围与交接

本机 Go 1.27，独立 Redis 8.8、etcd 3.5.15、MongoDB 8.0 和 NATS JetStream 2.14.6。按组使用独立容器与回环端口。使用 `-count=1 -mod=readonly` 分别执行普通和 `-race`。用包路径和顶层测试名去重，子用例、重复执行和没有测试文件的包不计数。

删除前选取 Messaging、集群往返、Link、业务 Unary 及应用链路，普通和 race 各通过 72 项。删除后下表覆盖了这 72 项。选定用例无跳过。

| 工程 | 普通 | race | 验收内容 |
| --- | ---: | ---: | --- |
| tx | 341 | 341 | 传输、集群与定位、Actor、会话、实例宿主、启动回滚及退出接管 |
| txgame/server | 100 | 100 | Gate、Game、Pvp、生成调用、可靠任务、最终写回和 6 项集成测试 |
| txgen | 20 | 20 | 生成路由、可信来源、协议编译、响应及通知 |
| txbot | 31 | 31 | 会话、请求取消、失败不重投和客户端协议 |
| 合计 | 492 | 492 | 两组顶层用例相同 |

[房间集成](../../../txgame/server/tests/integration/fightroom_test.go)使用临时配置副本和测试二进制，分别覆盖组合部署与 Pvp 独立子进程，走 Login、WebSocket、选角、房间操作、短断恢复和终局。Gate 崩溃子进程由父用例驱动。未单独执行依赖 TypeScript 交换文件的 txbot 用例。五个 Go 模块均通过 `go build -mod=readonly ./...`，tx 和 txgame/server 定向 `go vet` 通过。

[GD5](../IMPLEMENTATION_PLAN.md#gd5-roundtrip)负责升级集群工具、做完全生成核对、验证正式制品与旧 → 新 → 旧的数据往返。本轮仅核对 txe2e 的静态引用。[clusterctl](../../../txgame/cmd/clusterctl/clusterctl.py) 和[组合部署断言](../../../txe2e/tests/test_combined_services.py)仍有旧发现记录假设。保留旧版配套制品与工具，不混部、不清空 `/due` 持久化命名空间。本机测试不代表容量结论。
