# 独立下行流：双流生命周期与正式 Agent 本地验收

日期：2026-11-10。执行范围为已确认的两项本地验证：反复重连与双流关闭、正式 Agent 接线。保留每 Session 1024 条 / 8 MiB 邮箱及客户端 Ack 回放语义；不跑云测试、不搜索容量最优值、不提交。工作区同时含此前账号接入等未提交变更，本报告只记录本轮增量。

## 结论与范围

正式远端链路已改为共享 `MailboxStream` 控制流与每个接入独立的 `Downlink`，共用进程级 gRPC 连接。移除 Agent 64 条应用接收队列、CREDIT 消息和额度维护；慢端背压交由该数据流的 gRPC 流控。两项本地验证通过，tx 与两组应用 server 全包回归通过。

这不表示没有传输缓冲：gRPC、HTTP/2 和 Socket 仍有有限缓冲。删除的是 tx 额外维护的应用接收队列。MsgQ 只按客户端 Ack 裁剪邮箱，流控反馈不代替业务确认；同进程路径既有的一条消息桥接未在本轮调整。

本轮使用真实本地 TCP/WebSocket 和正式 Agent、MsgQ 实现，存储与业务分派使用测试替身。未重新运行正式包 180 秒集群、外部依赖专项、完整万连 20/50 或长期稳态测试。此前 A/B 的资源增量已接受，CPU 波动继续保留为未归因结果；本轮不宣称吞吐必然提升。原始输出与关键源码指纹见[机器记录](validation/independent-downlink-20261110.json)。

## 实现与职责

```text
tx/modules/msgq/
├── proto/msgq.proto             # 共享控制 RPC 与单接入下行 RPC
├── mailbox_stream_server.go     # OPEN/CLOSE/DETACHED/TERMINATE/ACK/RENEW
├── mailbox_downlink.go          # 校验 RoleID/SID/CID、绑定、逐条 Fetch→Send
├── mailbox_stream.go            # 控制确认、远端直接 Recv、关闭与异常联动
├── sender.go                    # 复用 ClientConn；等待 OPENED 与绑定 Header
├── downlink_lifecycle_test.go   # 流额度、双流结束、同连接反复重连
└── mailbox_downlink_server_test.go # 单次绑定、异常状态及控制取消
tx/modules/agent/
├── session_connection.go        # 接入就绪后 Ready；Recv→Socket；关闭与解除接入
└── independent_downlink_test.go # 正式 TCP/WS 慢端、回放和 Ready 时序
```

```mermaid
sequenceDiagram
    participant C as 客户端
    participant A as Agent
    participant Q as MsgQ
    A->>Q: MailboxStream.OPEN（RoleID/SID/CID）
    Q-->>A: OPENED（远端接纳）
    A->>Q: Downlink（同一 RoleID/SID/CID）
    Q-->>A: 绑定 Header
    A-->>C: Ready
    Q-->>A: Downlink 消息
    A-->>C: Socket 写入
    Note over A,Q: Socket 阻塞时不继续 Recv 本 Session；其他流继续
    C->>A: Ack（已收最大下行序号）
    A->>Q: MailboxStream.ACK
    Note over Q: 裁剪已确认消息
```

数据流异常通过控制流通知 Agent 结束当前接入，即使 Agent 正在阻塞写 Socket，也不会留下“控制在线但无下行”的连接。控制流结束则取消其数据流。取消不等于旧 Agent 已解除准入：顶号、正常关闭和退出继续使用既有精确确认，不把 EOF 当作 DETACHED。

内部协议已删除旧 DATA/CREDIT 路径，保留其字段号为 reserved，并用固定版本 protoc 重新生成。Agent 与 MsgQ 需要协调升级，不支持此次内部协议的混版本运行。客户端帧、Ack 和应用接入 API 未因此增加新流控协议。

## 生命周期证据

| 场景 | 验证与结果 |
| --- | --- |
| OPEN 成功但数据流不可用 | 把服务器并发流额度设为 2：控制流和首个数据流占满；第二次接入到期返回失败并清理，释放首流后可恢复原邮箱。旧实现先返回成功的行为曾使该测试失败。 |
| 数据绑定未完成 | Agent 测试挂起数据 RPC，确认不提前 Ready；放行后 Ready，拒绝时返回 HandshakeRejected。 |
| 数据流单独结束 | 控制流保持可用，当前 Session 被取消；原邮箱保留，新 CID 可按 Ack 回放；其他会话仍收发。 |
| 控制流单独结束 | 对应数据流退出；重新建立控制后仍按精确 Close 完成清理，不以断流冒充旧接入关闭。 |
| 重复绑定与旧 CID | 同一接入只接受一次数据绑定；重复绑定被拒且不伤害原绑定；已关闭旧 CID 不能重绑。 |
| 顶号、恢复与退出 | 既有远端顶号、旧 Close 与新 Restore 重叠、Logout 和 Stop 测试经新正式链路通过；继续等待旧准入关闭，旧连接不能终止新接入。 |
| 传输错误 | 修复底层 gRPC 状态被二次转换成 Internal 的问题；Canceled/Unavailable 各自保留，增加发送失败回归。 |

主要入口为 `TestDownlinkAdmissionWaitsForDataBinding`、`TestDownlinkFailureEndsOnlyItsSession`、`TestDownlinkControlClosureCancelsData`、`TestAgentReadyWaitsForIndependentDataStream`、`TestMailboxDownlinkPreservesTransportFailure`，以及既有 `takeover_test.go` 回归。

## 反复重连与资源观察

`TestDownlinkRepeatedRestoreReleasesAttachments` 使用 20 个保留邮箱，每个接入 60 次，共 1200 次；始终保持同一底层 TCP 连接和同一控制流。每次均检查接入、消息序号、Close 及旧 CID 拒绝；每轮严格断言客户端和服务端接入表归零，末尾断言物理连接只建立一次。

| 累计接入次数 | GC 后 HeapAlloc（bytes） | StackInuse（bytes） | 协程数 | 两端接入表 |
| --- | ---: | ---: | ---: | --- |
| 200 | 1800968 | 983040 | 17 | 0 / 0 |
| 400 | 1879848 | 1048576 | 17 | 0 / 0 |
| 600 | 1850760 | 1114112 | 17 | 0 / 0 |
| 800 | 1834408 | 1114112 | 17 | 0 / 0 |
| 1000 | 1886080 | 1179648 | 17 | 0 / 0 |
| 1200 | 1918520 | 1212416 | 17 | 0 / 0 |

这是客户端与服务端同一测试进程的资源观察，不是两进程 RSS 或万连内存测试。接入表与连接复用有硬断言；内存、栈和协程为趋势日志，不使用任意阈值改判。当前窗口协程数稳定，堆约 1.72～1.83 MiB；栈有小幅增加，不能据此声称内存完全不增长或长期没有泄漏。

## 正式 Agent 慢端与回放

`TestAgentIndependentDownlinkSlowClient` 分别使用真实 TCP 和 WebSocket，Socket 缓冲缩小至 4 KiB 以稳定制造写阻塞。使用正式 MsgQ gRPC 注册与 Dialer，探针仅计数，不增加接收队列。

以下是首次验收的样本与结果。后续回归发现“计数停住”不足以识别同一次 Write 的持续阻塞，已按[本页补验](#慢消费写入阻塞取证补验)修正测试观察；原始样本不删除，也不继续作为普遍不推进的证明。

1. 慢端不读，向其邮箱追加 128 条、再追加至 256 条消息；每条业务载荷 16 KiB，约 2→4 MiB，未触达既定邮箱上限。
2. Agent 的成功 Recv 计数停在 33，两次追加间不再增长，Socket 写入仍阻塞；同一 gRPC 连接上的健康会话完成上行→测试分派→MsgQ→下行，并能新 OPEN。
3. 慢端先读取 1～64 并上报 Ack=64，再停读；仅取消它的数据 RPC，确认旧 CID 解除接入，健康会话继续工作。
4. 原 SID、新 CID、Ack=64 重连，逐条核对 65～256 及载荷；Logout 返回 LoggedOut，收尾确认接入退出、MsgQ 资源计数归零和服务监听结束。

普通回归及三轮 race 运行均通过，六个 TCP/WS 慢端样本均观察到 33 次成功 Recv。33 是本地 Socket/载荷条件下的观察值，不是新协议限额，也不是期望所有部署都相同的常量。

## 执行命令与结果

环境为 macOS / amd64，Go 1.27.0，grpc-go v1.82.1。本轮未显式改变 GOMAXPROCS。测试使用本机监听权限，不访问云服务。

```sh
# /Users/a47/workspace/tx
GOCACHE=/tmp/tx-downlink-ab-gocache go test ./modules/msgq ./modules/agent ./metrics -count=1 -timeout=90s
GOCACHE=/tmp/tx-downlink-ab-gocache go test ./modules/msgq -run '^TestDownlinkRepeatedRestoreReleasesAttachments$' -v -count=1 -timeout=45s
GOCACHE=/tmp/tx-downlink-ab-gocache go test -race ./modules/agent -run '^TestAgent(IndependentDownlinkSlowClient|ReadyWaitsForIndependentDataStream)$' -count=3 -v -timeout=90s
GOCACHE=/tmp/tx-downlink-ab-gocache go test -race ./modules/msgq/... ./modules/agent/... -count=1 -timeout=120s
GOCACHE=/tmp/tx-downlink-ab-gocache go test ./...

# 分别在 /Users/a47/workspace/txgame/server 和 /Users/a47/workspace/txgameslg/server
GOCACHE=/tmp/tx-downlink-ab-gocache go test ./...
```

以上命令均退出 0。最后收敛了独立审查发现的一个无消费者 `done` channel，再次运行 MsgQ/Agent 全部子包 race 回归通过。全包回归按默认测试入口执行，环境变量控制的外部依赖专项未额外启用，不能把默认跳过视为实测通过。最初沙箱监听失败后使用获准的本地监听权限重跑，没有通过跳过测试规避失败。

独立审查未发现新的 P0～P2；已删除上述无用 channel。历史 A/B 夹具已收敛到正式链路测试，原始 A/B 数值与失败窗口仍保留在[历史报告](downlink-stream-ab-20261109.md)，不将其当作新实现吞吐结果。

## 慢消费写入阻塞取证补验

2026-11-10 后续 Actor 本地回归中，旧慢消费断言出现 `before=14 after=16 writing=true`，单独五次复验又出现 WebSocket `19→22`、TCP `9→12`。该测试直接用 Dispatcher 发布 MsgQ，没有经过 Actor runtime；不能因此归因为 Actor 空闲卸载修复。

本批保留原断言，先在测试内存记录每次 Write 的编号、开始/结束时间、字节数及错误，以及 Recv 的开始/完成与消息序号；只在失败后输出，不在业务产品中增加探针。原样十次复验捕获一次 WebSocket 失败，关键时序如下（相对该测试的首个事件）：

```text
602.822ms   Write #58 开始，写入 12,326 字节
704.684ms   旧测试判断“已暂停”：Recv=19，writing=true
704.810ms   Write #58 成功返回
704.835ms   随后的 Write #59 也成功返回
704.840ms   Agent 开始下一次 Recv → 第 20 条
705.345ms   完成后续写入后，再次 Recv → 第 21 条
705.752ms   完成后续写入后，再次 Recv → 第 22 条
705.783ms   Write #66 开始，至原断言检查时仍未返回
约 800ms    旧断言失败：19→22，writing=true
```

旧判断后约 0.126ms，原 Write 已返回。增加的 Recv 均发生在前一条消息写完之后，最后的 `writing=true` 属于另一次 Write。根因是测试把约 100ms 的暂时平台当成此后持续停住；两端的布尔值无法标识同一次写入。证据没有证明 Agent 在同一次阻塞写入期间预读，也没有定位操作系统为何在该时刻允许写入继续；无需为解释内核时序修改生产链路。

最小修复只位于测试：

- 将 Write 布尔探针改为入口、返回各递增一次的边沿序号，奇数对应某一次未返回的调用；读取 Recv 计数前后核对序号，避免跨代采样。
- 背压断言要求同一次 Write 未返回期间，Recv **调用数和成功数都不能增加**。Write 已换代时，重新建立观察窗口，不把正常写入推进判为故障；仍受原 20 秒总期限约束，没有放宽消息数量或引入允许误差。
- 健康会话的三次收发及新会话接入，必须在同一次慢端 Write 尚未返回的完整窗口中完成。未形成这个窗口便不能通过隔离验收；无效候选的新连接及时关闭。
- 保留每条 16 KiB、128→256 条发布、1～64 读取与 Ack、数据流取消、原 SID/新 CID 回放 65～256、Logout、关闭及资源归零检查；1024 条 / 8 MiB 限额不变。
- 增加可控 Transport 的确定性测试：三条消息已可读，第一条 Write 被 gate 挂起，正式 `writeDownMsgs` 只能 Recv 一条；放行后顺序写出 1、2、3。该测试验证生产循环，不冒称真实 Socket 测试。

验证结果：

| 验证 | 结果 |
| --- | --- |
| 原断言加内存取证，`-count=10 -v` | 1 次失败，保留为根因证据；`buffered-trace-red.log` |
| 修正后的真实 TCP/WebSocket，`-count=10 -v` | 20 个传输样本通过；`green-network.log` |
| 最终背压、隔离、Ready、数据流失败中断及确定性测试，`-race -count=10` | 全部通过；`race-final.log` |
| 临时 overlay 在首写前故意增加一次 Recv | 确定性测试按预期失败：调用数与成功数均为 2，产品 `session.go` 摘要不变；`negative.log` |
| tx `go test ./...` | 全包通过；`tx-full.log`。默认跳过的外部设施专项不计作已执行 |

主要证据：`/private/tmp/tx-slow-consumer-20261110/`；确定性正/负向记录：`/private/tmp/tx-downlink-backpressure-20261110/`。最初逐事件同步输出未复现，随后改用内存记录捕获上述失败；不把前一批偶然通过代替根因证据。

本批未修改生产代码、配置、协议、两组客户端或应用工程，没有重跑云测试或性能基准。修复目标是准确验证既有背压与隔离契约，不改变消息接纳、网络流控或缓冲策略。此前 Actor 验收的全包失败是其当时结果，本次补验通过独立记录，不覆盖原失败。

## 后续验证

本轮两项本地工作完成。下一阶段可在明确提供的目标环境上验证完整万连 20/50：分别报告计划分母、完成率、延迟、资源占用和慢端隔离；不因本地功能通过自动租赁机器，也不预先承诺独立流一定更快。
