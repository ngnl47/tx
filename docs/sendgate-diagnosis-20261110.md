# Agent→Game 共享发送等待的本地诊断（2026-11-10）

## 结论与范围

本篇保留纯发送切片阶段的证据。随后已在正式 Agent 上下行路径复现长等待，定位到发送权交接调度和持有 gate 的 gRPC 写额度阻塞，见[后续正式链路诊断](agent-sendgate-diagnosis-20261110.md)。下文的“下一步”是该切片阶段的判断，不表示需要重复执行；云端最终根因仍未确认。

**每 Session 独立 Stream 没有扩展到 Agent→Game。** 本次下行改造只拆分 MsgQ→Agent 的数据流；Agent→Game 仍按目标实例复用一条 `CallStream`，同流发送由 `sendGate` 串行化。两 Agent、两 Game 的正常拓扑对应四条上行共享流，不是万条上行流。

本地饱和切片能复现“Send 很快、等待 gate 很长”，但按单 Agent 的计划速率均匀发起时没有复现云端 57ms 等待。因此，已排除上行误用每 Session 流的怀疑；**云端长等待的完整根因仍未确认**，不能宣称换锁、增加流或删取消监视即可修复。

七台云实例已由用户退订，第四轮在发流前失去 SSH 连通，未取得云端 CPU/trace。完整失败结果、第四轮证据限制与归档见 [txgame 七机报告](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/cloud-2050-20261110.md)。本轮只做本地诊断和文档归档，不改生产实现、不重投请求、不运行新云验收。

## 实际复用路径与历史变更

```text
Agent 逐连接读取上行
  → Dispatch：每次建立 5 秒操作期限
  → DirectTransport.Tell
  → 进程 RPC Sender：按目标 endpoint 复用连接，校验 InstanceID
  → grpcConnection.getCallStream：本连接复用一条 CallStream
  → 等待 sendGate → gRPC Send → 归还发送权
```

发送完成不表示远端 Actor 已接纳或业务执行完成。Caller 的等待不包含远端业务回执；Call 的响应等待也在 gate 之外。

```text
tx/
├── internal/framework/assembly.go     # 创建进程 RPC Sender
├── internal/framework/cmod_actor.go   # Actor 直连复用上述 Sender
├── internal/actorrpc/direct.go        # Tell 转为共享流单向消息
├── internal/instanceconn/             # endpoint 连接缓存及实例更替
├── modules/agent/actor_dispatcher.go  # 每次投递的操作期限
├── modules/rpc/sender.go              # 共享流、发送权、取消监视
└── modules/msgq/mailbox_downlink.go   # 本次独立 Session 下行流，另一条链路
```

`modules/rpc/sender.go`、`internal/actorrpc/direct.go` 和 Agent dispatcher 与本轮开始时 HEAD 无差异。Git 历史显示，`84f095e`（2026-11-02）为允许等待发送权时取消，将 `sendMu` 换成容量为 1 的 `sendGate`，并增加每流一个 `watchSend`。该变更早于本次独立 Downlink；具体源文件 SHA-256 见[机器记录](validation/sendgate-diagnosis-20261110.json)。

## 本地对照方法

环境：macOS/amd64、Go 1.27.0、gRPC-Go 1.82.1、i9-9880H（8 核 / 16 线程）、32 GiB，`GOMAXPROCS=8`。诊断复用 `modules/rpc` 现有测试夹具，通过 `/private/tmp/tx-sendgate-local-20261110` 的 Go overlay 注入，未写入正式测试或实现文件。

- 饱和样本：每条流 2500 个并发调用者、100,000 次发送、128 字节正文；每次调用独立建立 5 秒 Context，完成后取消，与 Agent 的期限使用方式一致。闭环连续发送会产生持续排队，不等于云端固定速率负载。
- 分别测不做传输的 Send 替身及真实 gRPC/HTTP2 `bufconn`；后者仍不包含 TCP、Actor 执行、客户端 Socket 或下行竞争。每个 gRPC 样本核对收到全部消息，并断言只建立一条流。
- 四种变体交替运行三轮，保留所有样本，不筛除慢轮。`old` 使用 `84f095e^` 的 sender；另两种分别只去掉取消监视、只把 gate 换回 Mutex。**这些变体削弱取消契约，仅用于无取消发生的因果对照，不能发布。**

下表为三轮均值的中位数和每轮 P99 的范围；速率是发送切片的每秒完成数，不是完整业务吞吐。

| gRPC 发送变体 | 调用平均耗时中位数 | 各轮 P99 | 完成速率中位数 |
| --- | ---: | ---: | ---: |
| 当前实现 | 10.99ms | 14.36～14.85ms | 222,735 次/秒 |
| 旧 Mutex 实现 | 5.99ms | 45.83～51.41ms | 349,898 次/秒 |
| 当前 gate，仅去掉取消监视 | 9.75ms | 11.64～16.92ms | 252,112 次/秒 |
| 当前取消监视，仅换成 Mutex | 7.10ms | 33.96～42.79ms | 309,980 次/秒 |

当前实现的 gate 抽样平均等待为 10.84～12.21ms，发送包装平均为 1.86～2.33µs。不做网络传输时，当前实现仍有 5.73～7.43ms 调用均值；说明共享发送权竞争与交接本身就可以形成等待。只去掉监视的无传输对照有一轮 P99 为 68.31ms，原始异常波动保留，不据此推算稳定收益。

Mutex 对照改善平均耗时，却放大长尾，等待分布更不均匀。不能把平均值改善解释为尾延迟改善；也不能为此撤回等待取消和正在 Send 的取消保证。

## 执行轨迹：队列等待与唤醒延迟分开看

对当前 gRPC 饱和样本单独采集 Go trace，避免把带 trace 的耗时混入上表：

| 观察点 | 轨迹结果 | 可以说明什么 |
| --- | ---: | --- |
| `lockSend` 阻塞 | 100,001 个事件，平均约 12.98ms | 大部分调用时间在等待发送资格 |
| 归还 gate 后，被唤醒发送者从 runnable 到 running | 99,999 个事件，平均 2.37µs | 本样本不是单次唤醒后迟迟无法运行造成毫秒等待 |
| gRPC `writeQuota.get` | 1 次阻塞，6.08µs | 本样本长等待不是 gRPC 写额度持续耗尽 |

`sync` 和 `sched` profile 记录的是不同阶段；累计值对多个协程求和，不能当作进程墙钟时间。有限发送服务时间与逐项发送权交接，被大量排队调用者共同等待，足以放大每个请求的等待；本轨迹不能排除云端真实 TCP 流控或不同调度竞争。

## 按单 Agent 计划速率补测

另外使用当前实现、5000 个模拟会话、两个目标流，每会话每秒 20 次，均匀错开发起，运行三次 3 秒样本。每轮计划 300,000 次，迟过一个周期则记为未发送，不补发；实际三轮各发送并收到 300,000 次，未发送与错误均为 0，每个目标只建立一条流。

| 指标 | 三轮范围 |
| --- | ---: |
| gate 平均等待 | 6.09～7.84µs |
| TellStream 调用平均耗时 | 10.37～10.76µs |
| TellStream 调用 P99 | 0.192～0.235ms |
| 本地发生器计划发起延迟 P99 | 0.642～0.869ms |

这证明本机纯发送切片在该计划量下没有形成持续长队列；**不能证明单 Agent 的完整 20/50 链路达标**。真实 Agent 同时承担读取、路由、下行 Recv 与 Socket 写入，远端 Game 也有实际消费，本样本没有这些竞争。饱和测试的“可形成排队”与本节的“固定速率未复现”必须一起保留。

## 保留的边界与下一步

已重新运行现有发送/开流取消、等待者取消隔离、迟到取消、真实 gRPC 流控取消、Tell 不等待远端接纳及 Call 单项取消测试，全部通过。没有修改实现，不重复整库或应用集群回归。

下一步优先在本地正式 Agent 路径采集同一时间段的发送等待、发送耗时、调度及下行竞争，确认长等待出现条件；不直接增加 Stream 数量。如果确认逐项交接是主要成本，最小候选仅改共享 sender：单发送者连续处理已经等待的请求，不人为等批，不改变同连接发送顺序，调用成功仍晚于实际 Send 返回。待发送取消只移除本项，正在 Send 的取消保持现有流失效边界；失败不自动重投。先做可撤销原型对照，改善不足则不合入，不能只把 gate 等待换成队列等待就宣称解决。

本轮证据不足以批准这项生产改动，也不足以把云端约 520ms 全部归因于 gate。云端 1/64 的阶段抽样可能遗漏个别阻塞，且与客户端时间范围不同；云端根因及完整吞吐需要后续证据。

## 复现与归档

[机器记录](validation/sendgate-diagnosis-20261110.json)保存全部 24 个饱和样本、三次固定速率样本、trace 汇总、环境和源码摘要。原始 overlay、旧实现对照、日志、trace 与复现说明归档到 txgame 的 `dist/acceptance/cloud-20261110/sendgate-local.tar.gz`，每个文件及归档摘要在同目录 `manifest.json` 中；该目录已被既有规则忽略，不提交原始数据或测试二进制。

```sh
# 在与记录对应的 tx 工作区运行；先按归档说明恢复临时路径。
go test -overlay=/private/tmp/tx-sendgate-local-20261110/current_overlay.json \
  ./modules/rpc -run '^TestLocalSendGate$/(noop|grpc)/per_request/2500' -cpu=8 -count=1 -v
go test -overlay=/private/tmp/tx-sendgate-local-20261110/paced_overlay.json \
  ./modules/rpc -run '^TestLocalSendGatePaced$' -cpu=8 -count=3 -v
```
