# 正式 Agent 链路 sendGate 诊断（2026-11-10）

## 本地已确认的阻塞链

后续已完成[单发送者 A/B/B/A 对照](single-sender-ab-20261110.md)：当前原型没有稳定收益，未采用。本文保留诊断阶段的事实与候选描述，不表示该候选仍待执行。

**长等待可以在正式 Agent 链路复现，不需要把上行改成每 Session 一条流。** 当前 Agent→Game 仍按目标实例复用 CallStream。本轮未修改生产发送组织、取消、重投、邮箱或流控参数。

共享流逐条移交发送权；获得资格的协程还要等待调度，进入 Send 后又可能等待 gRPC 的本地写额度。这两处暂停会延长该共享流的发送间隔，后面的 Session 同时等待。增加下行负载后，本地等待明显放大；关闭 profile/trace 后仍然存在。

```text
多个 Session 上行
  → 等待同目标 Game 的 sendGate
  → 获得发送资格，等待协程实际运行
  → gRPC Send
      └─ 本地 writeQuota 不足：持有 gate 等待额度归还
  → 释放 gate，唤醒下一发送者

同时：Downlink Recv → 客户端 Socket Write
      与上行发送、gRPC writer 共用 Agent 的执行与系统资源
```

这是本地复现的具体阻塞机制。它与[七机云端现象](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/cloud-2050-20261110.md)相符，但没有云端 trace，不能将本机各项占比或根因直接外推到 Linux 七机，更不能把客户端全部尾延迟归为 gate。

## 入口、环境和采集边界

复用 txgame `cmd/cluster-perf.sh`：共用构建脚本、外部配置打包、正式 Login/Agent/Game/MsgQ 服务及 txclient `cluster-perf.ts`。完整路径包含账号票据、RoleLogin、MsgQ 接纳、Agent TCP、Actor 投递、Game 下行发布、独立 Downlink 与客户端接收；没有服务端旁路发流。

本机 i9-9880H、8 核 / 16 线程、32 GiB、macOS/amd64、Go 1.27.0。四类服务各两个进程、全部 P2，四个 Node worker；Redis、Mongo、etcd 和 NATS 也在本机。每轮 2000 会话，两个 Agent 各承载 1000；每会话上行 20 次/秒、在途上限 8、5 秒预热、20 秒测量，计划上行始终为 800,000。

对照只改变既有 `--extra-down`：默认 1:1，开启后每次上行平均 2.5 帧下行。后者仍使用 1024 条 / 8 MiB 邮箱，计划下行 2,000,000 帧。固定时间轴、不补发错过的计划、不重投请求；99.99% 与 P99 <60ms 判定保留。较小的本地规模用于定位，不替代万连云验收。

临时 Go overlay 只在现有 `txbench` 本机 pprof 入口增加 trace 与现有 metrics Handler；不修改生产或永久探针文件。前两轮在 Agent A 抓 5 秒 CPU、2 秒 trace 与一次协程栈，后两轮关闭这些采集，最后一轮只抓 2 秒 trace 并立即在前后采集指标。所有轮次保留前后指标及进程资源记录。大协程栈采集会扰动运行，前两轮不作为无采集性能基线。

## 五轮结果

| 轮次 | 下行/上行 | 采集 | 完成 / 计划上行 | 未发送 | gate 均值 A / B | 客户端 P99 |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| extra-2000 | 2.5 | CPU、trace、协程栈 | 500,707 / 800,000 | 299,293 | 79.95 / 75.81ms | 1196.06ms |
| equal-2000 | 1 | CPU、trace、协程栈 | 729,876 / 800,000 | 70,124 | 36.95 / 34.45ms | 656.08ms |
| equal-2000-plain | 1 | 无 profile/trace/协程栈 | 794,732 / 800,000 | 5,268 | 22.59 / 22.37ms | 182.45ms |
| extra-2000-plain | 2.5 | 无 profile/trace/协程栈 | 573,152 / 800,000 | 226,848 | 68.21 / 56.16ms | 1108.71ms |
| extra-2000-trace | 2.5 | 仅短 trace，同窗口指标 | 694,001 / 800,000 | 105,999 | 43.19 / 41.82ms | 712.99ms |

五轮全部未达既有验收阈值，已尝试请求均完成、失败请求数为 0；完成数包含原结果单列的迟到，不能据此称为窗口内全部完成。下行完成数、迟到和各进程指标保留在[机器记录](validation/agent-sendgate-diagnosis-20261110.json)，不缩小分母。

无 profile 对照仍有 56～68ms gate 等待，排除“仅采集导致长等待”；减少下行后降到约 22ms，支持上下行竞争会放大等待。各轮存在明显波动，不能把相差的毫秒数当作下行独占成本，也不能据此承诺某项改造的收益。

## 同窗口 trace：不是单纯 Mutex 排队

最后一轮对 Agent A 的指标紧邻 trace 前后采集。指标区间略宽于 2 秒 trace，包含约 33,589 次上行 dispatch、526 个发送阶段样本；gate 抽样均值 52.77ms，dispatch 均值 52.67ms，发送包装抽样均值 49.32µs。

| trace 观察点 | 事件数 | 平均耗时 | 解释 |
| --- | ---: | ---: | --- |
| `callStream.lockSend` 阻塞 | 30,800 | 53.16ms | 后续 Session 等待共享发送资格 |
| `TellStream` 释放 gate 后，下一发送者从 runnable 到 running | 30,799 | 60.98µs | 每条发送移交会遇到调度等待 |
| `writeQuota.get` 阻塞 | 131 | 12.10ms | 发生在 Agent→Game Send 内，期间仍持有 gate |

131 次阻塞的完整调用栈经过 `DirectTransport.Tell → Sender.TellStream → callStream.send → gRPC SendMsg → writeQuota.get`，已排除将 MsgQ 控制流阻塞混算为上行。第一轮 trace 同样观察到 gate 交接平均 105.38µs，以及 107 次、平均 11.55ms 的相同写额度阻塞；1:1 对照分别为 73.65µs 和 133 次、平均 6.98ms。

`writeQuota` 是 gRPC 本地未写出数据的额度，由 `loopyWriter.processData` 推进时归还；该推进又受 writer 调度、HTTP/2 窗口和实际 I/O 影响。**它不能直接等同于远端 TCP 窗口不足。** 当前证据没有进一步分离这三项的比例，不调整窗口大小或将问题归咎于 Game Handler。

49µs 的抽样 Send 均值并不否定少量 12ms 停顿：停顿占比很低，却会阻塞同流后续发送。当前同窗口没有证明指标漏计，不能将确定性 1/64 抽样自动定性为埋点错误。trace 的累计等待跨多个协程求和，不能作为进程墙钟时间，也不能与 gate 均值直接相减。

## 上下行竞争与远端处理

无 profile 的 20/50 轮，两 Agent 在指标窗口各使用约 1.66 核（P2），没有整段占满两核；但不排除瞬时 runnable 积压、系统调用和同宿主竞争。前两轮 CPU profile 大量样本位于 Socket 读写相关系统调用；这属于本机观测，不外推 Linux 内核开销。

Game 流式入邮箱平均约 7µs，Actor 邮箱等待平均约 1.5～2.6ms；这些阶段没有出现与 gate 同量级的平均等待。Send 的契约仍为本地传输完成，不等待 Game 执行响应。Agent 每连接同步 dispatch，gate 停顿会让该连接后续上行留在读取链路，客户端达到在途上限后跳过后续计划；这解释了“已发送全部完成，但完整计划完成率仍下降”的机制，不能把未发送记成网络丢包。

本轮没有全机 CPU 独占环境，Node、数据库、其他服务和 Agent 共用 Mac；不能凭进程 CPU 均值断言系统资源充足。上一阶段[纯发送切片](sendgate-diagnosis-20261110.md)的微秒等待与本轮的差异，说明必须保留完整链路复核，不能用切片容量替代真实 Agent。

## 最小候选与尚未实施的内容

当前证据足以提出一个限定原型：保持每目标实例一条共享流，让同一发送协程连续处理已等待请求，减少逐条发送权交接；逐条调用 Send，不增加定时等批，不修改 RPC 协议或额外复制消息体。

调用者成功返回仍须晚于本项实际 Send 返回，不改为仅入本地队列；保留等待取消、在途 Send 取消、关闭和同连接顺序边界，错误不重投。对照时同时测请求总等待与发送等待，不能因为旧 gate 指标消失就认为排队消失。gRPC 写额度停顿仍可能限制吞吐，单发送者不会自动解决该部分。

**本轮只诊断，尚未实现该候选。** 不直接换回旧 Mutex、不增加上行流池、不调整 gRPC 窗口或 P 数来掩盖现有问题。云端的最终成因仍需未来同类证据确认；当前不访问云实例。

## 收尾、复现与证据

后四轮各有八个服务退出码 0。第一轮失败收尾的共享 15 秒预算耗尽，仅取得五份退出码 0，不能将其记为八服务正常退出；随后按 PID 核实所有服务已退出。最终按可执行名与本轮路径检查，无 Node/server 残留，复用 `cluster-fixture --action cleanup` 的 ownership 检查清理专用数据成功；没有删除依赖容器或失败 artifacts。一次只读进程检查误匹配自身 shell，原记录保留，修正匹配后复核为空。

```sh
# 本轮诊断使用临时 overlay 与 TXGAME_PROFILE_DIR，原文件及命令清单随证据归档。
GOMAXPROCS=2 TXCLIENT_PERF_TIMINGS=1 ./cmd/cluster-perf.sh \
  --concurrency 2000 --rate-per-session 20 --max-in-flight 8 \
  --client-processes 4 --connect-rate 200 --warmup 5s --duration 20s \
  --extra-down --log-level warn --timeout 8m --artifact-root /指定本地证据目录
```

删除 `--extra-down` 即为 1:1 对照。原始命令、临时 overlay、五轮 artifacts、profile/trace、分析脚本和清理日志归档到 txgame `dist/acceptance/agent-sendgate-20261110`，沿用 `/dist/` 忽略规则；摘要和源文件 SHA-256 见[机器记录](validation/agent-sendgate-diagnosis-20261110.json)。未修改运行实现，不重复整库、SLG 或云验收。
