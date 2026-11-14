# Actor 正常空闲卸载接纳窗口：本地修复验收

日期：2026-11-10。范围仅为 Actor 正常 idle Closing 的本地接纳；没有运行云测试、增加网络重投或修改应用协议。工作区已有账号接入、独立下行流和冷分配改动保持原样。

## 结论与证据边界

旧实现的确定性红测证明：Actor 已处理完消息，进入空闲卸载清理但尚未移出登记表时，按身份提交下一条消息返回 `ErrDeactivated`。新实现保留同一有界邮箱，旧清理完成后再初始化下一代并处理消息。关键状态转换、失败完成和排水回归通过；两组应用 server 全包测试通过。

tx 全包回归本轮**未全部通过**：既有 `TestAgentIndependentDownlinkSlowClient` 的停读稳定计数断言失败，单独五次复验仍有两次失败。该夹具直接从 Agent Dispatcher 发布 MsgQ，不创建或调用 Actor runtime，未发现与本轮生产改动的直接调用关系；完整失败事实保留在下节，不放宽断言，不在本轮扩大修改范围。

后续已单独完成慢消费取证与测试修复，最新 tx 全包回归通过，见[独立下行流补验](independent-downlink-acceptance-20261110.md#慢消费写入阻塞取证补验)。本页保留 Actor 修复当轮的实际结果。

此前云端日志缺少 Actor 身份，仍不能将本地复现等同于云端准备期超时的已证实根因；万连 20/50 的 180 秒验收仍未完成。

## 实现边界

```text
消息处理完成 → idle 到期 → 在准入锁内确认邮箱为空
  → 旧激活 Closing、旧句柄失效，邮箱仍有界接纳
    ├─ 没有后续消息 → 旧清理结束 → 关闭邮箱、释放身份名额
    └─ 首条身份消息 → 预留下一代初始化额度 → 原邮箱排队
        → 旧清理及上下文取消完成
        → 同一 worker 执行下一代归属校验、工厂和初始化
        → 顺序处理已接纳消息

显式 Deactivate / BeginDrain → 关闭新准入
  → 等待已接纳消息、响应回调与全部清理结束
```

- 复用一条 channel 与一个 worker，不增加第二条队列或逐请求等待协程。
- 每一代保留独立激活句柄和上下文，旧 Post、After、Deactivate 不进入或关闭下一代。
- 接续连续占有一个 Actor 身份名额；首条消息仍须取得 Initializations 额度，后续消息复用预留。邮箱满、初始化额度不足、显式卸载和排水仍拒绝新工作。
- Probe 在旧清理结束前保持 Closing，待办数包含下一代消息。Ensure、Retry 和容量预检不因查询而创建下一代。
- 已接纳下一代后开始 Drain，仍等待其初始化、消息、回复及清理；下一代加载失败完成队列中的 Future 并释放额度，不自动重试。
- Type 配置、稳定归属、业务对象生命周期及 Call/Tell 的确认语义不变。契约见[生命周期](service-actor-lifecycle.md)与[API](api-reference.md#数量配额与状态控制)。

## 回归结果

原始证据目录：`/private/tmp/tx-idle-admission-20261110/`。基线 HEAD 为 `70adf320b252952653747b05219514530a226a40`；对比基线采用本轮编辑前的实际工作区源码与编译产物，不将此前未提交改动混入本次前后差异。

| 验证 | 结果 / 日志 |
| --- | --- |
| 先复现旧拒绝行为 | `red.log`：第二条消息在 idle 清理期间被拒绝；旧的空闲拒绝测试随后按新契约调整，显式卸载测试保留 |
| 有界接续 | FIFO、满邮箱拒绝、旧工厂清理与新工厂不重叠、旧句柄隔离、无后续消息时卸载通过；`green-actorhost.log`、`green-passivation-final.log` |
| 容量与失败 | 单 Actor 名额接续、初始化预留复用、Admit/初始化满额拒绝、下一代工厂失败一次完成回复并释放额度通过；控制查询无副作用见 `green-capacity-controls.log` |
| 接收侧不等待清理 | `DirectReceiver.SubmitStream` 适配器依次提交 A、B、A；A 清理时 B 继续执行，A 清理后顺序处理。`green-actorrpc.log`；此专项直接调用正式适配器，不把它称为真实网络复现 |
| Actor/RPC 并发 | `go test -race ./internal/actorhost ./internal/actorrpc ./modules/actor -count=10`；最终结果见 `race-final.log` |
| tx 全包 | `go test ./...`：仅 `modules/agent` 的既有慢消费用例失败，其余包通过；`tx-full.log` |
| 两组应用 | 在 `txgame/server`、`txgameslg/server` 分别 `go test ./...`，通过；`txgame-full.log`、`txgameslg-full.log` |

普通全包测试保留未配置外部依赖时的既有跳过，不等同于外部存储、完整集群或云环境验收。

慢消费失败证据：全包首次 WebSocket 为 `before=14 after=16 writing=true`；随后原样 `-count=5` 复验中 WebSocket 为 `19→22`、TCP 为 `9→12`，见 `agent-slow-recheck.log`。`waitPaused` 仅观察约 100ms 的计数平台和末端 `writing=true`，没有记录同一次 Write 是否连续阻塞。当前实现仍是 `Recv → Socket Write 完成 → 下一次 Recv`；这些日志不足以区分短暂停顿后继续写入与真正违反背压，不能归因于环境，也不能改判通过。下一步应独立补齐写入代次与阻塞区间取证，再判断修正观察方法还是实现。

## 本地性能对比

环境：Go 1.27.0，darwin/amd64，Intel Core i9-9880H，`-test.cpu=4`。分别保存修改前后的测试二进制；每项六组 AB/BA 交替、每个样本 500ms，期间不并行运行回归。以下为中位数，不作为统计显著性或生产容量结论。

| 基准 | 修改前 → 后 | 中位变化 | B/op 前 → 后 | allocs/op 前 → 后 |
| --- | --- | --- | --- | --- |
| 已激活 Runtime.Call | 2.000 → 1.902 μs/op | -4.90% | 432 → 432 | 6 → 6 |
| 本机 gRPC DirectActorCall，1 KiB | 103.105 → 102.437 μs/op | -0.65% | 8,632～8,713 → 8,628～8,720 | 80 → 80 |
| Probe | 37.075 → 38.720 ns/op | +4.44% | 0 → 0 | 0 → 0 |
| 完整冷激活/显式卸载，无配额 | 5.457 → 5.713 μs/op | +4.69% | 1,376 → 1,392 | 18 → 19 |
| 完整冷激活/显式卸载，有配额 | 5.399 → 5.635 μs/op | +4.37% | 1,376 → 1,392 | 18 → 19 |

本轮没有增加每请求分配，热调用样本未见明显退化；冷身份创建因独立的共享邮箱对象增加一次分配。这个成本如实保留，不宣称绝对零开销，也不为消除冷路径的 16 字节引入额外对象池。样本明细为 `benchmark-samples.json`、`benchmark-summary.json` 与 `bench-*.log`；不从本机微基准外推万连上下行吞吐。

## 交付检查

限定本轮差异的独立 review 核对了 channel 单次关闭、旧句柄隔离、同 worker 排水、初始化预留和失败完成，没有发现阻断项。Go 格式及差异检查通过；tx 全包慢消费失败仍为独立未解决项。未改生成器、客户端或应用 Handler，未提交。
