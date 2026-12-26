# DA5-C · 状态作用域与关闭契约

> 历史验收。文中旧 Mesh 源码可在 tx 的 `8ac1871f2293` 查看，替代路径见 [GD3-C5](cluster-communication-gd3-c5-20261226.md)。

2026-12-20，`feature/due-absorption`，Go 1.27.0，darwin/amd64。按 [ADR 0005](../adr/0005-due-absorption.md#ownership) 检查迁入后的状态所有者。DA4-D 已移除 Container，继续由宿主统一协调关闭。本轮修复两个启动与关闭交叠时的存量问题，保留通信协议、部署配置、进程 Running 时点和绑定等待计数。

## 两处先复现的故障

在修复前的工作区使用以下命令复现。对照 tx 基线 `9cdae07` 的启动、关闭与排水协调器，两个触发条件在吸收前均已存在。

```sh
go test -race -count=1 ./internal/framework -run '^Test(ControlDrainDuringStartup|StopDuringConfigResolution)$'
```

1. [配置解析期间关闭](../../internal/framework/server_lifecycle_test.go)触发 race。Start 发布整份配置时，Stop 在等待启动完成之前读取关闭期限。现在[发布](../../internal/framework/server.go)和[读取](../../internal/framework/shutdown.go)共用宿主锁，配置解析和等待都在锁外。Stop 按调用时已发布的配置取得总期限，解析未完成时沿用基础配置，等待启动结束后不重置计时。
2. [启动期间调用真实 Control RPC](../../internal/framework/control_test.go)，修复前 WaitDrained 返回 drained，随后服务却进入 running。协调器复用这次成功，重试没有执行排水。现在宿主先在锁内核对启动状态，未完成时返回 `lifecycle.ErrNotReady`，不读取装配中的资源。[原协调器](../../internal/framework/drain.go)将该轮记为 failed，启动成功后允许重试。测试同时确认重试后服务实际进入 Draining。

```text
Control 收到排水请求
    ├── 宿主仍在启动 → failed → 启动成功后重新发起
    └── 宿主启动完成 → 封闭准入 → 已接纳工作排空 → drained
```

进程 Running 只表示基础设施就绪。控制面排水完成后，仍由 Stop 负责事务排水、最终写回及退出确认。

## 状态与资源边界

| 对象 | 所有者及验证 |
| --- | --- |
| Packet 与运行模式 | [Cluster.Open](../../modules/cluster/resources.go)按本次配置创建 Codec，保存通信模式和监听地址。[两个同时存活的宿主](../../modules/cluster/resources_test.go)分别按 1024 和 4096 字节接收完整 SID 回放正文，验证内层路由、负序号和多一个字节时的提前拒绝。debug 与 pre-release 对应 Link 故障冷却配置 0 和 5 秒。该值是配置断言，未计时测重拨 |
| 固定帧格式 | [protocol](../../protocol/packet.go)只为完整内存帧复用固定包头。Gate 借用所属 Cluster 的 Codec，[KCP](../../modules/network/kcp.go)和[独立客户端](../../client/client.go)按各自参数创建 Codec。没有需要在停服时重设的全局包长 |
| 公布地址 | [部署配置](../../modules/cluster/deployment.go)在每次打开时读取。[连续两次启动](../../server/node_deployment_test.go)在同一目录改写配置，互换 Node 和 Mesh 的 localhost 与 127.0.0.1，独立查询 etcd，核对实际动态端口、TCP 可拨与退出注销。[Gate](../../modules/gate/gate_test.go)内部登记与玩家监听独立。未验证跨机或多物理网卡可达性 |
| 日志 | [进程默认记录器](../../log/log.go)由启动装配，Writer 的提供者管理其寿命。实例解绑保留当前输出，上一轮解绑不覆盖新绑定。[并发验证](../../internal/framework/logging_test.go)在同一 Handler 下向无锁 Writer 写默认与命名日志，覆盖 JSON、console、身份及级别切换。Mesh panic（`internal/transport/mesh/mesh_test.go`）保留服务端方法、身份和堆栈，调用端收到脱敏错误 |
| 观测身份 | [实际进程入口](../../../txgame/server/cmd/server/identity_test.go)按 debug、test 连续启动并在服务工厂注入失败。检查新的发现 ID、环境、服务名、日志级别、Actor 与下行计时开关。每次回滚后解除 process_info、Trace Provider 和 Gate 采样器。[OTLP 回环](../../../txgame/server/internal/telemetry/trace_test.go)另核对指标、日志、导出资源的身份一致性。进程累计指标保留，未承诺同一进程同时绑定多套观测身份 |

## 关闭与持久化

- [Run 与并发 Stop](../../internal/framework/run_shutdown_test.go)共用实际关闭结果。超时不等于回调已返回，后续阶段不重新获得完整期限。[启动回滚](../../server/service_node_shutdown_test.go)等待原 Hook，已完成的服务收尾不会重复执行。
- [Node 注销](../../server/shutdown_result_test.go)及 [Gate 注销](../../../txgame/server/services/gate/shutdown_test.go)失败仍能上报。Hang 登记错误不阻止必要写回，写回失败保留依赖。核对[正常退出确认顺序](../../server/node_location_shutdown_test.go)和[已开工 Actor](../../../txgame/server/services/tests/gamecluster/formal_shutdown_test.go)。
- [写回子进程](../../../txgame/server/internal/writeback/process_shutdown_test.go)覆盖正常、短暂失败恢复、重试耗尽非零退出。[内核关闭](../../tests/kernel_shutdown_test.go)与 Fusion 事务回滚、调度排水和 Save 恢复分别取证。

## 验证范围

使用专用回环 etcd、Redis、Redis Save、MongoDB、NATS JetStream。普通与 race 均用 `GOWORK=off GOPROXY=off go test -mod=readonly -count=1`，按包和顶层用例去重。txgame 的组合启动与正式业务关闭 6 项使用临时副本，仅替换 debug 和测试中的固定回环端口。未修改工作区部署资产。

| 定向范围 | 普通 | race |
| --- | ---: | ---: |
| tx 的宿主、Cluster、通信、控制、指标、生命周期与协议 | 270 | 270 |
| tx 的日志、控制与持久化专项 | 13 | 13 |
| txgame 的进程入口、配置、观测、写回、Gate、KCP、组合启动与业务关闭 | 70 | 70 |
| txbot 的会话与回放 | 30 | 30 |
| 合计 | 383 | 383 |

两轮通过的 29 个包与顶层用例集合一致。仅 `TestJetStreamConsumerProcess` 单独枚举时跳过，由已通过的 `TestJetStreamFormalTaskLoop` 启动。

启动期排水、配置发布与既有启动互斥用例额外重复 25 轮，日志并发、Mesh panic 及关闭期限重复 20 轮，入口身份切换重复 5 轮，均覆盖普通与 race。定向 vet 覆盖 tx 宿主、Cluster、Packet、Mesh、Control 及 txgame 入口与观测包。

**存量差异。** 固定客户端协议的握手没有 Route 和 Seq。[发送端](../../internal/transport/packet/packet.go)按正文上限检查，[读帧](../../internal/transport/packet/read.go)沿用 Due 的数据帧头预算，允许额外 8 字节。临时隔离用例设置接收上限 128 字节，正文 129、136 字节时本地打包拒绝而读帧通过，137 字节时两者均拒绝。此处仅验证读帧，不代表握手认证成功或普通数据帧越界。保留原协议行为，后续调整握手契约时复核。

本轮未做 DA6 无旧仓全量生成与制品矩阵、跨 Game 长周期自然写回或容量压测。
