# DA4-C 跨仓公开契约与正式接线

2026-12-20，`feature/due-absorption`。按 [ADR 0005](../adr/0005-due-absorption.md) 先迁入、再改变装配声明。tx、txgen、txgame、txbot 需要成套构建。保留现行 DRPC、Mesh、BON、SID、服务标识与持久化键空间。未进入通信正式重构。

## 1. 先固定所有权，再切换消费端

| 顺序 | 变更与验证 |
| --- | --- |
| 共享资源 | [cluster.Config.Open](../../modules/cluster/resources.go) 交给进程一个 Owner。它持有 Registry、Locator、Mesh 和退出登记，向服务借出 Resources。共享目录下两个独立 Owner 的关闭、编解码、连接和退出确认见[资源回归](../../modules/cluster/resources_test.go) |
| 服务级 Node | 应用工厂（[DA5-B](due-absorption-da5-b-20261220.md) 已迁移）提供参数，[宿主](../../server/cmod_node.go)确定身份并创建唯一 Node。业务拿到 [actor.Node](../../internal/cluster/node/view.go)，没有启动、销毁和关闭共享连接的权限。保留项目 CMod、NodeSpec 和确认回调，DA5 再处理声明 |
| 静态分派 | [协议模板](../../../txgen/gen/templates/protocol.go.tmpl)与 [Actor 引用模板](../../../txgen/gen/templates/actors.go.tmpl)使用 tx 公开契约。服务方法注册返回错误，由 [Game](../../../txgame/server/services/game/binding.go)、[Pvp](../../../txgame/server/services/pvp/binding.go) 和 [Sched](../../../txgame/server/services/sched/service.go)传回启动方。普通 Tell 不等执行结果，Call 只交付本次结果，结果未知不重投 |
| 接入与工具 | [Gate](../../../txgame/server/services/gate/network.go) 与 [KCP](../../modules/network/kcp.go)走 tx 的接入层。[txbot](../../../txbot/modules/transport/ws.go) 由 [tx/client](../../client/client.go)驱动，保留心跳、握手、错误与回放语义。生成工程与消费工程不直接导入 tx/internal |

[WS 恢复用例](../../../txgame/server/services/gate/native_login_restart_test.go)先复现断开后历史 CID 仍持有物理连接。断开时在同一把锁内清掉连接引用，保留 CID 到 SID 的关系。恢复三代后按首个 CID 发送的迟到消息仍交给原 SID，SID 结束后拒绝。仅验证引用与行为，未测堆内存回落。两项邮箱溢出回归首次失败来自测试夹具把订阅误传成取消订阅，修正后重复三次普通与 race 均通过。

[宿主路由回归](../../server/service_node_rpc_test.go)改为真实成员发现、Gate 与 Node，移除夹具中 Game 与 Pvp 重复公布的目标路由。[退役绑定回归](../../../txgame/server/services/gate/native_login_retirement_test.go)包括未确认退出拒绝恢复、确认后条件清理，以及并发获胜者已更新权威记录但未发通知。

## 2. 关闭结果与持久化安全

~~~text
关闭新准入 → 尝试登记 Hang ── 登记失败 → 保留错误，随 Stop 返回
     ↓
全部服务停止接纳 → 释放本地绑定等待 → 等待原 Actor、任务、关闭钩子
     ↓
Procedure 排水 → 必要写回 → 服务收尾 → 确认正常退出 → 销毁 Node → 释放共享资源
~~~

- [Hang 登记失败](../../server/shutdown_result_test.go)通过提前关闭用例专属通信资源触发。宿主自身上下文有效。首轮写回也失败，Stop 同时返回两类错误，不登记正常退出且存储仍可用。再次 Stop 写回成功，确认一次并释放资源，原登记错误仍可见。
- [真实排水](../../server/node_location_shutdown_test.go)中取消等待不能代替任务实际退出。绑定计数只解除本地等待，权威归属不因停服直接删除。等待未成功、写回失败或退出确认失败时保留必要依赖，按失败阶段继续。
- [正式宿主与 Fusion](../../tests/kernel_shutdown_test.go)移除 B4d 的自制 Node 适配器。真实 Actor 已接纳的 Submit 在 Actor 退出后创建 Fusion 根。第一次快照遇到 Redis WRONGTYPE，第二次写回成功但确认失败，第三次完成关闭。三轮只有一次提交、两次快照和两次确认。另用独立连接领取原 Save 任务，核对 MongoDB 正文与 Dirty、Save 清理。用推进调度时间触发领取，未等待自然回写。
- [正式进程回归](../../../txgame/server/internal/writeback/process_shutdown_test.go)验证容器等待期限不能提前释放连接。最终写回重试耗尽时保留失败数据和 Hang 状态，不登记正常退出。

<a id="deps"></a>
## 3. 依赖和生成

| 模块 | DA4-A 含测试的 Due 包数 | DA4-C | 正式入口 |
| --- | ---: | ---: | --- |
| tx | 69 | 34 | Node、Gate、Link、传输与 Actor 在 tx 内部 |
| txgen | 56 | 34 | 宿主夹具仍引入容器，生成模板及输出不直接依赖 Due |
| txgame/gen | 0 | 0 | 三端导出 |
| txgame/server | 85 | 34 | 普通 server、带 txbench 标签的 server、server-merge 分别从 83 降至 34 |
| txbot | 52 | 0 | txbot 与 txbench 各从 52 降至 0 |

各模块执行 `go list -mod=readonly -deps -test ./...` 和 `go mod tidy -diff`，制品按入口和构建标签另查依赖、实际构建。五个入口均未编入旧 Due 通信内核。三个服务端入口保留容器、日志、配置、模式及其间接依赖。客户端只引入所需的传输包。tx 的 grpc-go 1.82.1、go-redis 9.17.3 和 txgame/server 的 1.83.1、9.22.0 各自不变。迁入 Mesh 链路后 tx 引入 otelgrpc 0.69.0，OTel 从 1.43.0 更新到 1.44.0，与应用一致。

在 txgen 执行 `go run .`，在 txgame/gen 执行 `bash export-txgame.sh` 与 `bash export-txbot.sh`。对当前目录重复导出，以相对路径和文件内容计算摘要。txgen/tests/output 55 个文件、服务端 gen 194 个、txclient/src/gen 18 个、txbot/gen 5 个，二次摘要逐组一致。相对分支起点，受管输出更改 txgen 四份、txgame 八份，Go 客户端与 TS 输出无差异。txbot 的 protocol-cross.ts 普通及 Go 端 race 均通过，覆盖全部命令映射和双向 BON。现有目录可重复生成不能排除历史残留，空目录重建留给 DA4-D。

## 4. 验收口径

Go 1.27.0，darwin/amd64，`GOWORK=off GOPROXY=off GOTOOLCHAIN=local GOMAXPROCS=4`。按包导入路径和顶层测试名去重，普通和 race 两组分别统计。重复次数、子测试、独立工具和跨仓补充检查不叠加。无外部连接的构建未代替真实运行。

| 范围 | 普通 | race | 取证范围 |
| --- | ---: | ---: | --- |
| tx | 420 | 420 | 内核、传输、公开模块、宿主及 framework、六项持久化回归。Registry 独立执行，避免 etcd 压缩影响其他用例 |
| txgen | 461 | 461 | 全包及两项 Luban 补跑。另用 GOFLAGS=-race 复验七项生成包，包含权限、路由选择、空消息、原生邮箱顺序、客户端结果、背包和双 Game 存储 |
| txgame/gen | 5 | 5 | 三端输出参数、路径隔离、真实 Luban 与生成 Go |
| txgame/server | 227 | 227 | Gate、Game 与 Handler、Pvp、Sched、集群与路由、进程装配、正式调用、任务和写回、验收工具 |
| txbot | 134 | 134 | 全包，跨语言交换另由 TS 驱动 |
| 合计 | 1,247 | 1,247 | 本轮定向集合，与 [DA4-A](due-absorption-da4-a-20261220.md) 含旧 fork 的选例不同 |

本机独立 etcd、Redis、Save Redis、MongoDB、NATS JetStream 验证关键路径。部分测试固定使用回环默认地址，正式业务联测通过临时 Go overlay 替换测试依赖地址。另以独立命名空间完成六项合启、拆分与重启集成用例普通和 race，不计入表内。任务夹具将数据与 Save 放在同库，独立 Save 的收尾由 tx 存储集成另验。最初两次 Task 检查用本机 JetStream，按夹具约定保留独有的 source/dead 流，资源后缀为 `sgqdtkpboh2lbkiuymkjdrypla` 和 `4leyau5myznqccrwgibttqwsmk`。最终复验使用随本轮销毁的隔离 JetStream。txgen 整包 race 首轮在 130 秒总时限处超时，改用 480 秒测试上限后通过。Luban 使用现有 .NET 8 运行时，未修改项目配置。子进程入口只由父测试驱动。

## 5. 后续边界

[DUE_ETC](../../../txgame/README.md#L268) 仍提供多网卡地址。`--env` 选择项目配置，原通信模式决定发布与预发布的 5 秒重连冷却。曾复现把两个开关混用时 pre-release 冷却失效，已改为每次打开集群资源时读取原通信模式。DA4-D 退役剩余依赖前应核对这两个入口、日志和容器超时，保留现有调用和关闭证据。未做空目录双导出、Linux 制品验收、容量测试或 600 秒自然回写。
