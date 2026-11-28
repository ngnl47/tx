# N2 当前能力与适用验证证据

整理日期：2026-11-28。本文归并既有记录，**本次没有运行测试、重新构建或压测**。下列结果属于各自执行日期的工作树，不是当前工作区的一次统一验证。N2 分批交付与文档收口完成；N3 当前结果另见[分类总表](../../../txgame/docs/acceptance/n3-entry-map.md)，不改变本页历史结果的构建归属。

## 构建与证据使用规则

- E1～E6 原记录没有保存可复核的 Git 树摘要或二进制 SHA256；不能给它们补造版本号，也不能证明六组结果来自同一份构建。
- 原记录中的临时日志路径仅用于定位原始输出；本次没有重新确认文件仍存在。正文中的通过、耗时和测试数量均为原记录结果。
- 当前测试位置来自静态源码核对，与原运行命令分列。测试后来调整过时，不能把原成绩自动赋给当前用例。
- 当前玩家入口固定 WS。E1～E6 的 TCP 或双协议结果仅用于当时的原生接收、绑定、顺序及邮箱契约，不充当当前 WS-only 正式包证据。
- 当前 WS 正式包证据见[WS 验收](due-ws-only-20261127.md)：SHA256 `4bdfb5b8e38b5cbe99330204d6a4bc89a7a82033b6e071ba86149682f5913b6f`。该摘要只标识那一批普通 test 包，不标识之后调整包大小配置等变更后的工作区。
- 最近的 WS 原生队列超时、SID 全接管及回放定向结果见[fork 清单](../due-fork-retention.md)，包大小和配置结果见[原生包契约](due-native-packet-20261127.md)、[运行时配置](due-runtime-packet-config-20261127.md)。这些也不拼接为 N3 验收。

## 当前有效断言与入口

下表代码路径相对工作区根目录。它描述当前断言位置，不声称本次执行。

| 能力 | 当前入口 | 断言与限制 |
|---|---|---|
| 原生 Gate 接收与发现 | `due-slow-client/cluster/gate/native_receive_test.go`、`delivery_discovery_test.go` | 连接身份、同连接顺序、成员更新/摘除、关闭后拒绝；测试用原生 TCP 不意味着应用保留 TCP 玩家入口 |
| 服务装配与关闭 | `tx/server/service_node_rpc_test.go`、`tx/server/cmod_node.go` 对应测试 | Login 不创建 Node、每服务 Node、登记顺序、跨 Node 调用及关闭；存储依赖保留到工作结束 |
| Role 首次绑定 | `txgame/server/services/tests/duegame/native_delivery_test.go` 的 `TestNativeRoleFirstBindingRace` | 候选中唯一获胜 NID、实际激活归属；当前证据另见[归属权限验收](due-room-ownership-20261127.md)，不把 E4 的其他实体竞争成绩冒充本用例结果 |
| Call 取消和消息顺序 | 同文件 `TestNativeQueuedCallCancellationAndOrder` | 队列中的 Call 取消不执行，后续 Tell→Call 保序；不等同于取消已经执行的业务 |
| 退出确认与候选选择 | `tx/modules/actor/location/redis_test.go`、`location_test.go` | 幂等退出记录、跨连接读取、取消失败可见；仅同服务 Work 节点可首次绑定，旧绑定不随候选变化漂移；不是 Redis 宕机持久性证明 |
| 登录与短断 | `txgame/server/services/gate/native_login_test.go` | AccountAuth、RoleLogin、Ready、取消准备、原 SID 恢复、迟到下行与绑定释放 |
| 批量与频道隔离 | `txgame/server/services/gate/native_batch_test.go` | 无 SID 不接收业务；Conn/User 收件范围、短断订阅、跨 Gate 频道、部分溢出及预算隔离；无 SID 不回退 socket |
| 容量与新登录 | `txgame/server/services/gate/native_mailbox_capacity_test.go` | 1024 条／1 MiB 恰好上限可用，额外消息淘汰目标 SID；健康 SID 不受影响，重登/快照及预算回收 |
| 结束 SID 与单帧边界 | `txgame/server/services/gate/native_managed_end_test.go` | 结束 SID 不裸推送/订阅；回放头计入正文上限 |
| 进程故障接入 | `txgame/server/services/gate/native_crash_test.go` | 保留 Attached、撤销未确认拒绝、旧 owner 期限结束后新票接纳；不承诺业务 Actor 异常自动接管 |
| Pvp node 独立投递与 SID 回放 | `txgame/server/services/gate/network_pvp_delivery_test.go` | 来源 NID、目标 UID、次数与顺序；Notify→Pong、旧 CID Ack 隔离、源 Pvp node 退出后原 SID 仍可回放 |
| Room 业务生命周期 | `txgame/server/services/pvp/actor_integration_test.go`、`modules/internal/room/module_test.go` | 业务截止、缺失/过期拒绝、健康 Room 不受其他拒绝影响、业务结束显式销毁；独立于 SID 缓冲 |
| 排水与写回 | `txgame/server/services/tests/duegame/`、`txgame/server/services/pvp/service_test.go` | 原 Hook/Handler 完成、有限写回重试、错误聚合与非零退出；详见[驻留与写回验收](due-native-resident-20261127.md) |

## PVP 取证边界

```text
Pvp node → Proxy.Deliver → Game node → 生成 Route / Context.Next → 观察 Handler
Pvp node → Proxy.Push（Notify → Pong）→ Gate node SID 邮箱 → 当前 WS 客户端
                                              └→ 断链迟到响应 → 原 SID 回放 → Ack 裁剪
```

反向投递没有前置 Game node→Pvp node RPC，因此不是正向 Call 的回执。测试观察 Handler 只记录来源、目标、执行顺序和次数，不代表完整建房业务，也不新增生产协议。

下行使用已有 DTO 和 BON 正文，核对 Route、ProbeID 和回放序号。已收未 Ack 和断链后迟到消息均保留；源 Pvp node 退出不删除 Gate 的 SID 邮箱。旧 CID Ack 被拒绝且新接入积压不变。业务建房与到期、生产编解码和玩家直达由正式业务及 WS 包验收分别证明。

## 已有运行结果

### E1：正式运行时与生成调用，2026-11-26

适用构建：当日 N2 工作树；玩家接入仍含 TCP/WS，未记录二进制摘要。

- tx、txgame/server、txgen：`go test ./... -count=1 -timeout=180s` 通过。生成器含生成整包编译及 Due Node 接线；环境开关跳过项不计通过。
- 显式启用本地 Redis/etcd 后，tx RPC Host、接入身份、邮箱、框架装配、server 和 tests 的 race 通过。
- txgame Gate 与 integration race 通过，包含正式 Network 与 Role→PVP 集成。
- pump 定向及整组 race 通过，验证阻塞 Push 不预读、同 SID 顺序及健康 SID 独立推进；这是可控连接断言，不证明真实网络吞吐。
- txclient `npm run check`、`npm test` 通过：当时 169 项、0 跳过。当前测试数量不从此数推导。
- 当时 `go mod tidy -diff`、`git diff --check` 通过。

原记录日志位置：`/private/tmp/n2-runtime-retirement/`。

### E2：原生 Gate、服务装配和内部调用，2026-11-27

适用构建：当日原生 Gate 收包接线；部分登录验证尚未使用最终正式 Network，不作为当前登录完整性证明。

| 模块与原有效命令 | 原结果 |
|---|---|
| Due：`go test ./cluster/gate -count=1 -timeout=60s`，同包 `-race` | 均通过 |
| tx：`go test ./server -count=1 -timeout=120s`，同包 `-race` | 均通过 |
| txgame 内部业务调用与接入包普通/race 回归 | 最终通过；不保留已失效的包路径作为执行命令 |
| tx、txgame/server：`go test ./... -run '^$'` | 全包测试编译通过，不等于全包执行 |
| 受影响包 go vet | 通过 |

有效断言为连接身份与顺序、成员摘除、关闭拒绝、生成响应、业务错误、Hook/Task/写回顺序。隔离客户端预置 UID，不含完整登录认证。

原记录日志位置：`/tmp/n2-gate-api-retirement/`。

### E3：正式 Network 与邮箱，2026-11-27

适用构建：当日正式 Network 接入，仍含双协议及早期未托管回退；该回退行为不属于当前契约，不纳入有效断言。

- txgame 正式 Gate 与内部业务调用包 race 通过，覆盖 HTTP/Account 数据、生成调用、关闭写回及失败退出。
- txgame/server：`go test ./... -run '^$'` 编译通过。
- tx：`go test -race ./modules/msgq -count=1 -timeout=120s` 通过，覆盖预算并发跨线、Ack 取消回收、接纳与广播。
- 当时 Gate 接入包 go vet 通过。

有效结果限于准备取消、登录/恢复、旧 CID、订阅、容量和预算等持续保留的断言。当前“所有业务进入 SID、无 SID 不回退”以[SID 全接管验收](due-sid-only-downlink-20261127.md)及后续定向结果为准。

原记录日志位置：`/tmp/n2-network-migration/`。

### E4：正式归属、取消与退出记录，2026-11-27

适用构建：当日正式位置实现及生成调用；当前 Role 竞争入口的独立结果见[归属权限验收](due-room-ownership-20261127.md)。

- tx：`go test ./modules/actor/location -count=1`，同包 `-race`，均通过。
- 生成调用的首次绑定及排队取消/顺序定向普通回归、5 次 race 通过。首次绑定用例之后按业务所有权调整，不把当时测试选择表达式作为当前命令。
- txgame：`go test -race ./services/tests/duegame ./internal/duecluster ./services/gate -count=1 -timeout=180s` 通过；分别为 21.393s、1.462s、12.661s。
- tx、txgame/server 全包测试编译通过，不包括环境开关跳过的专项。

候选必须属于同服务 Work 节点，落败宿主须明确归属拒绝；任意传输错误不能代替该断言。正常退出记录没有 TTL，缺失/查询失败不能授权清旧绑定。原记录日志位置：`/tmp/n2-uplink-retirement/`。

### E5：PVP 独立投递、顺序与回放，2026-11-27

适用构建：当日正式 Network 双协议工作树；以下双协议结果不直接替代 WS-only 包验收。

- txgame/server：`go test -race ./services/gate -run '^(TestNetworkPVPDeliveryAndSIDReplay|TestNetworkMailboxExactCapacity)$' -count=3 -v`，通过，2.942s；当时 TCP/WS 均执行。
- `TX_ETCD_ENDPOINT=127.0.0.1:2379 go test -race ./services/gate ./services/pvp/... ./services/tests/duegame -count=1` 通过；Gate 18.486s、PVP 5.745s、duegame 24.362s。
- `go test ./... -run '^$'` 全包测试编译通过。

本地依赖为 Redis/etcd/Mongo/NATS，使用隔离数据空间，没有持续流量。原记录日志位置：`/private/tmp/n2-pvp-migration-{test,race,regression,compile}.log`。

### E6：服务装配、可靠任务与发布，2026-11-26

适用构建：当日多次续作工作树，未记录统一构建摘要。仅归并持续有效的业务、存储和关闭断言，不保留退役生命周期策略的测试结果作为当前能力证据。

- txclient `npm test` 169/169、`npm run build` 通过；实体号段、Login、真实 Redis 排行榜及有限通知数量定向回归通过。该阶段 Mongo 集成发号未运行，不计通过。
- tx 服务装配与进程关闭定向 race 通过：Login 不建 Node、服务级 Node、完整 Close 后写回与退出确认、失败保留存储依赖及有限重试。
- txgame `go test -race ./services/tests/duegame ./services/game ./internal/process -count=1 -timeout=90s` 通过。真实依赖下 `services/tests/tasks` race 通过，覆盖 Game 启动前任务持久保留、远端 Role 调用、消费后 ACK 与 Redis/Mongo 读回。
- tx JetStream 定向回归实际启用本地 NATS/etcd，通过失败重投、InProgress、永久拒绝死信、投递耗尽恢复和 Stop 超时保留资源。当前普通 RPC 仍不重投。
- `TXGAME_SCHED_INTEGRATION=1 go test -race ./tests/integration ./services/gate/... -count=1 -timeout=150s` 通过，原三包结果为 14.267s、1.243s、5.716s，包含本机分进程 PVP 和 Sched 重启。
- 解包 Sched 发布定向用例通过（62.632s）：正常退出、任务修订/暂停/取消、Game 不可用期间保留 Active ExecutionID、恢复与跨重启去重。**当时使用临时编译 overlay，不能作为标准发布包或全包验证证据**；不保留已失效的 overlay 命令作为现行入口。
- 后续服务装配批次 tx、txgame、txgen 全包默认测试通过；tx server/framework 最终 race 通过。正式组合及拆分 PVP 两个子用例实际执行并通过（7.00s）；专用任务存储专项另行启用并通过，默认 skip 不计通过。
- 成员 Watch 回归验证每轮取消和恢复快照；本地邮箱回归验证容量、预算、跨 Gate 撤销及部分广播。下行批次 tx、txgame 全包测试、txgen 回归及显式依赖定向 race 通过。

当前可靠任务断言入口为 `tx/internal/taskqueue`、`tx/tests` 及 `txgame/server/services/tests/tasks`；发布与编排断言位于 `txgame/server/cmd/internal/deploytest`。这些是当前源码位置，未在此次重新执行。

原记录日志目录：`/private/tmp/n2-assembly-cleanup/`、`/private/tmp/n2-slot-retirement/`、`/private/tmp/n2-downlink-retirement/`。原解包 Sched 产物为 `txgame-sched-release-3977274200`；本次未确认临时产物仍可用。

## N2 收口与 N3 边界

2026-11-28 仅核对当前调用、断言位置与上述证据归属，完成文档收口。N2 无已知剩余实施阻塞；这不构成全库无缺陷保证或当前构建的新测试结果。

N3 当前证据按[主线计划](../due-native-routing-plan.md)独立登记，本页仅承担其明确继承的 N2 断言。不新增 fork、不自动运行验收或压测。
