# GD5-B · 同版正式制品联合验收

2026-12-26，darwin/amd64。沿用 [GD5-A 新版](cluster-communication-gd5-a-20261226.md) 的普通 test 程序、工具、选定清单与 txe2e。此次只验证同一版本，未混跑、重编或替换服务端。两版往返按 [GD5-C](../IMPLEMENTATION_PLAN.md#gd5-c) 独立验收。

**[GD5-B](../IMPLEMENTATION_PLAN.md#gd5-b) 通过。** 冻结验收脚本首轮两批共通过 22/23 项。双 Pvp 宿主用例对已退出端点的错误分类过窄，单独复现后修正测试，使用相同制品复跑该项通过。23 个不同场景均有通过记录，未用修正后的脚本重跑其他 22 项。

## 制品与取证口径

- 启动前与结束后核对冻结目录的 75 个文件，另以 `tools/verify.py` 复验新版清单。程序归档 SHA-256 为 `eba3f3eda42fc7fe917f1adc8174adb79d0e72727c9173dcbebae43a6225b301`，服务端为 `c5896a8898c6826dee47a6ea923bc80cf40a4a40eda176e110e67c36aa17dbf9`。
- [系统用例](evidence/gd5-b-20261226/cases.tsv) 记录分组、结果、txe2e 用例标识、秒数、累计服务进程启动数（含换代）、独占依赖容器数。每轮使用独立 Redis、MongoDB、etcd、NATS 和回环端口。核对制品摘要、进程退出码和容器回收。其中 core 与 handoff 为首次两批，second 为原断言复现，repaired 为测试修正后的复跑。25 次执行共启动 115 个服务进程，全部以 0 退出，100 个依赖容器全部停止。另行验证单启、五服组合、带玩家交接、Trace 和资源。补充轮次不计入系统用例数。
- 配套工具只声明单服务和 Game/Pvp 两种顺序的组合。五服合启另用该版程序的 `--services`，复用工具的部署、端点与登记核验。Trace 另通过临时部署夹具传入本地 OTLP 接收端和全采样。冻结文件保持原样。

## 服务实例与关闭

[7 轮单启及空闲组合](evidence/gd5-b-20261226/close.tsv) 中，Login、Gate、Game、Pvp、Sched 各自单启，Game/Pvp 两种顺序另各一轮。Sched 无 Game 也能启动。7 个进程、9 个服务实例的登记分别核对。每轮都由外部 txctl 发起排水。

```text
running → drain → draining → wait-drained → drained
    ├── 此时登记为零，Control 仍可查询及重复 Drain / Wait
    ├── 7 个 Node 的 Redis 正常退出证明均为 1，PTTL = -1
    └── 正常 Stop → 进程退出码 0，Control 不再监听
```

Login、Gate 没有 Node 退出证明，判断它们的交接需检查各自承担的职责。[补充取证](evidence/gd5-b-20261226/supplement.json) 覆盖以下两组真实业务。

- **同进程五服务。** Login、Gate、Game、Pvp、Sched 按正序和逆序各启动一次。每轮 1 个进程、5 个不同实例、4 个 Messaging 端点和 4 个业务 Unary 端点。实际建角、选角、房间创建、开战，分别通过 `FightRoom_Act` 和 `PVP_Act` 投递，由房间状态读回动作数 1、2。离房后短断，原 SID 换 CID，恢复后 Ping 成功。保留玩家接入进行排水，Drained 时 SID 已退役、登记清空、3 个 Node 退出证明齐全。正常 Stop 后退出码为 0。
- **在线 Gate 局部交接。** 两个 Gate 各有一名在线玩家。A 侧领道具后只排水 A，在物理退出前回读 Redis。旧 SID、角色接入记录与 Gate 定位均已撤销，准入 SID 归零，票据水位及过期时间保留，Game 归属不变。其余 3 份登记未变。旧进程仍可响应 Control 时，从 B 重新登录同一角色，获得新 SID，背包与旧进程排水前一致。随后停止 A，B 侧原玩家和新会话均可 Ping，接入记录未变。

## 实际业务与实体归属

[业务取证摘要](evidence/gd5-b-20261226/business.json) 来自同版制品的实际响应、独立查询和退出观察。以接收方效果区分命令提交与执行完成。

| 路径 | 同轮观察 |
| --- | --- |
| 两种组合顺序 | Game/Pvp 共用进程，保留不同实例、独立 Unary 和 Messaging 端点，房间路由与 Game 路由不重叠。双 Gate 各有玩家，每个房间动作数从 1 增至 2。正序组合另查榜单与两个角色的背包、等级，正常写回后停服前后 MongoDB 读数一致 |
| [归属恢复](../../../txe2e/tests/test_ownership.py) | 旧 Game 退出证明从无到有，旧归属保留到后续访问。两台新 Game 可选、两个 Gate 同时选角，本轮一方 Ready，另一方收到 `session_ended`。候选 Role 激活次数分别为 0 和 1，重新登录仍由获胜者承接。并发结果允许变化，关键判据为授权、归属及唯一激活 |
| [会话与回放](../../../txe2e/tests/test_dual_gate.py) | 两侧短断后 SID 保持、CID 更新。各回放 3 帧，首帧与断开前未消费的原帧按字节一致。单 SID 条数和字节越限均能淘汰，实例预算回收后健康接入仍在，Ack 后计费归零。另在大厅控制用例观察到 Ack 6 → 回放 7、8、9 → Ack 10 |
| [跨进程房间](../../../txe2e/tests/test_room_lifecycle.py) | 首次动作经 [Game 发出 Actor Tell](../../../txgame/server/services/game/modules/fightroom.go)，再由 Gate 直接投递 Pvp。以 Current 和终局帧核对 4 次生效。错房间请求收到关联错误，动作数保持为 1。房间自然结束时 Room 已卸载，Role 在 Game 关闭时卸载。4 个进程分别通过外部控制等待 Drained |
| [有限调度](../../../txe2e/tests/test_sched.py) | Sched 调用 Game 处理全局及 1001 服两项任务，任务完成且 Game 归属一致。两项独立业务计数均从 0 到 1，重复登记后仍为 1，执行 ID 不变 |

### 同版本跨 Game 读写

[换 Game 用例](../../../txe2e/tests/test_combined_services.py)在同一套数据上更换 Game 和 Gate。使用原始排期，不修改时钟或提前触发回写。

```text
旧 Game 领道具并升至 1 级 → Redis 已确认，排期 600 秒
    → 旧 Game 退出，MongoDB 仍为 0 级、背包为空
    → 新 Game 读回相同角色和背包，升至 2 级，修订 +1，排期不变
    → 自然写回，Save 完成一次，在途为零
    → 新 Game 停止，Dirty Index 为零，MongoDB 仍为 2 级、背包一致
```

相对原始到期点，最后一次到期前查询在 −2189 至 −1223 ms 内读到建角基线，到期后查询在 +8 至 +1283 ms 内读到最终状态。时间窗表示外部查询开始与结束，不能据此确定落盘时刻。

### Pvp 旧端点的失败分类

[双宿主用例](../../../txe2e/tests/test_battle_hosts.py)两次在宿主 A 已正常退出、登记撤销后收到 `deadline_exceeded`，原断言仅接受 `operation_failed`。[txbot 恢复](../../../txbot/modules/player/battle.go)复用缓存的凭据和 KCP 地址。新进程 B 使用另一端点，无法代表 A 回应这次握手。单玩家对照中，同一房间在线恢复用时 42 ms，退出后握手在 5.003 秒返回超时。

只修正[已退役端点的恢复判据](../../../txe2e/tools/player_checks.py)。两名玩家各收到一次超时，连接代次分别为 2 → 3 和 1 → 2，原房间、时间线及执行帧均不变，输入保持关闭。旧端点不可达不能证明服务端拒绝凭据。B 的新房间按 60 秒自然结束，仍要求在线宿主场景的输入和恢复返回 `operation_failed`。两名玩家原大厅 SID 均可 Ping 和 Ack。

仅在冻结脚本的副本替换该用例、判据及[反例](../../../txe2e/tests/test_player_checks.py)，不修改封包。非系统回归 168 项通过。若直接使用冻结版 txe2e 重跑，仍可能遇到原断言。配置发布、合服和 Sched 换版需要其他专用制品，不计入本轮 23 项。

## Trace 到达的边界

[脱敏链路](evidence/gd5-b-20261226/trace.tsv) 按轮次、出现次数、进程别名与方法路径、Trace ID 摘要记录。三轮合计 18 批、74 条 Trace、284 个 Span、64 对 Unary。逐段检查资源中的进程身份与服务集合、Span 唯一性、父子关系、方法和类型。每个 Unary 客户端段有同方法的服务端段及远端父标记。未见孤儿段或错误状态。

| 场景 | Trace | Span | Unary 对 |
| --- | ---: | ---: | ---: |
| 分进程，双 Gate、Game、Pvp、Login | 32 | 126 | 27 |
| 同一 Game/Pvp 进程，双 Gate、Login | 30 | 120 | 26 |
| 两个在线 Gate 间换登 | 12 | 38 | 11 |

```text
选角准备    Gate → Game Role.Enter → Gate Bind
大厅入房    Game 的 Gate FightRoom_Enter 根段
              → Role.EnterRoom → Pvp Fightroom.Enter
换登控制    Gate B → Gate A TerminateLogicalSession
```

以上为独立调用链。名为 `Gate FightRoom_Enter` 的根段在[目标 Actor 的接收入口](../../modules/actor/call/observe.go)建立，未计入玩家到 Gate 的网络时间，也不能用于推算单向传输耗时。换登时只观测到一次精确终止调用，旧连接已断、旧 SID 消失，新 SID 已接入且 Ping 正常。观察到旧连接断开时，客户端的 SessionEnded 计数为 0。[换登契约](../design.md#顶号与独占借号时序)核对旧接入和旧邮箱已撤销。已收到链的完整性不能证明没有整条链漏采，未验默认采样率或高负载导出。

## 按实际响应量比较资源

两种拓扑使用相同的双 Gate、双玩家和各自独立的房间。每侧预热 5 轮，正式测量连续两窗，每窗每侧 50 轮，串行交替执行 `System_Ping` 和 [FightRoom_Current](../../../txgame/server/services/game/modules/fightroom.go)。后者经 Game 调用 Pvp 的 `Fightroom.Membership`。校验 Pong 探针号、房间号和战斗状态，逐窗核对发送、收帧、消费与 Ack 增量。每组实际收到 200 个 Pong 和 200 个 Current 响应。

| 部署 | 服务端进程 | 合计 CPU 时间 / 实际响应 | 首尾 RSS 合计 |
| --- | ---: | ---: | ---: |
| 分离 | 5 | 3.697 ms | 134.5 → 139.1 MiB |
| Game 与 Pvp 合启 | 4 | 2.918 ms | 112.4 → 116.6 MiB |

[分窗结果](evidence/gd5-b-20261226/resources.tsv)与[逐进程采样](evidence/gd5-b-20261226/processes.tsv)使用 macOS 的 `proc_pid_rusage`。按进程启动身份核对 CPU 用户及系统时间差，合计后除以实际业务响应数。包含后台工作，排除驱动与 Docker。RSS 可能重复计算共享页。本机有其他并行验收，窗口短，不能据此判断容量、P99、长期内存趋势或进程合并的性能因果。

## 代码回归与证据边界

按冻结清单校验后复制源码，执行定向 `go test -mod=readonly -count=1 -p=1` 及 `-race`。[19 个包](evidence/gd5-b-20261226/go.tsv) 两种模式各通过 352 个顶层用例，含子项 501 个，逐名一致，无跳过。tx 255 个，txgame/server 97 个。末列为包内用例名含子项排序、逐行拼接 LF 后的 SHA-256。

- 覆盖 Unary 在途响应与连接退役、单向收发、会话换代、Actor 准入、[房间凭据到期与终局](../../../txgame/server/services/pvp/modules/internal/room/admission_test.go)、Procedure 排水、可靠任务执行与写回成败。
- [收到 Drained 后立即终止与正常 Stop 的对照](../../tests/kernel_handoff_test.go)使用框架测试子进程。普通正式制品走正常 Stop。真实 JetStream 消费由[专用测试](../../../txgame/server/services/tests/tasks/task_storage_test.go)启用，默认 test 服务未开启项目 TaskQueue。
- 本轮不覆盖跨主机网络、外部依赖故障、云端容量或新旧版本共用持久数据的切换。
