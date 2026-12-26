# GD3-C5 · 业务 Unary 联合验收与旧路径退役

> 本文保留验收当时的结果。文中 `drpc/` 指当时的 `tx/internal/transport/drpc/`，该包已在 [GD4-D5](../IMPLEMENTATION_PLAN.md#gd4-d5) 退役。

2026-12-26，本机隔离 etcd、Redis、MongoDB。比较同一工作区在 GD3-C4 完成后和本次删除后的制品。两次均从源码构建普通服务端与 txbot，使用 test 配置的独立副本。未使用旧目录就绪检查。删除前先通过 157 个针对性普通用例，覆盖 Gate、Link、实例装配、会话及调用收尾，再对照下文的跨进程场景。

## 调用方与删除条件

| 退役项 | 使用方核对与承接位置 |
| --- | --- |
| Mesh 监听、登记、拨号、裸地址与 Node 服务登记 | 生成的 Actor Call 已使用实例定向 Unary。迁移仍在直接使用 Mesh 的[组合与分离部署](../../server/service_node_rpc_test.go)、[目标 Provider](../../server/actor_provider_test.go)及[连续启动](../../server/node_deployment_test.go)夹具。去除 `cluster.Client`、`cluster.Mesh`、`MeshClient`、Node 的 `RegisterService`、旧通信记录中的 `methods` 和 `mesh` 及 `transport.grpc.server.addr`。新接线见[实例 RPC](../api-reference.md#内部调用与-grpc-控制端点) |
| DRPC 重复确认命令、请求关联和回执恢复 | Bind、Subscribe、Unsubscribe、IsOnline 及显式确认的 Push、Multicast、Broadcast、Publish 由 [Gate 命令](../../internal/cluster/gatecmd/commands.proto)返回结果。仅间接 UID 单播收到明确缺失且零接纳的回执可按条件改投一次。[超时、混合错误与慢目标](../../internal/cluster/link/gate_test.go)不触发整批重投 |
| GetIP、Disconnect、Stat、Unbind、GetState、SetState 远程命令 | 五仓未找到独立远程使用方。接入方已有本地连接、计数、精确断链与条件解绑能力，成员状态归发现与宿主。未向业务公开新的取址或状态改写权限 |
| 远程 InspectSession 与专用 protobuf 消息 | 会话查询走[本地路由器](../../modules/msgq/admission_client.go)读取权威许可。原通用 RPC 测试改用独立夹具。[服务描述符](../../tests/msgq_grpc_test.go)只允许精确终止原 SID。本地查询、客户端回放和 Ack 保持原契约 |

单向 DRPC 暂留握手、心跳和 Deliver、Trigger、Push、Multicast、Broadcast、Publish。握手后旧确认 Push 和普通 Push 的命令号相同。同连接回归（`drpc/live_test.go`）验证非零请求序号不执行、不回执，后续普通投递可达。客户端请求 Seq 和 SID 序号独立保留。此检查不能作为新旧版本混部依据。

## 四个进程的对照

按 Game、Gate A、Gate B、Login 的顺序独立启动，直接核对实例目录的四个身份与三个业务 RPC 端点。复用 [txe2e 玩家入口](../../../txe2e/tools/player.py)、[大厅操作](../../../txe2e/tools/lobby.py)和[双 Gate 断言](../../../txe2e/tests/test_dual_gate.py)。两名玩家分别进入两个 Gate，验证选角、Ping、定向通知及频道通知先于响应。随后在 B 重新登录 A 的原角色。

```text
Gate A、B ──选角、Enter──→ Game ──绑定与订阅──→ 原 Gate
Gate B ──精确终止原 SID──→ Gate A ──撤销旧接入
Gate B ──新 SID 可用─────→ 旧频道接纳 0，新频道接纳 1
```

两轮均开启全量 Trace 取证，按 Trace ID、父 Span ID 和方法配对，再用登记的进程身份还原调用双方。逐进程核对 `grpc_client_handled_total` 与 `grpc_server_handled_total`。下表为每轮的实际调用次数，未重复计入客户端和服务端。

| 调用方向 | 方法 | 删除前 | 删除后 |
| --- | --- | ---: | ---: |
| Gate → Game | CreateRole、SelectRole、Enter | 2、3、3 | 2、3、3 |
| Game → 本实例 | CompleteCreation | 2 | 2 |
| Game → Gate | Bind、Subscribe、Push、Publish | 3、3、1、6 | 3、3、1、6 |
| Gate B → Gate A | TerminateLogicalSession | 1 | 1 |
| 远程查询 | InspectSession | 0 | 0 |

每轮按发起进程、接收进程与方法分为 15 组，组内计数一致。24 对调用中有 22 对跨进程。退出时逐个发送 SIGTERM，四个进程均返回 0，隔离目录中服务登记清空。此场景未触发的确认方法由下述测试验证。

## 回归范围

普通与 race 按包执行，分别通过同一组 597 个顶层用例。子测试和额外重复运行不计入总数。

| 范围 | 每轮通过 | 关键证据 |
| --- | ---: | --- |
| tx 集群、传输、实例装配、Actor、会话与观测 | 480 | [授权](../../server/rpc_instance_test.go)、[在途借用与同址换代](../../modules/rpc/client_test.go)、[响应交付](../../modules/rpc/host_test.go)、[panic 与两端指标](../../internal/transport/grpcunary/unary_test.go)、满载关闭（`drpc/stream_test.go`）及重连隔离（`drpc/recovery_test.go`） |
| tx/tests | 5 | 服务描述符、生成入口、资源隔离、最终写回及 [Drained 后正常 Stop 或立即终止再接管](../../tests/kernel_handoff_test.go) |
| txgame/server | 98 | 接入、真实 RPC、迟到响应、[Gate 退役](../../../txgame/server/services/tests/gamecluster/gate_retirement_test.go)及[写回失败保留资源](../../../txgame/server/internal/writeback/process_shutdown_test.go)。崩溃子进程由父用例启动 |
| txgame/server 集成 | 6 | 组合与分离启动、局部配置隔离、回滚重启、邮箱及[真实角色与房间调用](../../../txgame/server/tests/integration/fightroom_test.go) |
| txgen/tests | 8 | 路由选择、来源限制、无正文调用、响应与通知、方法登记及生成数据复用 |

tx、txgen、txgame/gen、txgame/server 和 txbot 全包及测试编译通过。tx 与 txgame/server 涉及的目标包通过 `go vet`。隔离重建 Gate 命令与会话控制的 protobuf 产物，与在用文件逐字节一致。空目录生成并再次导出 txgame/server 的 cmd 和 data 共 172 个文件、txbot 的 cmd 和 data 共 5 个文件，两轮与工作区一致。

**边界**　四进程取证使用普通构建。race 覆盖上表的 Go 回归。未做容量压测，未切换单向帧，也未运行整套集群往返切换。[GD4 和 GD5](../IMPLEMENTATION_PLAN.md#gd4)分别验证单向通道以及工具、版本切换与回退。
