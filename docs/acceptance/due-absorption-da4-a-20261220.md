# Due 吸收 DA4-A 迁移前基线

2026-12-20 · **已冻结迁移前的输入、行为与已知风险，可以进入 DA4-B 核心迁入。** [ADR 0005](../adr/0005-due-absorption.md) 定义目标职责。[实施计划](../IMPLEMENTATION_PLAN.md#da4)定义切换顺序。以下记录描述切换前的实际依赖，不能据此宣布旧仓已可移除。

## 1. 配套输入

从本地提交分别导出干净副本，在同一父目录按仓库名放置。前四仓为 `feature/due-absorption` 的起点。复验使用提交号，避免分支移动影响归因。

| 仓库 | 固定提交 | 用途 |
| --- | --- | --- |
| tx | `9cdae07910e4c3138182b7977cfd0ed917bb2b2f` | 框架、独立注册回归 |
| txgame | `175bdf83e31fc7f4dd53d63e2aeac579ca077693` | 生成入口、五种服务、工具及集成测试 |
| txgen | `7e570115758372144f0c4f954013d657b022e855` | 模板、示例输出和临时包编译 |
| due-for-tx | `41ca232c095a49214e107c1aacf8054dba285fb0` | 实际链接的自主维护版本 |
| txbot | `c3078e4df4d6e9b8e90a1fd669afbd467332de30` | Go 客户端、压测入口 |
| txclient | `33e61ec8fc3593db777769753a54e80b9cd788ac` | TypeScript 客户端 |
| txconfig | `dc19e6c0e33d6b8b4ce19a52e0d05a9b70c34e5e` | 配置生成输入 |
| txe2e | `8ef2652d4fed1d1734070e9ae9569526f115f5b9` | 只作后续多进程验收参照，本次未执行 |

Due 源自 `github.com/dobyte/due` 的 `v2.6.8`（`75fb214d63bee63cde8e6363124c6fae2f32d37f`）。至上述 fork 提交共 83 个文件变更，增加 4,821 行、删除 3,689 行。迁入时保留 [MIT 许可证和 2022 dobyte 版权声明](../../../due-for-tx/LICENSE)、来源及对应提交。按 [Actor A4-F 的源码摘要口径](actor-runtime-a4-f-20261218.md#1-输入和旧路径)重新计算，前四仓全部相同。该比对未纳入部署配置和运行环境。

## 2. 编译和依赖边界

Go 1.27.0，`GOWORK=off GOPROXY=off GOTOOLCHAIN=local GOMAXPROCS=4`。逐模块运行 `go list -mod=readonly -deps -test ./...`，按真实导入路径去重，正式入口另去掉 `-test` 单查。构建用重生成的隔离副本，`go build -mod=readonly`，按 `go version -m` 复核全部制品的模块版本、本地替换和构建标签。

| 平台 | 服务端每个制品 | txbot | txbench | 本轮边界 |
| --- | ---: | ---: | ---: | --- |
| darwin/amd64，CGO 开 | 92 | 33 | 34 | 编译及本机定向测试 |
| linux/amd64，CGO 关 | 93 | 33 | 34 | 交叉编译 |
| linux/arm64，CGO 关 | 90 | 30 | 31 | 交叉编译 |

表中为每个制品实际依赖的模块数，排除主模块。每个平台分别构建 `txgame/server` 的 `./cmd/server`、`-tags=txbench ./cmd/server`、`./cmd/server-merge` 和 `txbot` 的 `./cmd/txbot`、`./cmd/txbench`。15 项全部通过，三个服务端入口在同一平台的模块选择一致。对照组在缺少同级 `due-for-tx` 的干净目录能完成生成，但 15 项构建都因本地替换缺失失败。[DA6](../IMPLEMENTATION_PLAN.md#da6) 必须让这一组独立构建全部通过，并查清无远端 Due 回退。

- [模块文件摘要](evidence/da4-a-20261220/modules.tsv)保存六个消费模块和八个 Due 模块的 28 份 go.mod / go.sum。所有文件摘要表均为相对多仓父目录的路径和 SHA-256，制表符分列，无表头。
- [实际模块版本](evidence/da4-a-20261220/dependencies.tsv)与 [Due 包分布](evidence/da4-a-20261220/due-packages.tsv)的前六个数据列依次为 tx、tx/prototypes/due-registry、txgen、txgame/gen、txgame/server、txbot 的本机含测试闭包。后续 game 合并同平台三个服务端入口，bot 和 bench 分开。版本后 `@` 表示相对该主模块的本地替换，`-` 表示未用。包表 `1` 表示有依赖，最后一列另计实际选跑的 fork 测试包闭包。
- 六模块分别依赖 **69、26、56、0、85、52** 个 Due 包，合并为 85 个。三个服务端入口各 83，两个客户端入口各 52，共用 51。客户端独有 `cluster/client`，五个入口合计 84。余下 `network/tcp/v2` 由 [tx 网络回归](../../server/node_network_test.go)和 [txgame 通知回归](../../../txgame/server/services/game/handler/native_notify_test.go)引入。fork 回归另用 `core/rand` 和 `utils/xrand`，只需保留测试的数据与断言。
- 生产用根模块及 registry/etcd、locate/redis、transport/grpc、network/ws、network/kcp、crypto/rsa。包名跨平台相同，具体文件不同，须保留 stat 平台文件和 [首次绑定嵌入 Lua](../../../due-for-tx/locate/redis/bind_node.go)。未命中的 22 个嵌套模块不自动迁入。未装配的插件与空关闭入口按 [ADR 的删除条件](../adr/0005-due-absorption.md#scope)判断。
- tx 选中 grpc-go 1.82.1、go-redis 9.17.3，txgen 测试为 1.83.1、9.17.3，服务端为 1.83.1、9.22.0。服务端另用 etcd client 3.7.1、MongoDB Go Driver 1.17.9、nats.go 1.53.1、OTel 1.44.0，与 txbot 共用 gorilla/websocket 1.5.3、kcp-go/v5 5.6.72。Linux 服务端多用 procfs，arm64 少用部分汇编相关模块。合并模块时单列版本变化，不能把平台差异或依赖升级误归给包迁移。

## 3. 保留的能力与回归归属

结合[通信保留清单](../adr/0004-cluster-communication.md#retain)、[fork 回归](../due-fork-retention.md)和[目标包职责](../adr/0005-due-absorption.md#packages)核对。目标栏表示迁入后的维护者，实际目录随依赖确定。表中用例均已在普通和 race 下通过。

| 现行调用与必须保留的行为 | 迁入位置与责任 | 代表用例 |
| --- | --- | --- |
| 服务选择后解析所需配置，进程共享身份和日志出口，保留并发安全及跨次启动隔离 | tx internal/framework 管启停，项目提供所选能力的配置，日志接入已有共享输出 | TestCModConfigProviderReceivesResolvedDependencyClosure、TestDiscoveryAutomaticIdentityIsSharedByServicesWithEtcd、TestDueLogConcurrentWrites、TestDueLogRestart |
| Gate、Node 的 DRPC 及 Mesh 监听后公布动态端口，保留定向解析、请求关联、按序投递和失败返回 | tx internal/transport 负责监听、连接、缓冲与关闭，调用者解释完成结果 | TestDynamicPortAllocatedByListener、TestDynamicEndpointReservedUntilStop、TestServerDeliverOrdering、TestMeshUnaryFailureStatus |
| WS、KCP、RSA 握手，包头预留和池化正文单次归还，慢连接超时 | tx client、protocol 提供接入，internal/transport 管理读写资源，txbot 验证客户端行为 | TestPackHandshake、TestPooledMessageOwnership、TestNativePushQueueTimeout、TestFormalKCPRoomAdmissionAndShutdown |
| Cluster 登记、Watch 断线及压缩恢复，注销结果可见。Locator 取消须唤醒阻塞读取 | tx internal/cluster 管适配，宿主管共享资源。独立 registry 回归随能力迁入 | TestFirstMembershipAfterReconnect、TestDeregisterEitherOperationConfirmsRemoval、TestLocatorWatchClose、TestMembershipShutdownErrors |
| Game 首次绑定只有一个获胜 NID，发送前有限重定位，已发送结果未知不重投。Room 由建房方独占分配 ID | tx modules/actor 负责宿主核验，internal/cluster 保留原子绑定、条件清理及寻址，业务决定创建权限 | TestBindNodeIfAbsent、TestGateRelocateBeforeSend、TestNativeRoleFirstBindingRace、TestNativePrepareCompetition |
| Gate 上行、内部 Tell、Mesh Call 共用静态方法与单邮箱。未开工 Call 须结算，退出不能早于已接管请求 | tx 内核管理实例与任务计数，modules/actor 提供契约，txgen 管分派，txgame 验证实际接线 | TestActorFullStopAndCompletion、TestRequestHandoffRejected、TestNativeQueuedCallCancellationAndOrder、TestInternalHandlerPanicTrace |
| Gate 委托、订阅和绑定保留，拒绝接入与本地断开，旧 CID 隔离。按 SID 累计 Ack 裁剪，允许部分投递成功 | tx modules/gate、msgq 管接入和回放，txgame 负责登录编排及绑定释放时机 | TestNativeNetworkAccountAndRejection、TestNativeLoginRetainsBindingUntilSIDEnds、TestNetworkPVPDeliveryAndSIDReplay、TestBroadcastPreservesPartialDelivery |
| 跨 Gate 会话控制、独立运维控制、持久任务各自完成，保留身份和 Trace | tx modules/rpc、control 和任务运行时各自收尾，框架负责进程身份，业务负责消费结果 | TestSessionControlRouterRotatesClientWhenInstanceChangesAtSameEndpoint、TestControlReportsUnexpectedServeFailure、TestJetStreamFormalTaskLoop、TestGateMeshTrace |
| 容器与服务启动回滚、完整 Node.Close、根任务等待、收尾错误与依赖保留 | tx server、internal/framework 协调顺序，项目及存储各自完成已接纳工作 | TestBuiltInStorageCModsWaitForFusionWorkerBeforeRollbackConnections、TestProcessContainerDeadlineRetainsDependencies、TestLocatedNodeClosePrecedesWriteBackAndExit |

私有类型与必须访问它们的构造、释放代码（[DA5-B](due-absorption-da5-b-20261220.md) 已迁移）一同迁入。DA4-B 保持创建次数和启停时机，不向项目暴露临时原生构造器。DA4-C 同步切换公开类型和生成链。两步按同一套源码交付，同一正式进程只能有一套内核。

**独立工具也要配套切换。** 在 txgame/server 执行 `go build -mod=readonly ./tools/acceptance/...`，本机五个工具均编译通过。[调度探针](../../../txgame/server/tools/acceptance/sched-probe/main.go)和[归属查询](../../../txgame/server/tools/acceptance/account-observe/ownership.go)各自打开并关闭 Cluster 资源。两者编译时均依赖与服务端相同的 83 个 Due 包，运行时不需要登记本地 Node。DA5-A 复验独立使用和释放能力，本次未运行探针。

## 4. 生成与协议

在隔离副本移出下表各产物，从空目录完整导出，原地再跑一次。先在 txgen 执行 `go run -mod=readonly .`，再到 txgame/gen 依次执行 `bash run.sh config`、`bash export-txgame.sh`、`bash export-txbot.sh`。配置生成用 Luban 5.1.0 和 .NET 8.0.26。两次输出一致，[逐文件摘要](evidence/da4-a-20261220/generated.tsv)中的 271 个文件均与提交内容相同。

| 产物 | 空目录生成数 | 对比结果 |
| --- | ---: | --- |
| txgen/tests/output | 55 | 含 cmd 9 个、cmd_shared 14 个，原有 Role_SyncResp.Payload 动态 any 提示仍在 |
| txgame/server/gen | 192 | 提交目录有 194 个，另两项见下 |
| txclient/src/gen、txbot/gen | 18、5 | 三端命令映射一致 |
| txgame/gen/data/config_enums.gen.go | 1 | 配置枚举一致 |

**已存在的目录差异。** 提交中额外的 `txgame/server/gen/cmd/.gitkeep` 是占位文件。另有 `txgame/server/gen/rpc/room/.txgen_rpc_manifest.json` 只登记了已在 `ee5c3a8` 删除的 rpc.go，空目录导出不再生成它。A4-F 在已有目录验证的 194 个文件包含两项。本轮保留原件，DA4-C 检查旧清单归属，DA4-D 清点首次差异。不能把已有清单当成有效 RPC，也不能笼统忽略 manifest 或手改生成物。

- [三端命令](evidence/da4-a-20261220/client-commands.tsv)逐行记录名称、方向、CommandHash、RouteID、关联响应（缺省为 `-`）。26 个请求和 28 个响应哈希互异，路由的 int32 位型与 uint32 哈希一致。[服务端 Handler 常量](evidence/da4-a-20261220/handler-routes.tsv)另列名称与 ID，25 个 ID 互异。两表均无表头。切换后允许有依据的导入路径变化，须复核新增、缺失、编号和响应关联。
- 两个生成器入口本身均未链接 Due。[原生 Context](../../../due-for-tx/cluster/node/context.go)有包内方法。须一起处理 [Actor 模板](../../../txgen/gen/templates/actors.go.tmpl)、[协议模板](../../../txgen/gen/templates/protocol.go.tmpl)、两套受管输出、[原生夹具](../../../txgen/tests/testdata/native/origin_entries.go.txt)和[临时模块的本地替换](../../../txgen/tests/generated_compile_test.go)。保留 TestNativeProtocolScopePackagesCompile 等真实调用断言，生成物只能依赖 tx 公开契约。
- txclient 使用本地依赖副本和 Node.js 26.0.0，`npm test` 通过 105 项，跳过 1 项可选 BON 性能测量，`npm run build` 通过。包括 Go 与 TS 的 BON 互通。未做在线客户端联调。

## 5. 普通与 race 对照

本机按模块分组运行 `go test -mod=readonly -count=1 -json` 和加 `-race` 的同一组选例。按包导入路径和顶层用例名去重，子测试、跳过及无用例包不计。[通过清单](evidence/da4-a-20261220/pass.tsv)按这两列排序，无表头。两组逐项相同，未见 race 报告。临时生成包另起的 go test 由用例决定参数。[原生登记行为](../../../txgen/tests/native_protocol_test.go#L100)显式传了 `-race`，[来源范围编译](../../../txgen/tests/native_protocol_test.go#L178)没有传。不能按父进程参数推断子进程。

| 测试归属 | 普通 | race | 范围 |
| --- | ---: | ---: | --- |
| due-for-tx | 460 | 460 | Gate、Node、Client、缓冲、包头、错误、Link、DRPC、Redis Locator、gRPC、WS、TCP、KCP、RSA |
| tx | 543 | 543 | server、Actor、Procedure、MsgQ、指标 169，宿主、RPC、运维、协议与 writeback 145，发现 18，独立注册模块 3，存储包 42，存储集成 166 |
| txgame/server | 176 | 176 | 进程、路由、成员、写回、Gate、Game、Pvp、Sched、房间及真实接入 174，调度与生成数据集成 2 |
| txgame/gen、txgen | 116 | 116 | 导出入口 5，命令、投影、路由、分派、两套受管输出及临时编译 111 |
| txbot | 60 | 60 | 会话、玩家和对战模块 |
| 合计 | **1,355** | **1,355** | 定向回归，两组不相加 |

复跑时从清单按包选例，旧路径变化后按第 3 节逐项对应接管断言。先排除改名、跳过和夹具条件变化，再判断缺失。不能只比总数。各仓分组独立执行，禁止对共享 etcd 做压缩。

1. 测试使用临时容器和回环端口。数据和 Save 各用独立 Redis 8.8，另启三主 Redis，MongoDB 8.0，etcd 3.5.15，NATS 2.14.6 开 JetStream。改变固定端口仅限临时副本的测试配置与 `-overlay` 指向的 `_test.go`，未改正式实现与配置。服务发现、独立注册压缩测试在专用实例分组执行。
2. 用 `TX_ST2_REDIS_URI`、`TX_ST3_SAVE_URI` 和 `TX_MONGO_URI` 运行 tx/tests 的 `^Test(Fusion|Indexed|RedisDelayTaskBackend|RedisTaskBackend)`，单机排除 TestFusionCommitClusterSlots。设 `TX_ST2_CLUSTER_ADDR` 后另跑 `^TestFusionCommit`。165 项与 7 项重合 6 项。
3. 首轮误用同一 Redis 地址的两个库号，普通和 race 的 [TestIndexedRuntimeSaveRecovery](../../tests/fusion_indexed_test.go#L1295) 在恢复时都报“专用 Save 不能被业务借用”。现行[隔离判定](../../storage/runtime/indexed.go#L50)按地址区分，改用独立实例后两组存储测试全部通过。此项归为环境误配。
4. 设置房间专用 `TXGAME_ROOM_REDIS_URI` 后补跑首轮跳过的 10 项，两组均通过。TestNetworkCrashChild 和 TestJetStreamConsumerProcess 是父用例单独启动的入口，独立运行跳过，按父用例计数。首次沙箱限制本地监听和 tsx 进程通信，允许本机回环后复跑通过。本轮临时容器已回收。

## 6. 排水与持久化判据

~~~text
关闭新准入 → 等已开工 Handler、内部嵌套和 Node.Close
           → 等已接纳的 Procedure 与 Submit → 服务 Flush → 最终写回
                                                     ├─ 成功 → 服务 Stop → 依条件确认退出
                                                     │         等根任务退出 → 逆序释放资源
                                                     └─ 失败 → 保留未确认数据和依赖，耗尽后返回失败

同步 Fusion 提交 → 数据 Redis 确认变更、修订和 Dirty Index
                 → 后续 Save 领取 → 写 MongoDB → 按租约和修订结算
~~~

| 证据 | 本轮实际检查 | 迁移后不能退化的边界 |
| --- | --- | --- |
| [Actor 与事务](../../server/actor_call_test.go)、[正式 Run 夹具](../../../txgame/server/services/tests/gamecluster/formal_shutdown_test.go) | 关闭准入时已有三个 Actor 执行，超出 Container 等待期限仍保留资源。完成三次领奖及已接纳的异步改名，退出后读回 Redis 与一条 Save | 普通 Tell 未开工可丢，未开工 Call 仍结算。超时不表示任务退出，不能因 Hook 超时提前断开依赖或重复排水 |
| [受控写回失败](../../../txgame/server/internal/writeback/process_shutdown_test.go#L208) | 两组均观察到 Hook 一次，成功目标写一次。另一目标正常 1 次、恢复 2 次、耗尽 6 次。耗尽时仍有脏数据、依赖未释放、子进程失败退出 | 关闭阶段限三轮，仅重试未确认项。后台 Flush 也能写入，A4-F 耗尽时共 5 次。本轮与历史差一次不构成回归，不能固定总写入次数 |
| [索引回写并发](../../tests/fusion_indexed_test.go#L787)、[存储运行时](../../storage/runtime) | 真实 Redis 覆盖同槽原子提交、跨槽拒绝、写入与 Save 重叠、待续排、失败退避、失租及恢复 | 保持原键空间和修订，旧租约不能结算新任务、误清新脏记录。任务发布、消费 Ack、SID Ack、ConfirmExit 均不能证明 MongoDB 写入成功 |
| [生成 Role 数据往返](../../../txgame/server/tests/integration/change_storage_test.go#L163) | 用夹具时钟提前排期，领取一条任务，Redis 热读、MongoDB 直接读、移除热数据后冷读的道具数量均为 4 | 证明生成数据和实际存储互通。跨 Game 原排期延续及 600 秒自然回写仍须独立验收 |

## 7. 已知问题与未验项

| 状态 | 证据与处理 |
| --- | --- |
| 历史反例，未修复 | [通信 ADR](../adr/0004-cluster-communication.md#retain)中的 C3-A 和 C4-B1 使用相同 Due 提交。前者在对端停读、发送队列满且有等待者时复现关闭阻塞，冷握手也可超期。后者在 UID 确认推送超时时复现写者仍需要的正文被提前归还，定位不变还可能掩盖拒绝。原隔离记录在同级 tx-artifacts 的 c3-a-20261218、c4-b1-20261219。本轮未复跑反例，不能以一般回归通过宣称已修复 |
| P0 退出风险，静态复核 | [L1](../IMPLEMENTATION_PLAN.md#l1-review)记录 gRPC Serve 异常与有条件的 PID 写入失败可经 Fatalf 跳过收尾。未观察到真实数据丢失。接管日志或容器时必须保留错误传播，单独验证。若已确认的关键数据仅在内存且不可恢复，阻塞相应部署 |
| 存量差异 | 第 4 节的占位文件、旧清单与 any 提示单列，后续新增的文件缺失、路由变化、第二次导出漂移均须解释并消除异常 |
| 待 DA6 复验 | [A4-F](actor-runtime-a4-f-20261218.md#4-排水与持久化)保留历史多进程和自然回写证据。本轮未跑正式制品拆分与组合、跨 Game 600 秒、Linux 运行或云端容量。无旧仓构建失败为迁移前对照，交付时仍失败则阻塞 |

判定回归时固定输入、环境和触发条件，对照旧版本与迁入版本。新增或加重的数据安全、执行语义、资源问题及必需证据缺失按 [DA6 阻塞条件](../IMPLEMENTATION_PLAN.md#da6)处理。已有缺陷保留复现条件，不作为兼容目标。
