# DA4-D 生成、依赖与关闭验收

> 历史验收。文中旧 Mesh 源码可在 tx 的 `8ac1871f2293` 查看，替代路径见 [GD3-C5](cluster-communication-gd3-c5-20261226.md)。

2026-12-20 · `feature/due-absorption` 未提交工作区，Go 1.27.0，darwin/amd64。按 [ADR 0005](../adr/0005-due-absorption.md) 收尾。五模块无需旧仓即可导出和构建，正式通信仍沿用本次迁入的 DRPC、Mesh 和既有包头。下一阶段为 [DA5-A 资源接管](../IMPLEMENTATION_PLAN.md#da5)。

## 1. 先从空目录导出

1. 在隔离副本移出受管输出。按 [DA4-A](due-absorption-da4-a-20261220.md#4-生成与协议) 依次执行 txgen 的 `go run -mod=readonly .`，txgame/gen 的 `bash run.sh config`、`bash export-txgame.sh`、`bash export-txbot.sh`。用 .NET 8 和仓内 Luban，保留既有 `Role_SyncResp.Payload` 动态类型提示。
2. 首轮比对工作区，271 个文件逐一相同。仅 txgame/server/gen 多出 `cmd/.gitkeep` 和 `rpc/room/.txgen_rpc_manifest.json`。前者已无占位需要，后者只登记 `ee5c3a8` 已删除的 `rpc.go`，未对应当前 Room Handler。仅移除这两项，保留其余清单。
3. 切换依赖后在没有同级 Due 仓库的另一份副本重新执行空目录生成、编译和原地二次生成。没有手改输出，三份结果与工作区一致。

| 输出 | 数量 | 与 DA4-A 对照 |
| --- | ---: | --- |
| txgen/tests/output | 55 | 含 cmd 9、cmd_shared 14。3 个 Handler 和 1 个 Actor 引用文件随 DA4-C 改用 tx 契约 |
| txgame/server/gen | 192 | 7 个 Handler 和 1 个 Actor 引用文件同批切换 |
| txclient/src/gen、txbot/gen | 18、5 | 内容不变 |
| txgame/gen/data/config_enums.gen.go | 1 | 配置枚举不变 |

按工作区相对路径排序，对每一行「路径、制表符、文件 SHA-256、LF」拼接后求 SHA-256，结果为 `12379aaec585ad80385f3a7db13611f6a1a796d882d9b539a06d3027b940705e`。相比[原始清单](evidence/da4-a-20261220/generated.tsv)仅上述 12 项内容变化。三端 [26 请求、28 响应](evidence/da4-a-20261220/client-commands.tsv)的哈希、路由、方向和关联关系以及 [25 个 Handler 编号](evidence/da4-a-20261220/handler-routes.tsv)逐项相同。另以 txbot 的 [Go 与 TS 互通](../../../txbot/tests/protocol-cross.ts)验证业务正文及嵌套确认帧。

<a id="deps"></a>
## 2. 依赖与制品

- tx、txgen、txgame/server 从 [DA4-C](due-absorption-da4-c-20261220.md#deps) 各 34 个 Due 包降至 0。txgame/gen、txbot 维持 0。移除旧模块声明和 [txgen 临时编译](../../../txgen/tests/generated_compile_test.go)里的旧仓路径。独立 Registry 原型的 3 个用例已迁入 [tx 主模块](../../internal/discovery/membership/registry_test.go)，移除旧模块，保留[历史记录](../../prototypes/due-registry/README.md)与[许可](../../third_party/due/LICENSE)。
- `GOWORK=off GOPROXY=off GOTOOLCHAIN=local` 下五模块 `go mod tidy -diff` 无差异，`go list -mod=readonly -deps -test ./...` 和各入口带对应标签的依赖图无旧包。未引入新版本。tx 直接使用已有的 BurntSushi/toml 1.6.0。grpc-go、go-redis 分别保持 tx 的 1.82.1、9.17.3 和 txgame/server 的 1.83.1、9.22.0。
- 临时副本的 txgen、txgame/gen、txgame/server、txbot 全包构建通过。工作区以 `go build -mod=readonly` 构建下表制品，逐份核对 `go version -m`。数字为依赖模块数，不含主模块。未发现旧模块或旧仓替换。txgame/server 的 `./tools/acceptance/...` 另行构建通过。

| 平台 | server | server -tags=txbench | server-merge | txbot | txbench |
| --- | ---: | ---: | ---: | ---: | ---: |
| darwin/amd64 | 70 | 70 | 70 | 15 | 16 |
| linux/amd64 | 71 | 71 | 71 | 15 | 16 |
| linux/arm64 | 71 | 71 | 71 | 15 | 16 |

**实际进程。** 在临时 test 资产中替换本地回环地址、数据命名空间和配置目录。普通 macOS server 合启 Login、Gate、Game，读取独立 TOML，Login 列表接口与指标抓取均为 HTTP 200，Gate 的 TCP 监听可达。向子进程发送 SIGTERM，退出码 0，Login、Gate、共享 RPC、指标四个受检监听均关闭。此项只验证普通制品启停。真实 WS 握手、业务执行和故障写回由专门用例验证。Linux 只做交叉构建。

## 3. 关闭、配置和日志的接管

~~~text
Run 退出触发 ─┐
显式 Stop ────┴→ 共享一次关闭任务
                 ├─已有任务 → Run 等实际返回，显式调用可按自身期限停止等待
                 └─取得关闭权 → 关闭准入 → 等在途工作、原 Hook → 排空 Procedure
                              → 服务 Flush 和必要写回
                                 ├─正常成功 → 服务收尾 → 确认退出 → 释放依赖
                                 └─写回失败 → 保留未确认项和依赖 → 上报错误
~~~

原 Container 只登记一个进程关闭组。[宿主](../../internal/framework/shutdown.go)已有互斥、共享结果及超时控制，移除第二层调度和等待。工作共用总期限。显式 Stop 可继续未完成阶段，Run 不重复整轮关闭。致命身份丢失沿用独立路径。保留 `due-node:`、`due-cluster` 和已有登记命名空间，避免改变组件选择及实体定位。

| 检查 | 观察与边界 |
| --- | --- |
| [等待实际返回](../../internal/framework/run_shutdown_test.go) | 切换前后都让原 Flush 收到期限后继续阻塞。Run 不能抢先返回或提前释放存储。显式重试成功后只释放一次。另核对[加入已有 Stop](../../server/service_node_shutdown_test.go)、启动回滚及失败退出码 |
| [登记与排水](../../server/shutdown_result_test.go) | Hang 登记失败不阻断后续写回，错误可合并返回。原任务尚未退出或写回失败时不能伪造正常退出。解除本地绑定等待不删除权威归属 |
| [Fusion](../../tests/kernel_shutdown_test.go) | 已接纳 Submit 排空后才取最终快照。Redis 写入故障和退出确认故障分阶段重试，提交一次、快照两次、确认两次。独立数据和 Save Redis 验证重启恢复，另以三主 Redis 验证分槽提交 |
| [应用关闭](../../../txgame/server/services/tests/gamecluster/formal_shutdown_test.go) | 三个 Actor 在途时关闭准入，释放屏障前保留存储。排空已接纳 Procedure 后读回三次领奖、最终改名和 Save 任务 |
| [受控失败](../../../txgame/server/internal/writeback/process_shutdown_test.go) | 普通及 race 中原 Hook 一次，成功根一次。另一根正常、恢复、耗尽时分别观察到 1、2、5 次写入尝试，包含后台写入。最终关闭本身限三轮。耗尽保留脏数据与依赖，不确认正常退出，子进程非零退出 |
| [部署配置](../../modules/cluster/deployment.go) | 先复现 [Gate](../../modules/gate/gate_test.go) 忽略内部地址而公布默认网卡。修复后在 Cluster 打开时读取一次 Gate、Node、Mesh 地址和模式，Gate 的 WS 地址独立。只接管[文档约定的 TOML 与环境变量](../../../txgame/README.md#内部通信地址)，不恢复通用插件或热更新。配置损坏、显式路径不存在或模式未知时报错 |
| [日志](../../internal/framework/logging_test.go) | 移除 Due Logger、Syncer 和二次资源绑定。门面和命名记录器共用本轮 Handler，旧清理不能撤销新身份。Mesh panic（`internal/transport/mesh/mesh_test.go`）保留服务端堆栈，调用方仅收到脱敏错误 |

## 4. 普通和 race 结果

两组按模块、包、顶层用例名逐项一致。[通过清单](evidence/da4-d-20261220/pass.tsv)按包路径、用例名排序，以制表符分隔。子用例、跳过、同一用例的重复运行均不累加。全部定向回归均使用 `-count=1`，未见 race 报告。

| 范围 | 普通 | race | 取证说明 |
| --- | ---: | ---: | --- |
| tx | 654 | 654 | 宿主、日志、身份、通信、Registry、Actor、事务、存储。`^TestFusionCommit` 分槽环境 7 项中有 6 项与单机重复 |
| txgen | 112 | 112 | DA4-A 的 111 项及生成 Fusion 事务，race 轮通过 `GOFLAGS=-race` 传给 Go 子进程 |
| txgame/gen | 5 | 5 | 导出参数、路径与 Luban |
| txgame/server | 248 | 248 | 入口、配置、服务、路由、写回、工具及集成。含应用退出与任务等四包 40 项 |
| txbot | 134 | 134 | 全包。Go 与 TS 交换由 TS 驱动另跑两次 |
| 合计 | **1,153** | **1,153** | 定向集合，两轮不相加 |

**基线映射。** 对照 [DA4-A 通过清单](evidence/da4-a-20261220/pass.tsv)中旧 fork 以外的 895 项，881 项包名和用例名原样命中。其余 14 项逐组核对如下。迁入内核按实际职责复验，未将旧 fork 的 460 项折算为本轮通过数。

- 3 项 Registry 用例移入主模块。3 项 Container 用例改验 Run，1 项服务级依赖保留改验实际执行屏障。
- 5 项 Due 日志用例中，级别、身份、重启、共享并发和堆栈由 tx 与 Mesh 验证。仅适用于旧 Logger 的 Fatal 进程行为随旧入口移除。
- 应用的注销成功无错误并入 TestMembershipShutdownErrors（[DA5-B](due-absorption-da5-b-20261220.md) 已迁移）。热实例拒绝新工作并入 [TestEntitiesFirstMessageAndClose](../../../txgame/server/internal/routing/entities_test.go)。

**环境与限制。** 独占 etcd 的压缩测试分组执行。使用临时 Redis、MongoDB、NATS JetStream，应用固定地址夹具通过临时 Go overlay 指向回环实例。TS 用例 105 通过、1 项可选 BON 性能跳过，构建通过。定向 go vet 通过。额外检查 txbot 的 `go list -m all` 在离线缓存中缺少 16 个未参与构建的传递模块，未验证离线获取全量模块目录。未做压测、600 秒自然回写、Linux 运行及 DA6 发布验收。
