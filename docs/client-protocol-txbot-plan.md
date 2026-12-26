# BON 优化、txbot 与 Due 基座压测实施计划

后续集群容量验收采用[大厅压测目标](#lobby-capacity)。既有 20/50 报告、工具能力和历史判定按原构建保留。

[KCP 重连后的收帧与操作准入](#kcp-live-recovery)三步已实施。

2026-12-05，G4 已完成 KCP、Room actor 回收、Gate→Pvp、Game↔Pvp 及 SID/Ack 的本机定向补验。[G4 正式入口普通/race 记录](acceptance/t2-g4-formal-20261205.md)。

更新：2026-12-03。状态：B0～B5 与 txbot T0 已按本页边界完成，T1-A/B/C 已完成。本页记录 BON、txbot 和 KCP 的实施批次，后续跨制品端到端验收见[独立 E2E 计划](txe2e-plan.md)；实施时逐批更新状态和证据，不自动跨批、不自动提交。

当前状态：BON与server/internal专项已收口；txbot 已完成有限链路和旁路发生器。本机及跨机编排归 [txe2e](txe2e-plan.md#bench)，阶段容量实测按原构建保留。2026-12-03用户确认云实例欠费待回收，本阶段云端测试结束。本地压测观测隔离、工具退役与活动文档已收口，已有证据按原构建保留；不再连接旧实例、上传、发流或自动租机。KCP 直连已合回主线。tx、txgen、txclient、txbot、txconfig 和 due-for-tx 使用 `main`，txgame 使用 `master`。Pvp node 示例验证安全 KCP 直连和乐观帧同步。开放房间与房主开战用于构造测试对局，容量预估、宿主预占及建房调度优化均在示例范围之外。[T2 计划](#t2-常驻客户端与-kcp-接入)的 T2-A/B 已实现常驻资源、玩家 API 与 stdin/stdout 驱动，完成针对性本地回归；T2-C 已整理[声明与响应契约](../../txgen/docs/due-native-declarations.md#响应与主动通知)，已按当前共识明确唯一 Handler 来源、响应归属和客户端通道边界；T2-D1 声明与输出隔离已完成，见[本地回归](acceptance/t2-d1-declarations-20261203.md)；D2-A/B/C 已完成；D3-A/B 已完成针对性本地回归，E 正式入口有限本地验收已完成。T2-F 的 F1～F6 已完成本地功能与正式入口验收，见[F6](acceptance/t2-f6-formal-20261204.md)。后续提交与推送由用户操作。下文早期批次的“下一步”“尚未”仅描述当批边界，不作为继续执行授权；以本节、T2 计划及“云端测试结束与未完成边界”为准。

压测证据仅维护本阶段 2026-12-01～03 的报告、结构化结果及原构建取证；9 月、11 月旧实现的云测与配套性能诊断不再保留。N2/N3、BON 等功能验收与局部基准按各自适用构建保留，不因日期较早删除，也不视为当前云端性能证明。

## 离线汇总与断言归属（2026-12-03）

- 压测仅使用 txbot 的 `txbench summarize`：运行清单固定完整计划，供给率与已发请求完成率分列，缺失或损坏分片不能被当成零负载。正式 N3 功能汇总仍由 txgame 维护。
- CLI 混合反例把损坏文件放在健康文件之前，核对健康结果与延迟保留、未知计划量、失败返回、解析错误及原始失败文件不被改写；不增加汇总适配层或改变生产实现。
- txgame 不再保留旧压测 CLI、固定拓扑解析、旧连接身份与旧指标解析辅助；账号观察器、配置发布、Sched、合服 Mongo 读回和 ownership 清理保留。`trafficstats` 与存储 I/O 纯差分保留有效断言，目前只有测试调用，不接回发生器或采样器。
- 本地回归通过：txbot `go test ./cmd/txbench ./internal/bench/runfile ./internal/bench/report -count=1 -timeout=60s`；txgame/server `go test ./cmd/internal/clusterkit ./cmd/internal/trafficstats -count=1 -timeout=60s`；txgame 根目录 `python3 -m unittest discover -s cmd -p 'test_entrypoints.py'`（3 项）及 `test_due_summary.py`（7 项）。共享辅助的端口占用用例首次被沙箱禁止监听，允许临时 loopback 监听后原命令通过；未连接外部依赖。
- txgame/server `go test ./... -run '^$' -timeout=60s` 全包测试编译通过，不记为全包功能测试。临时 Go overlay 将坏文件处理替换为立即返回，新 CLI 反例按预期失败；原实现回归通过，overlay 未写入工程。
- 按 ponytail-review 核对删除范围、共享调用方与断言承接，无新增兼容层；活动文档文件链接及差异空白检查通过。保留的云测、N3 证据与纯统计代码哈希未改变。未连接云实例、未压测、未重跑普通包验收，不更新已有实测结果。
- 共享工具收尾已完成：验收使用 txgame 的制品交付入口，txbot 的诊断包使用公开程序打包入口，进程控制与等待的专项回归归入 txgame/server/tests。账号观察器、正式验收辅助和纯统计断言继续保留。普通包功能验收不自动增加诊断标签，诊断包由调用方显式选择；职责和构建说明已同步。
- 收尾本地回归通过：txgame/server `go test ./cmd/internal/ops ./cmd/internal/clusterkit -run '^(TestProcess|TestClusterProcessHelper$|TestRestartProcessSpec)' -count=1 -timeout=60s`，验证进程退出、终止、强杀及重启配置独立性；`go test ./cmd/... -run '^$' -timeout=60s` 通过，仅为命令包测试编译。txgame 根目录的 `python3 -m unittest discover -s server/cmd/internal/ops -p test_package.py`（4 项）及 `python3 -m unittest discover -s cmd -p test_entrypoints.py`（3 项）通过。未运行普通包完整验收、云测或压测。

## 压测观测隔离收口（2026-12-03）

- tx 存储运行时只负责连接、业务存储及生命周期，不安装压测 I/O 计时器；控制面只保留生命周期查询、排水与等待，不提供专属存储统计查询。
- txgame 的 `txbench` 构建标签只用于应用诊断场景；发生器、采集与取证由 txbot 工具装配，临时阶段抽样仅在应用 overlay 接线，不进入 tx 或 Due fork。
- txgame `clusterkit` 保留离线快照及纯差分断言，不依赖在线 RPC 生成类型；本阶段云测与有效功能验收的报告、源摘要及程序包保持原样，不用新实现重新解释旧结果。
- 本批删除在线计时器、查询服务、CLI 分支与专属测试，保留生命周期控制回归，并验证离线身份、计数单调性、累计最大值与整数精度边界。README 统一为当前实现与云测已结束的状态。
- 本地验证已通过：tx 的 `go test ./modules/control/... ./cmd/txctl ./storage/runtime ./internal/framework -count=1 -timeout=90s`；txgame 的 `go test ./cmd/internal/clusterkit -run '^TestStorageIO' -count=1 -timeout=60s`。首次控制面/框架回归受沙箱本机端口权限限制，允许 loopback 监听后原命令复验通过；外部 Redis/etcd/NATS 地址置空，环境驱动的真实后端用例未启用。
- 编译已通过：tx `go test -tags=txbench ./... -run '^$'`（仅测试编译）；txgame `go build ./...`、`go build -tags=txbench ./...`；txbot `go build ./...`。控制协议由固定版本 protoc 原入口重新生成，未手改生成产物。
- 收尾核对：tx Go/proto 源码无存储计时器、专属查询或 `txbench` 接线残留；离线差分不再导入在线查询类型，Due fork 未修改。按 ponytail-review 复核本批差异，未发现新增兼容层或冗余采集包装。
- 本批只验证本地功能与编译，不连接云实例、不运行负载、不重打或替换已有验收包；保留的云测结果仍只适用于原包，未验证删除计时器后的吞吐或时延变化。

## 在线指标与验收导航收口（2026-12-03）

- 在线指标只保留正式 SID 邮箱发布、错误、耗时、回收、积压及 Go/进程观测；不保留无正式调用的旧 Agent、自研 RPC 流、Actor 满拒与发布队列记录函数、注册项和专属测试/benchmark。
- 保留邮箱部分成功、错误独立计数、预算与 Ack 清零、关闭期间观测的有效断言；压测分片汇总由 txbot 承接，不恢复旧拓扑解析或在线指标。
- 活动部署指南、验收导航和工程计划统一指向当前工具与已有云测结果，不再将已完成的跨机验证写为待执行；历史包摘要和原始报告不改写。
- 原构建通过 tx `go test ./metrics ./modules/msgq/service -count=1 -timeout=60s`（只使用本机临时监听和内存替身）及当时 txbot 的 2 项取证纯函数断言。当前邮箱取证断言见 [txe2e 离线回归](../../txe2e/tests/test_bench.py)。
- 编译通过：tx `go test ./... -run '^$'`（仅测试编译），txgame `go build -tags=txbench ./...`。静态核对在线源码无旧记录函数/指标引用；SID 记录函数实现保持不变，当前取证只读取真实调用的邮箱指标。
- 按 ponytail-review 复核本批差异，未发现新增兼容层或待处理问题；已有报告、原始证据及 Due fork 未修改。不连接云实例、不压测、不重新打包旧证据，不声称删除指标后性能已提高。

<a id="lobby-capacity"></a>
## 大厅压测目标（待验证）

2017 年腾讯 TGDC [《王者荣耀》技术分享](https://developer.cloud.tencent.com/article/1006102)提及单个大厅进程承载 2 万玩家。tx 按玩家使用的业务路径对照，参考其人数规模。原分享未给出可直接套用的独立 Gate 连接上限、大厅每玩家请求速率或响应 P99。

| 场景 | tx 玩家链路 | 本次判定 |
|---|---|---|
| 大厅离散请求 | Client → Gate → Game → Gate → Client | 每个 Ping 经真实跨进程路由到 Game 的[内存 Handler](../../txgame/server/services/game/handler/role_system.go#L23)，以客户端收到并校验对应 Pong 为完成点 |
| PVP 对局 | Client ↔ Pvp 节点（[KCP 直连](../../txbot/README.md#L11)） | 独立于大厅，本次不发流、不计入吞吐或延迟 |

**大厅目标为 2 万名活跃玩家完成端到端收发。** 本轮沿用单 Gate 接入 2 万条已 Ready 的 WebSocket 连接作为 tx 基准拓扑。逐节点记录 Gate 连接数、Game 实例数、请求分布及资源预算。结论限定于实测拓扑，不能从集群总量推导单个 Game 的容量。登录、预热、心跳、Ack 和额外通知不计入业务量。

| 负载等级 | 每玩家每秒请求 / 响应 | 大厅每秒请求 / 响应 | 180 秒计划请求 / 响应 |
|---|---:|---:|---:|
| 达标 | 10 / 10 | 20 万 / 20 万 | 3,600 万 / 3,600 万 |
| 完美达标 | 20 / 20 | 40 万 / 40 万 | 7,200 万 / 7,200 万 |

- **负载与延迟分别评级。** 从客户端实际发起到响应校验完成。各分片和合并直方图的 P99 均 ≤ 60 ms 为优秀，均 ≤ 90 ms 为达标，任一超过 90 ms 则该档未通过。另报计划发起延迟及计划到响应 P99，不能用内部采样替代全程响应。10/10 通过即满足容量要求，20/20 未通过不推翻较低档的通过结果。
- **沿用完整性要求。** 以完整计划核对供给，欠发不能判目标通过。已发上下行完成率各 ≥ 99.99%，保留顺序与内容校验、服务端零丢弃、不重投及[托管严格闭合取证](txe2e-plan.md#bench)。单 Gate 空闲连接、多个 Gate 合计或仅降低发流人数均不能代替上述负载。稳态与极限容量另报。
- **执行前待办。** [Gate 模板](../../txgame/server/assets/release/app.yml#L41)当前上限为 12,000。压测环境需允许目标连接数。[txbench](../../txbot/internal/bench/traffic.go#L101) 和 [txe2e](../../txe2e/bench/coordinator.py#L25) 固定上行 20/s，[分片与汇总](../../txbot/internal/bench/runfile/summary.go#L108)仍按 P99 < 60 ms 判定。后续需同步 10/10 计划、发流、分母和两档延迟边界。[当前调度](../../txbot/internal/bench/load/plan.go#L38)各会话共用到期时点，校准时核对实际发起分布，区分集中突发与离散流量。

<a id="lobby-mac"></a>
### Mac 本地大厅回归

本机保留 Client → Gate → Game → Gate → Client、真实依赖和每玩家发流节奏，优先缩减活跃玩家数。可按验证目的复用以下历史规模，无需每轮逐档升压。上文 2 万玩家、180 秒和延迟评级仍用于正式容量验收。

| 用途 | 活跃玩家 | 每玩家每秒请求 / 响应 | 窗口 | 计划请求 / 响应 |
|---|---:|---:|---:|---:|
| [接线检查](../../txe2e/bench/README.md#p4-local) | 20 | 20 / 20 | 10 秒 | 4,000 / 4,000 |
| [同机版本对照](../../txe2e/bench/README.md#m6b-formal) | 100 | 20 / 20 | 120 秒 | 24 万 / 24 万 |

- 现有工具可直接使用 20/20。支持 10/10 后，100 人、120 秒对应请求和响应各 12 万。对照时固定拓扑、发流、时长和资源条件。保留原始判定与异常，欠发时不评价该档吞吐。
- 检查完整供给、收发闭合、顺序、零丢弃及正常退出。观察稳定发流期间积压是否持续增长、最终 Ack 后回放计费是否归零、重复运行后存活堆与协程是否回落。记录 CPU、P99 和计划发起延迟，不按缩放倍数外推生产容量或换算延迟门槛。
- 分开观察登录准备与稳定发流。[会话准入](../../txgame/server/services/gate/sessions.go#L34)、[定位缓存未命中](../../due-for-tx/internal/link/node.go#L87)和[到期续租](../../tx/modules/msgq/mailbox.go#L1001)会涉及 Redis。当前 Ping 无业务数据读写，不能按每次请求固定访问 Redis 估算负载。怀疑瓶颈时对照同窗 Redis 命令量、延迟及同机资源占用。

## 当前发生器契约（2026-12-01 修订）

本节替代下文历史批次中的精确错峰、拖帧丢槽和单一计划完成率门槛；历史证据保持原构建，不重新解释。

1. 累计应发送量，窗口内按顺序有界追赶首次发送，不要求精确均匀间隔；在途满延后，已发送请求不重投。
2. 窗口结束停止首次发送，欠发保留。供给率使用完整计划分母；已发请求上下行完成率使用实际发送及其逐条预期下行分母。
3. 现有工具按已发请求完成率 ≥99.99%、响应 P99 <60ms 与内容/顺序校验判定。新一轮按[大厅压测目标](#lobby-capacity)调整后再验收。供给未满独立标记，不能据此宣称目标吞吐达标。取消、缺片、异常退出、未知发送结果不能被缩分母掩盖。
4. 保留实际响应和原计划到响应延迟；等待在途额度与欠发计数只提供线索，不直接归因 CPU。依据两类指标及后续资源证据再选择优化或扩展旁路实例。
5. 发生器与观测保持独立职责；后续临时抽样仅在txgame/txbot overlay接线，不写入tx或Due fork。本阶段云测已结束，不自动启动KCP、额外采样或新负载。

## 目标、基线与顺序

目标：保留 Go 声明与 GD 数据复用，减少 BON 链路不必要的复制、对象构造和客户端接入负担；先以证据收口，再建设 txbot，最后验收 Due 基座的 txgame 容量。

已完成阶段按 **BON 优化与正式入口回归 → txbot 有限联通及发生器校准 → txgame 集群阶段压测** 推进。T2 已完成 **常驻客户端核心 → stdin/stdout 控制 → KCP 直连 → 乐观帧同步与重连验收**。

BON 批次从各工程本地主干建立，没有合入 Protobuf feature，也没有整文件回退；下表保留该批起点，不是当前 KCP 分支基线：

| 工程 | BON 起点 | 已保存的 Protobuf feature 提交 |
|---|---|---|
| tx | main `c8c16a6` | `f12fe28` |
| txgen | main `0685ede` | `620569d` |
| txgame | master `e993311` | `40f61b8` |
| txclient | main `1e1e47b` | `5c0b657` |

旧 `feature/protobuf-client` 保留 P1/P2 历史进度，不计入 BON 验证。2026-12-25，`pb-BD` 独立验证已收口，后续优先接入标准 Protobuf + D-K8s，正式接入待排期，进度见[跨语言通信协议与序列化](IMPLEMENTATION_PLAN.md#protocol-serialization)。Due 基座交付索引见 [基线](acceptance/due-v268-delivery-baseline-20261128.md)。不重开 N2/N3。

## 当前事实与固定契约

- Go 声明仍是唯一输入；txgen 维护 cmd、客户端可见 data 类型与 schema。TS GD 是字段形状，不复制 Go Store、标脏、Procedure 或持久化运行时。
- 客户端业务正文和内部调用沿用当前 BON。HTTP Login、Gate JSON 控制、Due Route/Seq、SID 信封分别保留，不为格式统一修改它们。
- GD、Procedure、EntityCache、WriteBack 与 Fusion 保持既有数据所有权和事务边界。SID 邮箱、累计 Ack、旧 CID 隔离及短断回放不变。
- Go BON 编码沿用反射；B2 对零值强类型目标直接解码，其他契约沿原路径回退。B3 对 TS 已知 schema 直接构建结果，any/unknown 保留动态对象；不把转换转移到 Handler。
- BON 字段名、类型码、字符串引用、整数和 nil/空值契约保持兼容。TS 当前安全整数 number、Go uint64 的现有限制不在性能优化中偷偷扩大；确需 bigint 等调整时另给契约提案。
- tx 已有 VisitChanges/ValueResolver；尚不能据此宣称已有完整的网络增量同步及客户端应用能力。evo 的 Store→Provider→BON 和一次编码多收件人仅作为参考，不引入其业务或框架依赖。
- 不新增协议指纹拦截，不扩大 Due fork，不做对象池、unsafe、借用接收缓冲等推测性优化，不默认自研完整专用编解码器。
- 基准不等于集群压测。本地仅测编解码、分配和有限功能；机器波动明显时只记录稳定的事实，不据此宣布吞吐或 P99 改善。

## 工程职责与改动入口

| 工程 | 本主线职责与主要入口 |
|---|---|
| tx | `protocol/bon/bon.go`、`tests/bon_protocol_test.go`、`tests/bon_benchmark_test.go`：通用 BON、边界回归及基准；`change/` 仅在证实契约缺口后评审，不为示例反向依赖应用 |
| txgen | `gen/render_ts.go`、`gen/ts_model.go`、TS/cmd 模板及 `tests/`：同源类型、调用类型约束、生成契约与独立夹具；不手改产物 |
| txclient | `src/protocol/{codec,schema,integer,session}.ts`、生成类型和对应 tests：TS/JS 编解码与使用范例；传输、UI 与编码职责分离 |
| txgame | Go 输入、生成入口、Handler 及现有普通包验收：证明 Bag/Rank/PVP 和持久化、会话行为未改变，不因优化改写业务 |
| txbot | BON 主线收口后接独立客户端协议及 Due Client；不导入 txgame-server，不手工复制 DTO，不从内部 RPC 绕过客户端链路 |

## BON 实施批次

### B0 基线与回归口径

- [x] 核对四工程分支、提交、工作区及依赖；处理 git-lfs 缺失对所需资产的影响。Protobuf 本地工具残留不纳入提交，清理前核对范围，不触碰保存分支。
- [x] 复用 Go BON 和 TS codec 测试，建立独立 Go↔TS 字节夹具：Bag map、Rank 列表、PVP 标量、嵌套、零值、nil/空集合、整数范围、bytes、字符串引用及关键非法输入。
- [x] 复用既有 benchmark，对小消息和代表性列表分别记录 encode/decode 的 ns/op、B/op、allocs/op、正文字节数；TS 记录可复现的耗时与分配观测方式，不声称不可直接取得的 allocs/op。
- [x] 记录命令、工具版本、数据规模和源码身份。map 顺序不要求字节完全相同，以双端解码后的语义一致为主，不以同一实现自测往返作为唯一证据。

通过标准：基线功能与分配可复核，失败先定位，不混用 Protobuf 记录；不启动负载集群。

### B1 Go 编码低风险优化

- [x] 先补输出所有权断言，再移除每次独立 writer 返回结果时不必要的全量复制；连续编码不能修改此前返回字节。
- [x] 核对常见 []byte 批量写入和 map 迭代替代 MapKeys 的可行性，保留具名类型、键映射及字符串引用语义；一次只引入可比较的改动。
- [x] 运行 BON 针对性回归和同输入基准。确认收益再保留，不用新增池化掩盖复制成本。

通过标准：线协议和所有权不变；目标分配/复制减少，代表样本无明确整体退化；结果注明未覆盖的输入。

证据：[B1 编码优化](acceptance/bon-b1-20261129.md)。返回缓冲保留剩余容量，不把累计分配下降解释为长期持有内存下降。

### B2 Go 直接解码评估与实现门槛

- [x] 基于 B0 识别通用对象树与目标赋值的成本，评审按目标类型直接消费字节的方案，先不扩展 txgen 为第二套完整编解码器。
- [x] 若证据支持且方案确认，再实施直接解码；未知/动态值仅在需要时保留通用表示，避免复制两套解析规则。
- [x] 保持未知字段跳过时的字符串引用表、重复字段处理、目标复用、范围与深度检查；明确失败后目标对象是否允许部分修改，发现现行可观察行为变化先讨论。
- [x] 用 Go↔TS 固定夹具、边界用例和同输入基准验证，不放宽旧断言。

通过标准：消除目标路径中间对象且没有整体退化；若收益不足或维护代价不合理，记录不采用即可结束本批，不无限深挖。

证据：[B2 直接解码](acceptance/bon-b2-20261129.md)。仅优化零值强类型容器；未知/动态字段、复用目标与失败回退保持通用规则。

### B3 TS/JS 使用与解码收敛

- [x] 核对生成 cmd/data/schema 与调用 API，保留 GD 字段同源；实际有弱类型缺口时补生成的请求/响应约束，不另造命令注册体系。
- [x] 评估 schema 引导直接解码，减少通用对象到最终对象/Map 的重复构建；保留未知字段、整数、缺省字段和错误边界，不重复增加层层校验。
- [x] 将可复用编解码核心与 UI、Node 专属 I/O 和传输解耦；复用现有工程边界，不为将来独立发包新建仓库。JS 战斗进程可消费编译后的同一实现。
- [x] 运行客户端单测、TS/Vue 构建、跨语言用例和同输入基准；只有实测收益才保留额外性能复杂度。

通过标准：业务声明与使用方式不倒退，TS/JS 无第二份手写结构；保持当前安全整数契约。直接解码不值得实施时允许以评估结论收口。

证据：[B3 TS 类型与解码](acceptance/bon-b3-20261129.md)。动态支付载荷保留通用无原型对象；Map 仍保留键排序中间表，未为少一次容器分配改变顺序。

### B4 GD 快照与增量契约收口

- [x] 按确认范围收敛为 Bag 条目级隔离夹具，复用正式生成 GDItem/GDRoleStoreView 与 BON；不增加正式命令、战斗系统或通用字段应用器。Rank 继续完整快照，不强行增量化。
- [x] 验证零值、删除、完整条目替换、非空状态下未修改、集合清空；Go→TS 每一步旧快照加增量等于新快照。数量零值沿用 omitempty，客户端完整替换时按零还原，不继承旧字段。
- [x] 复用 View 选择器捕获独立数据，网络捕获不改变原 Store 脏记录；正式 Save 入口失败保留、成功清脏均不影响捕获视图及 BON 字节。
- [x] 复用正式 Procedure 与 WriteBack 登记，修改后捕获再回滚不发布；成功才编码发布，待写登记仍独立保留。
- [x] 明确公开字段由业务选择，本次只投影背包条目，不投影其他 GD 字段。不同视野、网络独立字段游标和通用增量应用器后置，不作为 txbot 或大厅压测前置。

证据：[B4 条目级增量](acceptance/bon-b4-20261129.md)。这是本地隔离契约验证，不代表正式网络增量、数据库落地或完整战场同步已上线；B5 结果单独记录。

### B5 正式入口回归与 BON 收口

- [x] 重新生成并编译产物，完成受影响模块全包回归和必要 race；不重复与改动无关的故障矩阵。
- [x] 复用同一普通 test 归档，有限回归 Login/选角、Bag/Rank、Role actor 建房/进入/离开、经 Gate node 直达 Pvp node、Notify→Pong、SID 回放与旧 CID Ack 隔离。
- [x] 核对容量边界（1024 条/1 MiB）、Gate 重启新登录、最终数据读回和正常退出；独立注入专项与普通包证据分别记录。
- [x] 汇总保留/未采用的优化、编解码对照、包摘要、源码身份及未解决边界；同步生成器和应用导航，按工程给提交说明，待用户提交。

通过标准：当前 BON 契约与正式链路通过，优化收益证据有适用范围；无未解释的正确性回退。不据本批有限请求宣称集群性能达标。

证据：[B5 正式入口与优化汇总](acceptance/bon-b5-20261129.md)。五个同包场景和旧 CID Ack 普通/race 专项分别取证；不是 N3 九项重跑，不外推压测成绩。

## BON 之后：txbot 与压测

T0、T1-A/B/C 与 T3 的有限验证、跨机阶段实测已完成，云端阶段结束。T2-A/B 已完成常驻客户端与命令控制；T2-C 契约已确认，T2-D1 声明与输出隔离已完成，见[本地回归](acceptance/t2-d1-declarations-20261203.md)；D2、D3 与 E 的本地接线和分批验收已完成，F/G 及后续[重连专项](#kcp-live-recovery)分别保留其构建边界。

| 批次 | 内容 | 进入与通过标准 |
|---|---|---|
| T0 独立 Go 客户端产物（完成） | txgen 从同一 Go 声明输出 client 请求/响应/push、可达数据及命令映射，复用 tx 的 BON 编码能力 | 不导入服务端或 GD Store 运行时；先确认独立协议 module 的目录与依赖，不手写第二份 DTO；Go↔TS 字节互通 |
| T1 txbot 大厅有限联通（完成） | Due WS Client、HTTP Login、选角、控制路由、请求相关性、SID/Ack | 真实公网型 Gate 接入；短断回放、重启重登、顺序与资源释放通过；不作为集群 Node、不接 NATS、不做行为树 |
| T2 常驻客户端与 KCP 接入（已完成） | A 常驻核心；B stdin/stdout；C 接入契约评审；D KCP 正常链路；E 恢复与正式入口验收 | 人工、外部脚本和内部场景共用玩家操作 API；两个宿主定向入房、不串房、不覆盖大厅绑定；不从内部 RPC 冒充直连 |
| T3 发生器正确性与校准 | 固定速率、多连接、独立统计、发送与响应时间分段、正常退出 | 完整计划分母；未发送、准入失败、发送结果未知、超时、完成分别记录；不重投；先证明发生器有足够预算 |
| L1 大厅集群压测 | 按[大厅压测目标](#lobby-capacity)逐档验证 2 万名活跃玩家经 Gate 到 Game 的端到端收发 | 先完成工具适配和发生器校准，明确部署、P 值及资源预算后执行。KCP 不纳入本次验收 |
| L2 容量与稳态 | 达标后寻找压力上限及长期稳定性 | 与固定目标验收分开报告；保留完整分母、实际用核、排队、GC、客户端调度、正常退出和恢复证据，不把主动超载结果冒充基线达标 |

监控优先使用 Due 原生 pprof 及成熟采集工具，不建设新的监控平台。自定义统计只记录工具尚未提供的验收语义。云实例、压测拓扑和预算由用户另行授权，不在本轮租赁或部署。

### T0 首批实施与验收范围

2026-11-30 完成：txbot 已有独立 Go module、gen/cmd 与 gen/data 及离线协议回归。txgen 的 GenerateGoClient 与服务端 GenerateCmd 分开，复用同源扫描、客户端投影与 BON 注册模板。第一批只解决独立客户端协议产物，不实施连接、发流或 KCP。

实施顺序：

1. 产物位于 txbot/gen/cmd 与 txbot/gen/data，module 为 github.com/ngnl47/txbot，由 txgame/gen/main/txgen 配置输出与 data 导入路径；不另建协议仓库，不导入 txgame-server。
2. txgen 复用现有命令扫描、客户端可见性和类型模型，生成客户端请求、响应、推送、可达数据类型及命令映射；不输出 Handler、Actor 登记、GD Store、Procedure 或存储代码。不手写第二份 DTO，不改变正式 Go/TS 产物语义。
3. BON 继续复用 tx/protocol/bon；保留字段、整数、map、bytes、nil/空值及动态载荷契约，不恢复 Protobuf 投影，不复制编解码器。
4. 在 txgen/tests 补齐独立生成与完整包编译用例；通过 txgame 的同源声明生成 txbot 产物，再由独立消费样例验证使用方式。txbot 本批仅形成协议消费基础，不登记集群 Node。

验收范围：

- Bag 的嵌套 GD 可见字段与 map、Rank 的列表、PVP 的请求/响应/推送均能生成和独立编译；数据字段同源，但客户端不带服务端持久化能力。
- 命令号、请求与响应关联、客户端可见范围与现有 TS 产物一致；内部专用命令不泄露为客户端入口。
- Go 编码由现有 TS 解码、TS 编码由 Go 解码；复用 B0 样本与整数、bytes、动态值边界，按解码语义比较，不要求 map 编码字节顺序相同。
- 消费包不导入 txgame-server 或其 gen/data，不依赖 Actor/Store/Procedure 运行时；确认可重复生成与过期生成文件清理，不手工修改生成产物。
- 不以本批协议互通宣称 SID、网络联通或吞吐通过。T1 再使用 Due WS Client 验证 Login、RoleLogin、SID/Ack 与短断恢复；T2 的 KCP 契约仍须单独确认。

若现有类型模型无法保持客户端字段语义，先提交具体生成声明提案；不借 T0 扩大 Due fork 或改业务协议。业务便利 API 与 server/internal 不再作为本批清理对象。

### T0 实际验证与边界

- txgen `go test ./tests ./gen -count=1` 通过。新用例覆盖数据内联、字段隐藏、两类枚举、动态值和集合类型的完整独立包编译、重复生成与删除声明后清理；复核发现的 cmd 枚举重名/字符串字面量问题已用反例复现并修复。首次沙箱运行的两个既有 Due Node 用例因本地监听被禁止失败，允许本地监听后复验通过，不计业务缺陷。
- txgame `gen/run.sh` 重新生成成功，`go test ./main/txgen -count=1` 通过；既有服务端和 TS 生成产物无新增差异。
- txbot `go test ./... -count=1` 通过；环境驱动交换用例由 `node --import ../txclient/node_modules/tsx/dist/loader.mjs tests/protocol-cross.ts` 实际执行并通过，覆盖 Bag/Rank/PVP 双向字节互通及全部客户端命令映射。
- txclient 现有 bon-baseline/bon-direct 用例共 3 项通过，基准 1 项按配置跳过；覆盖整数边界、bytes、nil/空集合、字符串引用与动态支付载荷，未运行性能测量。
- `go list -deps ./gen/...` 核对未引入 txgame-server、Due 或 GD/Actor/Store 运行时；运行依赖为 BON 及其标准库依赖。新 Go 客户端产物共 3 个 Go 文件、444 行，不含测试。
- 证据适用本轮未提交工作树，命令和测试是复现入口；不是普通包网络验收、SID 验收或容量证明。不改 Due fork，不进入 T1/KCP，不提交。

### T0 多目标生成边界

- `Source` 只描述 Go 声明和扫描输入；`GoServerOutput`、`GoClientOutput`、`TypeScriptOutput` 分别持有目标配置。服务端能力不进入客户端参数。
- 核心维护客户端字段选择、命令、原始 Go 类型与枚举值；Go/TS 后端各自处理类型、常量和 Schema。共享语义实现，不在 TS 模型夹带 Go 字段，不要求外部插件框架。
- `gen/run.sh generate` 显式选择目标，输入默认 `data`、`cmd`，支持路径覆盖。输出路径相对 `gen/`；无目标报错，输入/输出及不同目标的目录禁止重叠，参数先整体预检。各目标沿用独立清单与安全清理。
- Go 导入路径由输出所属 go.mod 推导；显式 module 与已有模块不符则报错。无模块时可指定 module，将输出根视为模块根，不自动创建模块。

```sh
cd txgame/gen
./run.sh generate --server-go_out=../server/gen \
  --client-go_out=../../txbot/gen --client-go_opt=module=github.com/ngnl47/txbot \
  --client-ts_out=../../txclient/src/gen
```

`go generate` 只生成本工程服务端；不再隐式写相邻客户端工程。可以任意组合已支持目标，但本批不增加其他语言。

验证：2026-11-30，txgen `go test ./tests ./gen -count=1`、txgame/gen `go test ./...` 通过，覆盖各目标隔离、组合一致、输入覆盖、模块路径和输出冲突预检。三目标实际生成成功，既有 126 个 Go/TS 产物与改造前逐文件摘要一致。独立客户端编译及 Go/TS 互通沿用 T0 用例并已复验通过；不据此宣称网络接入或性能结果。最终审查补齐了跨包同名类型、匿名字段展开重名和符号链接目录重叠反例，均先复现失败再修复通过。匿名字段展开后 Go 字段重名会在写入前明确拒绝，不隐式改名。

## T2 常驻客户端与 KCP 接入

2026-12-03 确认：首期由外部脚本启动并持有 txbot，通过 stdin/stdout 驱动；人工在终端输入同一命令格式，内部场景直接调用同一套 Go 玩家操作 API。T2-A/B 已支持常驻控制，D2/D3 已实现下列 battle/KCP 职责，E 已完成有限正式入口验收。T2-C 的 Actor 声明、DTO、调用示例、响应归属与分派边界见[声明与响应契约](../../txgen/docs/due-native-declarations.md#响应与主动通知)。

### 范围与流程

- txbot 持有玩家连接及客户端已观察到的状态；指令驱动不等于行为树。本批不增加行为树、脚本解释器、远程控制服务、Unix Socket、NATS 控制或 txbot Node。
- 常驻模式启动只创建共享客户端资源，登录由操作发起；允许多个独立玩家句柄，单次操作完成不关闭连接。现有有限场景自行决定何时结束，保留原验收入口与有效断言。
- 登录仍经过 Login、账号票据和选角。玩家句柄是进程内名称，RoleID 是选角目标，ServerID 是逻辑服参数；仅提供 UID 不构成认证，也不能绕过角色归属校验。
- 建房复用 Role actor 校验、现有宿主选择和内部 RPC。房间初始化成功、确认可进入后，才下发实际 KCP 端点和有期限的入房凭据。建房结果未知时不自动重投、不另选宿主重复创建。
- 参考《休闲对战游戏_Golang服务端面试问答》的“二面 02/04”接入边界：房间先就绪、凭据核验成员与对局、新连接接管隔离旧连接。匹配、容量预占、分配状态机和相关集群节点不纳入，也不据参考文档增加业务重试或改变既定房间生命周期。
- KCP 使用普通 txbot 核心能力，`scenarios/battle` 只组织有限步骤与断言。txbench 后续可复用这些 API，发流计划、分片、统计和抽样不进入核心模块；本批不新增 KCP 压测。

```text
人工输入 / 外部脚本进程管道 → internal/control ─┐
内部场景 scenarios/lobby、replay、battle ──────────┼→ 玩家操作 API
独立 txbench 装配（后续复用）──────────────────┘      │
                              ┌─────────────────────┴───────────────────┐
                              ↓                                         ↓
                  大厅 session → Due WS Client             battle → Due KCP Client
                              ↓                                         ↓
                 Gate node → Game node / Role actor          Pvp node → Room actor
                              │ 内部 RPC 建房、授权                     ↑
                              └─────────────────────────────────────────┘
```

### 包职责与复用边界

下列为 D3-A/B 完成后的当前职责树；追帧复用现有 battle/player 包。

```text
txbot/
├── cmd/txbot/main.go          普通入口、运行模式、信号和退出码
├── internal/app/             共享 HTTP/Due Client、玩家句柄和统一关闭
├── internal/control/         逐行 JSON、命令分派、有界输出及取消
├── internal/config/          接入和模式参数，不放压测计划
├── internal/report/          保留有限场景结果，不承担命令执行
├── modules/
│   ├── player/               可持续使用的玩家操作 API，组合大厅与战斗能力
│   ├── login/                HTTP 登录、票据和公开 Gate 地址
│   ├── transport/            Due WS/KCP 物理连接与帧回调，不解释入房或 SID
│   ├── session/              大厅接入、SID、累计 Ack 和短断恢复
│   └── battle/               战斗准入、时间校准、选帧、有界帧消费与连接替换
├── scenarios/                通过玩家 API 编排 lobby/replay/battle 有限场景
├── gen/cmd、gen/data          同源生成协议与 BON，不手写第二份 DTO
├── cmd/txbench、internal/bench/  独立压测入口与调度统计，核心不能反向依赖
└── tests/                    外部脚本驱动与正式入口有限验收
```

- T2-A 已将 `internal/app/runtime.go` 的共享资源、具名玩家及关闭生命周期与 `app.go` 的有限场景编排分开。玩家 API 提供登录选角、生成协议请求/发送、事件消费、断开恢复及关闭；建房、进入、离开继续走正式业务入口，KCP 玩家能力已在 D3-A 加入。
- 内部场景直接使用强类型 Go 参数与结果；`internal/control` 只将 JSON 转为同一 API 调用。不得让场景或 txbench 通过 JSON/stdin 往返调用核心，也不在控制层复制登录、BON、Seq/Ack 或重连状态机。
- 当前 `modules/session/session.go`、`submit.go` 承载大厅异步请求、有界发送和 SID 信封。战斗会话只接纳一个同步操作，直接复用 transport 原生收发与资源包装，不创建第二条异步发送循环；没有共同调度状态机可提取，不新增 exchange 层。SID/Ack 仍只归 session。
- Due 继续持有物理连接、帧解析和底层发送队列；txbot 仅实现各自应用协议关联与完成语义，不为保留旧实现增加适配层。
- 共享 Due Packet 配置在进程装配时初始化一次，WS/KCP 连接分别持有并关闭。操作完成、物理断线和玩家对象释放是不同边界；调用超时不能解释为原生网络 I/O 已结束。
- txbot 不依赖 txgame-server，不直连内部 RPC，不持有权威战斗状态。txgame 负责 Pvp node 接入与业务校验，txgen 负责同源产物；若出现 tx runtime 缺口或必须扩大 Due fork，先说明并确认。

### stdin/stdout 控制契约

- 外部脚本启动子进程并持续持有管道；人工输入同一逐行 JSON。首期不增加第二种命令语法或远程接管入口。已使用 `--run-mode stdio`，避开 Due 原生 `--mode`；现有场景入口继续可用。
- 命令包含关联 `id`、操作 `op`、玩家句柄 `player` 和相应参数。`id` 只关联本地结果，不是 Due Seq、SID Ack、战斗帧号或服务端幂等键；同一在途 id 不允许重复执行，不维护无限增长的历史 id 表。
- 输出区分 `result` 与 `event`，多玩家结果和主动通知允许交错，通过 id/玩家句柄关联。请求型操作返回实际响应或错误；单向发送只能报告本地发送结果，不能伪装成 Room actor 已执行。
- stdout 只写逐行 JSON，由单一写出方避免交错；人工提示、应用及 Due 日志写 stderr。结果与事件不回显票据、恢复凭据或战斗密钥，入房凭据由玩家模块持有。
- 指令读取、执行和输出均有界。命令等待不能阻止其他玩家指令及退出处理；同一玩家指令按输入顺序执行，排队计入操作期限；取消/退出不排在玩家操作队列中。复用有界请求能力，不为控制入口建设压测调度器。
- 输入单行 1 MiB，在途指令 32、玩家 64（含正在登录），输出 128 条/4 MiB（含当前写入），单条写入期限 5 秒；T2-B 已用契约测试固定边界。队列满或管道损坏要显式失败并启动关闭，不能无声丢事件、无限积压或在网络回调中阻塞写 stdout。操作等待期限与原生资源实际退出分开记录，不将等待到期当作关闭完成。
- 大厅 Ack 继续确认 txbot 消费进度。stdout 成功写出不等于外部脚本完成业务处理，不增加脚本级 Ack/持久回放，不承诺脚本崩溃后恢复全部事件。
- stdin EOF、显式退出或进程信号均停止新指令，处置有界在途操作，关闭玩家战斗/大厅连接，最后关闭共享客户端。需要持续收通知的脚本应保持 stdin 打开。单条业务失败可返回结果后继续；输出损坏或关闭失败使进程非零退出，强杀不算正常收尾。

大厅调用使用生成命令名和生成结构，不增加 room.create 业务别名；D3 已补齐 battle.enter/probe/input/read/confirm/catchup 等玩家操作，复用同一核心。下面仅展示大厅控制，完整战斗命令见 txbot 使用说明。

```json
{"id":"1","op":"player.login","player":"p1","credential":"debug:alice"}
{"id":"2","op":"player.call","player":"p1","command":"Bag_Get","args":{}}
{"id":"3","op":"player.disconnect","player":"p1"}
{"id":"4","op":"player.restore","player":"p1"}
```

同一 player 保留操作顺序；外部脚本应保持 stdin 打开并按 result 推进，不将 EOF 当作“等待全部命令完成”。生成请求的 JSON 结构、全部指令、默认上限与恢复边界见 [txbot 使用说明](../../txbot/README.md#t2-b-stdinstdout-控制)。

### 实施批次与验收

T2-A/B 已完成；T2-C 已按客户端纯消息协议边界修订声明提案，D2 已有安全 KCP、准入与关闭本地证据；T2-D1 已完成，D2-A/B/C 已完成；D3-A/B 已完成针对性本地回归，E 正式入口有限本地验收已完成。后续实施批次先补关键契约断言，再修改实现，完成针对性回归后更新证据；不得跨批自动推进。提交与推送由用户执行。

| 批次 | 文件与交付范围 | 通过标准 |
| --- | --- | --- |
| T2-A 常驻玩家核心（已完成） | `internal/app/app.go` 与新增 `runtime.go`、`modules/player/player.go` 与新增 `client.go`；迁移 `scenarios/lobby`、`replay` 的实际调用 | 常驻核心启动不隐式登录或跑 Bag/Rank；场景复用玩家 API；多玩家独立，操作后连接保留；指定角色校验、取消、关闭保持原语义；SID/Ack 与回放断言保留 |
| T2-B stdin/stdout 驱动（已完成） | `cmd/txbot/main.go`、`internal/config/config.go`，新增 `internal/control/stdio.go`、对应测试及 [txe2e 大厅控制用例](../../txe2e/tests/test_lobby_control.py) | 脚本持有一个真实 txbot 进程逐步登录、请求、接收通知；第二玩家可独立操作；stdout 无日志混入；错误指令、在途重复 id、输入/输出超限、慢读端、断管、EOF、退出可控；人工与脚本共用解析，场景共用 API |
| T2-C KCP 接线契约评审（方案已修订） | [声明与响应契约](../../txgen/docs/due-native-declarations.md#响应与主动通知)：Actor 接口唯一生成 Handler；客户端纯协议；内部 RPC/Gate/KCP 各回原调用方，主动通知显式选择目标；本地通道标记与静默消费/Ack 分离 | 使用 invokeFrom client/cluster/local 与独立下行 resp；复用同一邮箱和显式登记集合；安全握手/凭据组合在 D2 前核定 |
| T2-D1 声明与输出隔离（已完成） | txgen 解析、服务端与客户端投影、模板和 tests；txgame 声明及正式登记；Go/TS 生成目标 | client-only 按返回类型推导响应；cluster/local mode；local-only 无参数跳过 BON；客户端无服务路由策略；Gate 显式选方法，既有 SID/Ack 与命令保持；[本批回归通过](acceptance/t2-d1-declarations-20261203.md) |
| T2-D2/D3 KCP 正常功能（D2 与 D3-A/B 完成） | `modules/transport/kcp.go`、`modules/battle/`、`modules/player/battle.go`、`scenarios/battle`；txgame 的 `gen/cmd/{role_fightroom,fightroom}.go`、Game 调用方、`server/services/pvp`、接入配置与生成产物 | 普通 txbot 的场景与外部指令均完成建房、入房、操作、状态接收及离开；实际 KCP 端点可连接；Room actor 准入有效；共用收发核心，大厅绑定与 SID 不变；三类响应不串路，主动通知不回退或双发，本地通道不进入协议 |
| T2-E 恢复、结束与正式入口（已完成） | 同一普通源码构建的场景与stdin驱动，见[有限验收](acceptance/t2-e-formal-20261203.md) | 本机独立Pvp进程A→B、两玩家各自房间不串帧、真实追帧、原60秒截止和正常退出；SID/Ack/回放保留。迟到结果和旧代次按核心用例证据区分；组合装配未在本轮复验，不声称验证同房间多人玩法 |

T2-A/B 回归放在对应 app/player/control 包，外部进程断言放 `tests/`；复用 session 普通/race 用例，不复制 SID 故障矩阵。T2-D/E 房间准入和生命周期断言归 txgame，客户端消费及脚本协议断言归 txbot。基础验证入口为 txbot 的 `go test ./...` 和受影响包的 `go test -race`；协议变更通过 txgame/gen 固定导出入口生成，并验证产物整包编译、Go/TS BON 互通及受影响的 txgame 正式装配。T2-A 的命令、构建摘要、有效断言与实际结果见[本地验收](../../txbot/docs/acceptance/t2a-20261203.md)，T2-B 的控制进程证据见[本地验收](../../txbot/docs/acceptance/t2b-20261203.md)，T2-C 为已确认契约，T2-D1 回归见[有效证据](acceptance/t2-d1-declarations-20261203.md)；D2-A/B/C 已有定向本地证据，D3-A/B 已完成针对性本地回归，E 已完成[有限本地验收](acceptance/t2-e-formal-20261203.md)。

### T2-A 当前交付

- Runtime 只装配共享 HTTP/Due Client 和具名玩家，不隐式登录或执行场景。Login 先占用句柄，网络接入不持全局锁；Release 取消正在登录的玩家并等待关闭，Close 拒绝新接入，等待玩家收尾后关闭共享资源。
- `player.Client` 封装 session 与恢复端点，提供 Call、Submit、Role、Ack、FlushAck、Disconnect、Restore 和 Close。既有 SID/Ack、请求关联和取消仍由 session 维护；不增加第二套状态机。成功登录的 context 到期不自动关闭玩家。
- `LoginOptions.RoleID=0` 保留首个角色/无角色建角流程；指定角色先校验账号归属，不能凭任意 UID 绕过认证。失败接入自动关闭半成品，清理错误随操作返回。
- 大厅、回放、Gate 重启用例已迁移；txbench 同步使用玩家 API，负载调度只依赖 Submit，不回传压测参数到核心。不新增单向发送协议、stdin/stdout 控制、KCP、battle 或 exchange 空包。
- 全包测试、app/player/session/load 定向 race 以及本地正式入口大厅、回放、Gate 重启重登完成；完整断言和实际构建边界见[验收记录](../../txbot/docs/acceptance/t2a-20261203.md)。旧云测性能结果不适用于本次新构建。
- T2-A 原构建证据保持不变；随后 T2-B 已完成控制接线，见下节。未连接云端、不压测、不提交或推送。

### T2-B 当前交付

- `internal/control` 负责命令转换、有界并发与输出；输入使用生成 Go 请求类型，最终调用 Runtime/玩家 API。没有修改 session 收发、SID/Ack、BON、tx runtime 或 Due fork。
- 支持登录、请求/响应调用、状态、Ack、断开/恢复、释放、取消与退出；单向消息、KCP 和业务流程别名不纳入。角色身份与凭据仍由 player/session 管理，控制层仅记录本地玩家名额。
- stdout 只输出结构化结果/主动事件；Unix 标准描述符适配使阻塞管道能被 Close 唤醒，日志进入 stderr。输入输出均有界，单条错误可继续，通道失败结束进程；Ack 不代表外部脚本持久消费。
- 全包、定向 race、真实子进程 EOF/exit/信号/断管/慢读与本地正式双玩家、SID 回放验收见 [T2-B 证据](../../txbot/docs/acceptance/t2b-20261203.md)。Linux 为交叉编译，不当作运行验证。
- T2-B 证据仅覆盖已实现的 WS 与控制功能；后续 T2-C 提案见下节，不将其计入本批实测。

### T2-C 契约与实施顺序

- **Actor 接口是唯一 Handler 声明来源**，继续嵌入业务片段；DTO 只描述数据。`@invokeFrom client/cluster/local` 声明调用入口，独立下行使用 `@resp:"说明"` 登记命令，移除 principal。实际身份验证仍属于接入和业务，不将目标实体 ID 当操作者。
- 客户端 Go/TS 只输出 DTO、可达 data、RouteID、请求响应/独立下行映射与 BON；不输出 ToService/Stateful、Actor/Store/Provider、标脏或网络调用流程。txbot 手写 Call/Submit、登录和 SID/Ack 保留。
- 仅 client 方法不写 mode，以返回值确定关联响应；cluster/local 必须声明 call/tell，local 仅 tell。仅 local-only 方法可使用 `Tick() error`，生成 Data:nil，省去 BON 编码与 Parse；有参数 local 保持现有路径。D1 未迁移业务 Room Tick；后续按下列分批计划迁移，不宣称已有高频 Tick 优化实测。
- 请求 Seq 与响应映射不能以 TCP 顺序替代。`@route` 留在服务端，应用显式选择 Gate 接入方法；当前 Gate node→Pvp node 入口保留，后续 Join/Resume/LeaveBattle 只登记 KCP。
- 内部 RPC 回原业务调用方，Gate 响应回原 SID，KCP 响应回原连接与代次；主动通知显式选择大厅或战斗目标，不自动回退或双发。客户端本地标记 lobby/battle，静默展示仍消费数据再 Ack，消费失败不确认，不增加线上来源字段。
- **D1 已完成**：声明、唯一 Handler 来源、无参数 local、客户端独立编译/互通、服务端变更不影响客户端产物及显式入口集合已有断言；声明、模板、正式调用方与产物已迁移。不保留旧注解、外部 mode 或服务路由字段兼容层，见[实际回归](acceptance/t2-d1-declarations-20261203.md)。
- **D2 进行中**：Pvp node 已接安全 KCP、准入和原调用响应；公私钥由 YAML 配置，正常关闭与正式集成补验已完成，见 [D2-B 证据](acceptance/t2-d2b-kcp-close-20261203.md)；仍使用同一 Room actor 邮箱及独立业务实例状态，不覆盖大厅绑定。runtime/fork 缺口先说明。
- **D2当批边界：D3 与 E 尚未开始**：txbot 玩家核心接战斗连接，再做恢复、结束和正式入口有限验收；不提前建设匹配、容量预占、压测调度、UI 或行为树。完整范围见[声明与响应契约](../../txgen/docs/due-native-declarations.md#响应与主动通知)。

### T2-D/E 后续分批实施计划（2026-12-03 确认）

目标：在 Pvp node 建立 Fightroom 单队列、独立生命周期、KCP 直连和 50ms 乐观封帧，txbot 复用玩家核心完成时间同步、选帧与有界重连补帧。详细契约见[房间执行与帧同步契约](../../txgame/docs/pvp-kcp.md#d2-a-房间执行边界)。

状态：D2-A 已实现并通过针对性本地回归，见[队列与生命周期证据](acceptance/t2-d2a-room-20261203.md)；D2-B 原连接宽限回收已完成，见[关闭补验证据](acceptance/t2-d2b-kcp-close-20261203.md)。D2-C 已完成，见[封帧证据](acceptance/t2-d2c-frames-20261203.md)；D3-A 已完成战斗会话和时间校准，见 [本地证据](acceptance/t2-d3a-battle-20261203.md)；D3-B 已完成针对性本地回归，见[恢复证据](acceptance/t2-d3b-recovery-20261203.md)，E 已完成[有限本地验收](acceptance/t2-e-formal-20261203.md)。按批补关键失败断言、实施、定向普通/race 回归、更新实际证据，不跨批自动推进。提交和推送由用户操作。不连接云实例、不压测；不改 Due fork，tx runtime 缺口先说明。

| 批次 | 修改位置与交付 | 核心验收 |
| --- | --- | --- |
| D2-A 房间执行与生命周期（已完成） | txgame `server/services/pvp/modules/internal/room/` 增加 Fightroom 队列、SModState、Fightrole/ModState；迁移 `handler/`、Manager 与 Tick 的状态访问，公开入口仍经 `modules` | 请求、Tick、断连及结算串行；队列有界；入队不等于执行成功；等待结果、取消和关闭无循环等待；已接纳房间任务有明确终态 |
| D2-B KCP 退出与回收（已完成） | Pvp `battle.go`、`network/`、房间及 battle 模块；复用当前安全握手和 YAML 公私钥；按成员和连接代数收敛状态所有权 | Join/Resume/Leave、凭据拒绝、旧连接隔离；Leave 生效后原连接保留有限宽限；结算回收结束再释放房间；补验当前 LeaveResp 失败及关闭 race |
| D2-C 统一封帧（已完成） | 房间 SModFrame、Fightrole.ModFrame、executor 原生 ticker；`txgame/gen/cmd/fightroom.go` 声明并生成各端协议，不手改产物 | 50ms 统一封帧；目标帧窗口、截止等号、重复/缺失/迟到输入、稳定排序、连续帧号；以可控时间验证，不依靠睡眠碰边界 |
| D3-A txbot 战斗会话与选帧（已完成） | txbot 现有 transport/battle/player、control/scenarios；复用 Due Client/收发核心；声明时间探测与时间轴协议 | 建房后 KCP 进入；四时间戳扣除服务端停留时间；RTT/抖动及时间映射；目标帧公式、超窗拒绝、异常样本及重连校准；人工/脚本/场景共用操作 API |
| D3-B 有界历史与追帧（已完成） | SModFrame 确认历史、ModFrame 玩家恢复进度；txbot 战斗会话和补帧协议，见[原构建恢复契约](#t2-d3-b-原构建交付与边界2026-12-03) | 房间队列中确定恢复边界，历史接续实时帧无缺口；连续收到与执行进度分开；旧代次进度无效；历史不足明确失败；补帧不阻塞实时封帧 |
| E 正式本地收口（已完成） | txgame/txbot 正式装配、两玩家各自房间、本机两Pvp进程，见[本轮证据](acceptance/t2-e-formal-20261203.md) | 大厅登录→建房→KCP 进入→同步选帧→输入广播→重连补帧→离开/结算回收；不串房、不重投、不重建旧局；保留大厅 SID/Ack/回放断言 |

每批执行步骤：

- [ ] 在所属工程补上表关键行为的失败断言，记录与当前实现的差异。
- [ ] 迁移唯一状态所有者和正式调用方，同批删除被替代的直接修改/重复状态路径，不恢复兼容层。
- [ ] 协议变化时从 txgame/gen 固定导出入口生成 Go/TS，验证产物整包编译和 BON 互通；不得由 DTO 另生成第二套 Handler。
- [ ] 从 txgame/server、txbot 各受影响模块运行定向 `go test` 与 `go test -race`；生成器变更在 txgen/tests 验证。最后 E 才运行完整有限本地流程。
- [ ] 将实际命令、构建身份、结果及未验证边界记入证据；旧 D2 失败不能被新方案文字覆盖。

参数边界：帧间隔固定为本次验证的 50ms。队列容量、未来窗口、历史容量、补帧批量和退出宽限在所属批次实施前明确有限值及耗尽行为，记录为示例契约，不宣称经过容量测试；不为尚未确定的参数预建公共配置系统。D2-A 已采用128条等待任务、队满立即拒绝、开始前取消不执行和关闭耗尽已接纳任务；D2-B 采用2秒固定宽限、1秒 Tick 检查；首次发送尝试结束后计时，重复 Leave 不延期，缺失完成事实按请求 deadline＋2秒兜底，无 deadline 的内部调用默认5秒请求期限。结算保留清理 Tick 至回收结束；调度可能晚于截止，不承诺硬实时或客户端必达。

范围外：匹配、容量预占、新调度节点、压测调度器、可信战斗模拟、客户端预测回滚、可信快照生成、持久化录像与完整战斗重演。首期只验证输入编排和历史窗口内恢复，不承诺任意断线时长可恢复。房间业务回收状态不扩展为 tx 通信 Actor 的通用 Closing 状态机。

### D2-C 实施结果（2026-12-03）

SModFrame 统一50ms封帧，ModFrame 维护接纳进度；原生 ticker 在房间执行者中唤醒，不为 Tick 再套一个模块或第二条状态队列。协议由同一 Actor 接口生成 `PVP_Input` 和独立下行 `PVP_Frames`；仅选入 Pvp node 的 KCP 集合。Gate 继续只开放原 Play，内部 RPC 的 Act 与大厅 SID/Ack 不变。

- 固定示例边界：未来8帧，每玩家每帧最多8条一次性指令，历史256帧（12.8秒），广播批次最多32帧；未作容量结论。ModFrame 的 InputSeq 在新接入代次重置，CommandID 整局严格递增。每个有效新输入可替换同帧持续控制；一次性指令累加、限额检查成功才推进进度，缺失控制清零。
- 帧 epoch 为本地业务实例建立时刻，使用单调时钟；Game 原创建时间仍决定业务截止，不因建房延迟或重连延长。到期前完整50ms区间封定；不补造实例建立前的帧，不在提前退出后虚构未来确认帧。
- 输入实际入桶前推进截止帧，等号算迟到；排队不延长期限。排空已接纳任务，取消创建的空实例仍由 Tick 回收。发送在队列外执行，有限历史不足时明确结束该局并记录原因；没有自动重投或历史缺口伪装。
- txgen 补齐普通嵌套 DTO 的客户端可达类型投影，保留命令别名、可见性及 data/cmd 同名边界；客户端没有 GD 存储代码。各端通过固定脚本再生成。

本地结果、适用源码和未验证边界见[封帧验收](acceptance/t2-d2c-frames-20261203.md)。D3-A 已完成 KCP 核心、公钥 YAML、时间探测及选帧；D3-B 的应用消费进度和追帧协议已通过针对性本地回归，见[恢复证据](acceptance/t2-d3b-recovery-20261203.md)。D2-C 历史证据不冒充 D3-A 验收。


## Pvp node KCP 直连前置条件

1. **装配与地址**：txgame 是工程名，只有 Pvp node 装配 Due 原生 KCP Server，Game node 不开 KCP。KCP 端点与内部 Node RPC 地址分开登记、下发；不增加中转 Gate node，也不把大厅 Gate 改成多 Server。
2. **实体归属与准入**：Role actor 继续校验、选择实际宿主并内部 RPC 建房。通过独立 Access/GrantAccess 流程取得已有房间的实际端点和限时凭据，不强制迁移业务入口，不新增第二套 RoomID 目录。凭据发放成功不保证稍后仍可加入，Join/Resume 再检查状态与成员。
3. **本地连接身份**：KCP 直连不写玩家 UID→Gate/Pvp node 的 Locator，也不建立 Gate 用的 BindActor 关系。Conn.Bind 若使用，只绑定本地连接身份。接入代次只用于本地连接替换和旧操作隔离；RoomID 实体归属、玩家大厅绑定与战斗连接是三个边界。
4. **邮箱与下行**：内部 RPC 和直连操作投递同一个 Room actor 邮箱；内部结果回 RPC 调用方，Gate 请求回原 SID，KCP 请求回原连接/代次。本地 Actor.Deliver 不自动回复 KCP，复用现有结果关联能力。主动通知显式选择大厅或战斗接收目标，不双发、不自动回退。既有 Gate node→Pvp node 路径保留，SID 邮箱语义不变；客户端本地通道标记和静默展示不改变消费/Ack。
5. **恢复与结束**：短断/地址变化采用新 KCP 连接、有效凭据、Resume 与当前快照，不承诺自动迁移地址，不增加战斗 SID 回放。旧接入不能修改或解除新接入；房间状态、成员、业务截止决定准入，不因通信重连重新创建旧局。房间保留低频 Tick 和兜底结束检查，显式销毁 Room actor，不恢复通用空闲卸载。
6. **网络与安全**：Due 原生 KCP Server 不自动具备集群 Gate 安全握手；已确认 YAML 公私钥及原生安全握手；D2 接线与关闭边界见专项证据，不自制加密、不把 Ticket 等同加密链路。复用进程级 Packet 正文上限，UDP 可达后进行有限验收；匹配、容量预占、调度节点和 KCP 压测均后置。

目标流程：

```text
HTTP Login → txbot → WS Gate node → Game node / Role actor
                                        │ 校验、选择宿主、内部 RPC 建房/授权
                                        ↓
                                  Pvp node / Room actor
                                        │ 实际端点、限时凭据
                     txbot ← Gate node ← Role actor
                       │
                       └─ KCP 直连 Pvp node → 原生 Room actor 邮箱
                               │              │ 校验对局、成员、接入代次
                               └← 请求响应 / 状态通知 ← 独立业务房间
```

上图的接入、输入与时间校准已由 D3-A 接线，追帧由 D3-B 接入。控制、状态声明与请求关联见[业务与网络调用](../../txgame/docs/pvp-kcp.md#业务与网络调用)；KCP 的实际结果见 [D3-A 证据](acceptance/t2-d3a-battle-20261203.md)，不能用旧 WS 回归替代。

## 当前下一步

[R2 大厅与战斗连接](IMPLEMENTATION_PLAN.md#r2)已分离。大厅通过 `FightRoom_Current` 查询，短断和登出不终止独立战斗连接。下列三步追帧、G 与 F 均已收口；L1/L2 中的历史容量规划不作为 Pvp node 示例的后续工作。

<a id="kcp-live-recovery"></a>

### KCP 重连后的收帧与操作准入（三步已实施）

原 F4、G4 结果仍对应各自构建。[弱网用例](../../txbot/modules/battle/weaknet_test.go)中的三档虚拟时间对照说明，执行到首次恢复帧时，客户端仍可能持续落后。以下批次保留每批最多 32 帧、单个在途补帧请求、整局历史和现有缓冲上限。本次调整不引入增批、流水拉取或状态快照。

| 步骤 | 修改位置与目标 | 验收条件 |
| --- | --- | --- |
| 1. 接入后合流（已完成） | txgame 的 Fightroom 在 Resume 接纳后按现有执行窗口广播，历史查询可读至本次查询时已封定的帧。移除广播、输入与补帧上界对固定恢复帧 H 的依赖。服务端继续验证成员资格、时间轴、连接代次、玩法阶段、输入目标帧和上报进度。 | 已执行 317、接入时封至 320，尚未确认 320 也能收到窗口内的 321；超出窗口的广播仍跳过。输入不再因 E 未到 H 被拒，旧连接或非法目标帧仍被拒。 |
| 2. 客户端控制操作（已完成） | txbot 玩家核心分别维护最大连续收帧号 V、最大连续执行帧号 E 和当前时间轴的服务端水位 S。业务输入入口共享同一判断，人工指令和场景复用。按玩法确定允许的帧差与观测有效期，覆盖临界值；保留原有选帧校准。 | 水位新鲜且 S−E 在容忍范围内才开放操作。仅 V 追平而 E 落后时仍禁用；即使差距为零，水位过期也禁用。收到新鲜观测后重新判断。封帧、收帧、消费和确认在禁用期间照常进行。 |
| 3. 缺帧与退出（已完成） | 在恢复流程内，只读历史查询按 V 请求；单次超时后重查，再决定是否退避补缺。整轮共用一个截止时间。同步迁移依赖固定 H 或服务端 Ready 的协议声明、生成产物、场景退出条件、文档和测试。 | 下列反例定向普通及 race 回归；保留持续慢网下差距不收敛、期限或房间终态解除等待、追平后连续消费新广播的断言。分别记录客户端模拟与正式 KCP 入口的结果。 |

第 1 步保留入场水位 H 和 Progress.Ready（E ≥ H）的协议语义，供当前 txbot 使用。服务端窗口只取 E；历史查询取处理时已封帧号。定向断言见 [Fightroom 恢复用例](../../txgame/server/services/pvp/modules/internal/room/recovery_test.go)，正式接线见 [KCP 接入用例](../../txgame/server/services/pvp/kcp_integration_test.go)。本次本机回归中，room 全包普通/race 均通过，正式 KCP 接入用例使用本机 etcd、Redis 实际运行普通/race 两轮并通过。第 2 步在 txbot 玩家核心按帧差与观测年龄计算 InputReady。第 3 步由同一 Catchup 操作在调用方截止时间内串行重查；有效断言见 [txbot 弱网用例](../../txbot/modules/battle/weaknet_test.go)。该用例使用虚拟时间与本地传输夹具。第 3 步的 battle、player、双玩家场景和 stdio 控制包均通过普通与 race 回归；319 与弱网退出专项连续 10 轮 race 通过。

**正式 KCP 重连定向补验（2026-12-05）。** 本机运行 `python3 -B tests/lobby-local.py --scenario battle-resume`（txbot 工程目录）。普通源码构建的 txbot 与 Login、Gate、Game、Pvp 四个进程均正常退出。服务端二进制 SHA256 为 `2b6e869a95dffe48dfcd6c31ed712280ded9227bd2f88b52c843943ffe01e510`，txbot 为 `d76b0136f5f2c93f4543046cf63ef0377828fa6248e36d6e6799c917dbabff11`。

大厅断开期间，txbot 复用缓存凭据，安全 KCP 换到第 2 代，同房同时间轴保留 E=2，Resume 水位 H=13。一次历史读取最多返回 3～34，首次确认前 V 已到 35、E 仍为 2，因此第 35 帧来自实时广播。随后按 3～34、35～36、37 连续消费；E=34、S=35 时水位新鲜、操作准入开放。输入序号 1、指令号 2、操作码 10 在目标帧 37 的广播中与发送载荷一致。脚本在发出该操作后若需要补历史即判失败。Python 普通追帧循环共用 15 秒单调时钟期限。单次本机正常网络结果与上文弱网夹具的超时、迟到和重复帧证据分别适用。

**水位与进度。** V 和 E 都按连续帧推进，E ≤ V。恢复同一对局时以保留的 E 为起点。当前代次的入场状态、更新的房间状态、实时广播或有效时间探测可提供水位观测；迟到的旧水位、旧代次回包和历史补帧不得把过期水位刷新为新鲜。重连时的封帧号可作初始观测。50 ms 示例采用最多落后 4 帧、最多 250 ms 的本地观测年龄，均含等号；stdio 与场景共用判断。有效校准及目标帧窗口另行检查。

**缺帧验收。** 以已经执行到 318、提前收到广播 320 和 321 为起点。夹具通过分开发送广播与补帧响应制造缺口，保留单条 BON 响应的完整性。

1. 验证 E=V=318，320、321 仅暂存。发送 `Catchup(AfterFrame=318)`。首次请求超时不推进游标。
2. 若退避期间广播补回 319，重新检查时 V 已连续到 321，直接消费；断言没有为原缺口发第二次请求。
3. 若 319 仍缺，仅对当前代次从最新 V 再读一批。注入重叠的 320、321 以及第一次请求的迟到响应，分别检查请求关联和帧去重。消费者执行序列必须严格等于 `[319, 320, 321]`，每帧一次。重复读取未确认批次沿用既有语义，此断言以消费者正常执行并确认作为边界。
4. 在等待或退避时分别触发整轮超时、房间结束和连接换代；旧流程停止发送，旧响应不推进新代次。重复读取只适用于历史查询，战斗输入、一次性指令及进度上报沿用现有发送语义。

### T2-G 状态归属与可信调用入口（2026-12-05，G1/G2/G3 完成，G4 已完成）

2026-12-05 确认 [可信来源与分派断言](acceptance/t2-g3-invocation-20261205.md#有效断言与迁移)：来源由可信接收入口建立，统一为 client/cluster/local；KCP 使用生成的 client 集合，删除手写名单与整组 true 选择。Gate 仍显式登记当前 Play 等既有方法，不自动开放战斗连接方法。复用同一 DTO、Handler、Due 邮箱与 Fightroom 队列，保留房间凭据/连接代次鉴权、原路响应、SID/Ack和取消排水；不新增传输实现或扩大 fork。G3 已实施，普通/race、客户端产物不变与依赖跳过见 [G3 本地记录](acceptance/t2-g3-invocation-20261205.md)；G4 已完成。

按 [房间状态归属](../../txgame/docs/pvp-kcp.md#g1房间唯一持有接入状态)推进：Due KCP 继续负责物理连接，生成分派连接 Room actor；Fightroom/Fightrole 统一持有凭据、当前业务连接代次、退出与通知资格，删除独立 Battle 模块的重复成员状态。G1 同批迁移业务状态、正式调用与有效断言并删除旧实现，G2 定向补验真实 KCP 和关闭排水。保留首次已有房间/可信身份预检、原连接响应、取消与已接纳任务、SID/Ack；G1/G2 不改协议或扩大 fork；KCP 白名单收敛另按下方 G3/G4 推进。G1 已完成状态与正式调用迁移，删除独立 Battle 模块；结果及未验证边界见 [G1 记录](acceptance/t2-g1-ownership-20261204.md)。G2 已完成两项正式用例及 txbot battle/player/control 的普通/race 定向回归，见 [G2 记录](acceptance/t2-g2-formal-20261204.md)，未重复整套 F6。

### T2-F 开放房间与整局恢复（2026-12-04，F1～F6 完成）

按本轮共识选择开放房间 debug 模式，房间目录与当前对局查询见[开放房间契约](../../txgame/docs/pvp-kcp.md#开放房间与当前对局)。新增pvp.map、创建者房主/默认红方、加入指定红蓝、准备到期不足人数仍可开始和房主提前开战；新增开放列表与当前对局查询，复用现有Locator/Registry。内部创建改为Create，KCP准入改为PVP_Connect，房主手动开战为FightRoom_StartFight，不留旧名别名。服务端保存整局历史，客户端仍有界分批消费，补齐长恢复和新客户端从0恢复入口。

F1 已完成 Excel 配置、红蓝枚举、Go/TS 配置产物与针对性本地回归，见[F1 证据](acceptance/t2-f1-config-20261204.md)。统一枚举声明接线已完成，步骤见 [配置与协议生成顺序](../../txgen/docs/design.md#配置与应用协议的生成顺序)，结果见 [本地证据](acceptance/t2-f1e-enums-20261204.md)：config 阶段从 Luban 枚举集合全量生成一个 data 输入声明文件，随后显式运行 GD/协议生成；不增加逐枚举配置或运行时依赖。F1-E 已通过三端隔离编译、BON 互通及应用再生成；F2 已接入配置快照、阵营、准备/开战及协议更名，见 [F2 本地证据](acceptance/t2-f2-room-20261204.md)；F3 已接入开放列表、业务加入与当前对局查询，见 [F3 本地证据](acceptance/t2-f3-directory-20261204.md)；F4 已完成整局历史、有界实时交接及 CommandID 上界恢复，见 [F4 本地证据](acceptance/t2-f4-history-20261204.md)；F5 已完成玩家冷恢复与同房间双玩家编排及针对性本地回归，见 [F5 本地证据](acceptance/t2-f5-pair-20261204.md)；F6 已完成同一普通源码构建的正式有限本地验收，见[F6 证据](acceptance/t2-f6-formal-20261204.md)；双地图、指定阵营、同房间双玩家、长断线/新登录恢复、SID/Ack和宿主排水均有本轮结果。F 阶段六工程原构建交付与建房预检失败的空 Actor 回收补验见[收口清单](acceptance/t2-f-delivery-20261204.md)；F6 保留原构建边界，KCP 白名单收敛按 [可信来源与分派断言](acceptance/t2-g3-invocation-20261205.md#有效断言与迁移)推进：G3 已完成，G4 已完成。职责调整见上方 T2-G，G1 状态迁移和 G2 定向补验均已完成；不自动压测或提交。准备计时、实际开战计时与回收分离；历史T2-A～E证据仍按原构建有效，不覆盖新规则。后续交付继续展示实际相关代码、简要流程图和验证边界。

### 已完成基线与待执行范围

T2-D1 已完成，实际范围和回归见[有效证据](acceptance/t2-d1-declarations-20261203.md)。D2 已接安全 KCP 与准入，D2-A/B/C 已完成房间队列、原连接宽限、统一封帧及正式补验，见 [D2-C 证据](acceptance/t2-d2c-frames-20261203.md)；D3-A/B 已完成针对性本地回归，E 已按[E 原构建验收范围](#t2-e-原构建验收范围2026-12-03)完成本地收口。T2-A～E 原构建见[原交付核对](acceptance/t2-delivery-20261203.md)；包含 F1～F6 及收尾定向回归的[F 阶段六工程原构建清单](acceptance/t2-f-delivery-20261204.md)已同步。当前功能主线已完成本地验收；不自动扩大 fork 或启动压测。提交和推送由用户操作。

B0～B3 已完成，证据见 [B0](acceptance/bon-baseline-20261129.md)、[B1](acceptance/bon-b1-20261129.md)、[B2](acceptance/bon-b2-20261129.md)、[B3](acceptance/bon-b3-20261129.md)。B4 条目级隔离证据见 [B4](acceptance/bon-b4-20261129.md)。B5 正式入口与剩余边界见 [B5](acceptance/bon-b5-20261129.md)。T0 与 T1-A/B/C 已完成，T3-A/B/C、D1 与 D2 同机有限编排已完成；跨机部署、取证与阶段容量实测已完成，结果见下文“云端测试结束与未完成边界”；未达标与未验证项不标记为通过。后续 KCP 玩法扩展另行评审，不自动恢复云测。

### T1 分层与分批实施

T1 只做有限客户端流程，复用 Due WS Client；不建设 KCP、集群任务控制、行为树或负载调度器。参考 txgame 的入口、装配、模块、业务分层，不复制 Node/Actor/存储宿主。

- `txbot/cmd/txbot`：参数、进程信号、退出码。
- `internal/app`、`internal/config`：按配置装配共享 Due Client 与 HTTP Client，统一启动关闭。
- `internal/report`：有限验收的结果与错误，不在收包回调打印日志。
- `modules/login`：HTTP 登录和票据、公开 Gate 地址。
- `modules/transport`：Due 原生帧、WS 连接及物理关闭，不理解业务。
- `modules/session`：账号接入、选角 Ready、请求 Seq 关联、SID 邮箱信封及累计 Ack。每会话独立状态，不建立全局收发串行队列；消费成功才推进 Ack，发送失败/超时不自动重投。
- `scenarios/lobby`：Bag、Rank、Notify→Pong 流程和断言；复用 session API，不接触 socket 或自行编解码。
- `gen/cmd`、`gen/data`：同源生成协议；`tests`：离线协议及正式入口有限验收。

依赖方向：入口→装配→场景→会话→Due Client／生成协议。连接可替换，SID 与消费进度由逻辑会话持有；后续恢复按接入代次隔离旧连接回调。各会话等待请求有界，回调只解析、关联和消费通知，不同步执行下一步场景。未来负载层复用同一 API，独立记录完整计划分母、未发送、完成和延迟，不以实际发送数作为计划分母。

批次：

1. **T1-A 基础有限联通**：配置、装配、HTTP Login、Due WS、必要时建角、RoleLogin/Ready、Bag/Rank、Notify→Pong、累计 Ack、超时/取消及正常关闭。先契约回归，再连接当前正式入口；报告区分测试替身与真实服务端证据。
2. **T1-B SID 恢复**：原 SID＋最后已消费 Ack 回放、迟到响应、旧 CID 隔离、消费失败不确认；重连不重投业务请求。
3. **T1-C 失效与退出**：Gate 重启旧 SID 拒绝、新登录恢复业务状态，收齐连接与请求资源；迁移有效断言后再考虑替代 txclient 验收。

当前 T1-A/B/C 已完成；不自动进入 T2。真实环境不可用时报告阻塞，不以替身通过冒充正式入口通过。T1 不以多连接数或吞吐作为验收目标。


### T1-A 实际结果

2026-11-30，已按上述包边界接通有限流程。txbot 全包测试、会话相关 race 通过；隔离依赖下，新账号建角登录与已有角色登录两轮均完成 Bag/Rank、Notify→Pong 和累计 Ack 发送，客户端及 Login/Gate/Game 正常退出。结果与构建边界见 [txbot T1-A](../../txbot/docs/acceptance/t1a-20261130.md)。没有新增生产协议、Due fork 修改或负载调度。

累计 Ack 通过单会话后台任务合并当前进度，保留同值保活；请求表默认上限 8，超时或取消不重投。消费回调同步返回后推进 Ack；回调不得同步等待同连接请求。T1-A 的结果只适用基础接入，不作为恢复或最终裁剪证据；T1-B 独立记录接入代次与恢复结果。


### T1-B 原 SID 恢复接线

- 逻辑会话持有 Role/SID、恢复凭据、最后消费 Ack 和单调请求 Seq；每次物理接入由独立 attachment 持有连接、Ready 状态和等待结束信号。
- 短断结束本次 pending 等待，保留逻辑状态；通过原 Gate 地址发送 Route 414 与最后 Ack，只等待空 Ready，不重投旧业务请求。新旧控制 Seq 都可为 0，pending 清理必须按对象身份核对，旧等待方不能删除新控制请求。
- 消费与接入切换串行；旧接入回调不推进 Ack、不完成新请求。累计 Ack 的快照与发送受同会话发送锁约束。
- 远端已关闭的 Due WS 连接，适配层将 `ErrConnectionClosed` 和 `ErrConnectionNotOpened` 都视为关闭完成，不扩大 fork。
- 正式有限场景复用当前 Login/Gate/Game：A 短断期间由不同账号 B 发布三条通知，A 以原 SID 恢复后按最后 Ack 顺序消费，再发新的 Ping。不使用 txbench，不新增服务端协议。
- 旧 CID 的服务端 Ack 拒绝复用现有 `TestNativeLoginAndRestore`；与 txbot 客户端旧回调隔离断言分别报告，不把客户端丢弃旧回调当作服务端邮箱保护证明。

T1-B 实测完成：全包及会话 race、正式三进程短断回放、真实 WS 对端断链恢复、Gate 旧 CID Ack 专项 race 均通过。证据与适用边界见 [txbot T1-B](../../txbot/docs/acceptance/t1b-20261130.md)。本批未改 Due fork；T1-C 结果见下节。

### T1-C 会话失效与退出结果

已完成正式源码三进程重启验收：原地址 Gate 正常停启前后，客户端先确认旧 SID 收到 SessionEnded，再新登录取得新 SID，保持原 RoleID 与 Bag 快照，重建订阅并完成 Notify→Pong；客户端与服务进程正常退出，依赖容器回收。全包与相关 race 通过。测试编排复用 app/session，不增加运行层重启钩子或自动重投。见 [T1-C 证据](../../txbot/docs/acceptance/t1c-20261130.md)。

Gate 的 420 拒绝与 421 会话结束分别由客户端错误类型表达，不能以超时推断失效。既有真实 WS 测试补齐升级连接 Handler 收尾屏障，避免跨用例访问全局 Packer 的竞争。不扩大 Due fork。

T1 仅证明有限请求链路；本批保持 Game 存活，不宣称 Mongo 灾后恢复或异常宕机接管。txclient 其他验收未自动退役。下一步先做 T3 大厅发生器，KCP 前置契约与实施均后置；尚无 KCP 或负载发生器。

## T3 大厅发生器实施计划（2026-12-01 修订）

当前入口见 [P1～P4 旁路压测](txe2e-plan.md#bench)。txbot 独立交付 txbench，txgame 独立交付诊断 test 包与 clusterctl。txe2e 编排本机分片、跨机部署、外部集群接入和最终判定。下文 T3 分期结果只记录当时的步骤与证据，不能用作新入口的实测记录。

### 固定职责与复用边界

- `modules/transport` 继续复用 Due `cluster/client`、`Proxy.Dial`、`Conn.Push`、Route/Disconnect 回调及 `network/ws`；进程共享 Client、会话各自连接。不新增 socket 收发循环、连接池、通用网络框架或 Due fork 扩展。
- `modules/session` 继续持有请求 Seq、SID、累计 Ack、消费及恢复边界。Due Seq 用于请求关联，SID 下行序号用于回放/裁剪，两者不得混用。
- `internal/bench/load` 负责计划时刻、有限在途的发起组织与运行阶段；不接管协议和网络。`internal/bench/report` 负责互斥结算、直方图与分片结果。`scenarios/lobby` 负责有限业务流程，`scenarios/traffic` 负责流量探针校验。
- `internal/bench` 与 `cmd/txbench` 装配压测参数和流程；`internal/app`、`cmd/txbot` 只装配普通机器人场景。`modules/player` 复用共享接入能力，新能力不改变 lobby/replay 有限验收命令。
- 不注册 txbot Node，不接 NATS 控制、不做行为树、KCP、监控平台。不删除 txclient 的独有验收。采集优先使用 pprof 和成熟系统工具。

### 目标与已确认口径

以下为 T3 原批次口径，后续容量验收见[大厅压测目标](#lobby-capacity)。当时计划万连接入，20 条上行/连接/秒、50 条下行/连接/秒、180 秒。完整计划上行 36,000,000 条、下行 90,000,000 条。完成率均 ≥99.99%、响应 P99 <60 ms、服务端队列零丢弃。不重投，不通过减少实际连接数缩小分母。

以下口径已确认，实际采用方式与证据见文末 T3-C；不把计划建议当作历史基线：

| 项目 | 契约 | 接线依据 |
|---|---|---|
| 下行 50 条组成 | 包含请求响应，另计主动通知；登录、心跳和 Ack 不计业务量。每个计划请求对应的预期下行可确定，未发请求对应的下行仍留在分母 | 已确认 txbench alternate：20 Pong＋30 ProbeNotify |
| 正文与业务 | 固定载荷与纯内存 Handler，保留真实跨节点路由；不把逐请求 DB I/O 混入吞吐基线 | 复用 System_Ping/Pong/ProbeNotify；ProbeID 与 ServerTime 校验，BON 正文 |
| 迟到发起 | 允许在当前计划槽内发起并记录调度迟到；下一槽已到则旧槽记未发，不补发，不突发追赶 | T3-A 采用明确槽边界做离线验证；真实测量使用同一规则 |
| 响应 P99 | 从实际发起（含编码/准入/Send）到响应校验消费完成；同时报告计划起点总延迟及欠发，不偷偷替换历史指标 | 已确认，并单列计划起点延迟 |
| 截止时间 | 请求沿用明确超时；窗口结束停止发起，有限收尾至最后一条允许的请求期限，单列窗口内/收尾完成，不延期救成功率 | 请求默认 10 秒；统计截止固定窗口后 10 秒，窗口与收尾分别计数 |

服务端不能独立产生或标识 50 条下行时，先说明实际缺口，不能用多发上行、减少分母或新增隐蔽生产协议凑目标。稳定吞吐与断线恢复分开，基线遇断链保留原计划并报告异常，不自动重登补连接。每会话在途上限是可见配置；现有默认 8 不是已证明足够的万连预算，也不自动提高为无界。

### T3-A：计划时钟与统计账本（首批）

修改范围：txbot 新增 `internal/load/plan.go` 及关键测试；在 `internal/report` 增加负载账本和测试，保留当前有限流程 Result；同步本计划与 README。此批不改 session、transport、txgen、服务端或 Due，不新增真实发流命令。

实施内容：

1. 定义一次运行的连接范围、速率、时长、分片身份与计划序号。根据固定起点计算应发槽位，不用“上次完成时间 + 50ms”安排下一次请求。
2. 在 50ms 周期内确定性错开各会话相位；为后续多机保留全局账号/会话索引。使用传入时间的纯计算，测试可推进虚拟时间；不先实现时间轮或通用调度框架。
3. 越过槽位记为未发，仅当前有效槽可尝试发起。计划每条只结算一次；准入失败、发送失败/未知、业务错误、超时、取消和正确完成相互区分。
4. 两层统计：发起层区分未发与已进入发送尝试；请求终态互斥结算。发送接纳是过程指标，不与完成数重复相加。晚到响应、重复下行另记，不把已超时请求改写为成功。
5. 记录计划、发起、Send 返回、完成四个时间点的定义；本批只定义事件/归类，直方图选型与热路径实现放在 B/D。Due Send 返回不称为 socket 写出或服务端接纳。

首批验收：

- 4 个会话、20 条/秒、2 秒，完整计划恰为 160；虚拟时间跳跃、失败和取消均不缩分母。区间采用 `[start,end)`，边界不重计。
- 相位错开仍保持各会话计划数量和顺序；分片计划合起来与单机完整计划一致。
- 虚拟时钟跳过多个周期时，旧槽全部归入未发，不能以补发改写；慢完成不改变后续计划时刻。
- 用成功、在途满拒、发送失败/未知、超时、业务错误和迟到/重复事件构造闭合账本；未发原因只计一次，重复完成不增加成功数，未知结果不归成确定未执行。
- 预热不进入正式计划，窗口后完成另计；截止清算剩余请求，提前中止仍保留原计划并标记未完成。
- 完成针对性 Go 单测及全包编译，生成小样本结构化报告用于审阅。没有网络发流、吞吐 benchmark、真实服务启动或压测。

通过后交付：计划计算与统计契约、关键反例、实际测试结果；明确 A 只能证明数学和归类正确，不证明 Due 发送或系统负载。

### T3-B：Due Client 发起与完成解耦

- 修改 txbot `modules/session`、`internal/load` 及其测试。先核对当前同步 Call 能否直接复用：共享请求关联与错误清理，不建立第二套 pending 表。
- 只补完成发流所需的提交/完成接点；保留 Call 给有限场景使用，二者走同一序号、编码、发送与取消核心。不恢复通用 RPC Future，不增加专属网络通道。
- 发起器不等待响应后才推进计划；有界在途、有限发送任务，不逐计划创建无限等待 goroutine。Send 阻塞只能影响对应会话/受控分片，不能占住整个发生器的公共调度入口。
- 利用 Due 原生 Push 与回调，消费校验完成后累计 Ack；保留旧接入隔离与不重投。时间记录覆盖编码/准入及本地 Send，不虚构 socket 已写出。
- 关键验证：用受控连接/回调让 A 的响应延迟和 Send 阻塞，B 仍能按计划推进；在途满计未发并释放；取消/关闭/迟到响应只结算一次。复验 T1 核心会话回归与 race，不做吞吐结论。

### T3-C：真实大厅负载场景与有限运行

- 已复用 txgame 纯内存诊断请求和通知入口，20/50 关系见上表；未新增生产协议。
- 在 `internal/bench` 和 `scenarios/traffic` 装配渐进接入、Ready 屏障、预热、正式窗口、有限收尾和关闭。接入未达目标则运行失败，不以少连接冒充原目标。
- 使用运行/会话/请求身份关联下行，检验关键正文、唯一完成和同会话顺序；计划通知计数不能依赖实际已发送数量。延迟与完成数不能通过去掉超时样本包装达标。
- 有限本地多会话验收，核对响应/通知分别闭合、Notify→Pong、Ack、无重投、断链如实失败、正常及取消退出。远端裁剪仍需既有服务端证据，不能仅靠 Ack sent。
- 交付的是小规模功能正确性，不运行万连或以此宣称 20/50 达标。

### T3-D：分片结果与可重复多机编排

- 以配置/脚本分配不重叠账号范围和统一运行窗口，不建设常驻控制服务。校验运行身份、包摘要、参数、分片闭合、就绪状态及实际 Gate 分流。
- 每分片独立计数和可合并延迟直方图；优先复用成熟直方图实现，按分片累计、不逐消息日志或全局锁。合并直方图后计算总 P99，不平均分机 P99，并保留每机结果。
- 失败/缺失/重复分片不能静默忽略；处理信号、超时、异常退出，保留部分结果并非零退出。统一开始时间需说明跨机时钟误差；单请求延迟仍用本机单调时钟。
- 离线合并反例和有限多进程回归通过后交付。CPU、GC、网卡、调度等使用成熟工具取证，不新建指标平台。

### T3-E：发生器校准（必须另行授权运行）

- 固定服务端与总目标负载，改变发生器进程/机器分摊，比较欠发、调度延迟、Send 等待、解码/校验成本及 P99；记录实际用核、GC、内存、网络及在途占用。
- 单独记录工具链路能力与正式业务链路结果，不以 mock/echo 数字宣称服务端达标。没有发生器余量证据就不归因服务端，更不能声称换 Go/Due 自动消除客户端瓶颈。
- 达到校准要求后，才申请 L1 的 2000→5000→10000 和 180 秒正式窗口；原完成率、P99 和零丢弃门槛不放宽。机器预算和校准负载届时确认，本次不租实例、不部署、不运行。

### 本轮交付与下一步

T3-A/B/C 已完成计划、账本、发送/完成解耦与有限真实场景；D1 和 D2 同机有限编排已完成，下一步评审跨机取证与 E，不自动发起容量压测。T2 KCP 保留为后续独立方向，不阻塞 T3/L1 大厅链路。

### T3-A 实际结果

2026-12-01，txbot `internal/load` 与 `internal/report` 完成固定起点、全局相位、遗漏不补发和互斥账本。160 条虚拟计划中模拟完成 144、漏槽 12、满拒 4，窗口内/收尾完成分别为 143/1；提前中止保留原分母。针对性单测、race 和全包编译通过，未运行网络验收或压测。证据见 [T3-A](../../txbot/docs/acceptance/t3a-20261201.md)。

只保留每会话游标和当前在途记录，终态后由回调释放 Attempt；不保存逐消息永久历史。新增代码未接 CLI、Due 或真实网络。T3-B 已按此边界完成，见下节。

### T3-B 实际结果

2026-12-01，Submit 与同步 Call/控制请求复用一个 pending 表、递增 Seq 和每会话有界单写队列。通过 Due 原生 Conn.Push 发送，发送返回与响应完成独立通知；内部分片 Dispatcher 已接账本，不维护第二套请求目录。取消排队项不发送，进入原生发送后的错误/取消不证明远端未执行，不重投。

受控连接验证 A 阻塞不拖住 B、满拒、排队取消、Seq 顺序、Ack 与唯一完成；全包及 modules/internal/scenarios race 通过。审查发现的关闭锁等待已以反例复现并修复：先失效接入、关闭连接，再等待发送收尾。证据见 [T3-B](../../txbot/docs/acceptance/t3b-20261201.md)。

没有启动正式业务进程或新发流 CLI，不将单测等同真实吞吐。每会话发送协程和有界等待成本留在后续校准，不承诺性能收益。下一步先冻结 T3-C 的 20/50 产生关系、正文、完成截止和 P99 起点，再接有限真实场景；KCP 后置。

### T3-C 前置核对（2026-12-01，已确认并接线）

现有 `txgame/server/services/game/handler/role_system_ping_txbench.go` 已提供额外下行入口：显式 `-tags txbench` 加 `TXBENCH_PING_EXTRA_DOWN_COUNT=alternate`，正 ProbeID 的奇/偶请求分别先发布 2/1 条 System_ProbeNotify，再返回一条 System_Pong。每会话连续 20 个计划 ProbeID 对应 20 Pong＋30 Notify，完整计划不按实际发出数量重算。ProbeID 必须按计划槽分配，遗漏计划不能导致后续奇偶重排。普通包不产生额外通知，不能将其结果称为 20/50。

现有 `TestBenchPingNotifications` 定向回归通过（`go test -tags txbench ./services/game/handler -run '^TestBenchPingNotifications$' -count=1`），只证明已有 Handler 的有限通知数量与正文，不是正式网络验收或性能证据。此次没有修改服务端/协议或 Due fork。

已向用户提出具体口径确认：复用上述诊断构建；P99 从客户端实际发起（含编码与准入）至响应校验消费完成；请求超时沿用 10 秒，停止发起后最多收尾 10 秒，窗口内和收尾完成分别统计。尚未收到确认，不将它标记为既定验收口径。

已接线：为预热和正式窗口分配不重叠 ProbeID；每会话校验该 ProbeID 的 Notify 数量及先于 Pong 的顺序，校验 ServerTime 和请求关联；不把相同 ProbeID 的两条合法通知误判为重复。额外通知没有子序号，只能结合 SID 序号、预期数量和顺序验证，不能宣称可区分任意同载荷替换。沿用固定计划分母、稳定流量中不自动重登及发送后不重投。首轮仅有限多会话功能验收，构建标签与开关必须写入结果；不外推普通包或万连性能。


### T3-C 实施结果（2026-12-01）

复用 Due Client/session、txbench 与 `alternate`，CLI 新增 `traffic` 有限场景。20 Ping/s 对应 20 Pong＋30 ProbeNotify；全 Ready 后两条预热，再按固定计划发起。P99 起点包含编码/准入/Send；统计截止固定窗口后 10 秒，默认请求超时 10 秒，收尾完成保留完整延迟。HdrHistogram 按执行预算分片，不保留请求历史。

正式入口两次 4 会话×2 秒均完成 160/160 上行、400/400 下行，响应 P99 1.274／1.191 ms；最后一轮包含固定截止、响应 ProbeID 关联和并行关闭。测试及证据见 [T3-C 验收](../../txbot/docs/acceptance/t3c-20261201.md)。全包回归与相关 race 通过，未修改生产协议或 Due fork。

明确缺口：本轮没有服务端队列丢弃采样或最终邮箱归零查询；没有故障条件下整体关闭期限证明。统计截止与 Due 原生网络排空是两段，关闭耗时单列，不能声称故障进程在窗口后 10 秒必退出。后续先评审 T3-D 的运行身份、统一窗口、结果合并及取证，再进入发生器校准；不自动跑规模压测或 KCP。

### T3-D 前置：压测职责隔离（2026-12-01）

已确认：txbot 是通用机器人客户端工程，压测只是其中一种运行方式。“压测子服务”指可由命令参数启动的独立操作系统进程，不加入后端集群。本批不创建服务注册、通用子服务容器或 NATS 控制面。

本批顺序与验收：

1. 将登录、选角与会话建立提取到 `modules/player`，普通场景和压测共用；共享模块不依赖运行计划、统计或压测参数。
2. 将计划、账本、直方图和运行装配收敛到 `internal/bench`；独立 `cmd/txbench` 启动。普通 `cmd/txbot` 保留 lobby/replay，删除其 traffic 参数和报告依赖，不保留兼容入口。
3. 迁移现有有限流量验收至新命令，保留原分母、阈值、顺序、SID/Ack、不重投和关闭断言。复验普通接入及有限 4 会话场景，不开展容量压测。
4. 完成全包及相关 race 回归，核对普通命令和客户端模块依赖树不含 bench 或直方图实现，更新导航和实际证据。

后置：T3-D1 运行清单、全局分片身份、可合并直方图、离线汇总；T3-D2 统一窗口、多进程编排与取证。KCP、集群任务控制及规模压测均不在本批范围。


T3-D 当时的组织边界：普通机器人与压测进程共享 `modules/player`、Due Client 和 session；`internal/bench` 独占计划、统计、直方图和发流编排，普通命令不加载这些依赖。`txbench run` 只表示独立操作系统进程，不是后端 Node，不建设通用服务容器。多个进程可由外部脚本组合启动；全局分片、统一窗口和结果合并仍属后续 T3-D1/D2，不因入口拆分而宣称已具备。

本批已完成：共享玩家接入模块、新 `txbench run` 入口、压测私有包迁移、普通入口参数收敛和验收脚本切换。全包与相关 race 回归通过；普通入口依赖树不含 bench/traffic/HdrHistogram。正式有限验收覆盖新旧账号、原 SID 回放，以及独立 txbench 的 160/160 上行、400/400 下行、响应 P99 1.297 ms；三个服务均正常退出。构建边界与缺口见 [职责隔离验收](../../txbot/docs/acceptance/bench-isolation-20261201.md)。未实施 T3-D1/D2，也未开展容量压测。

### T3-D1 实施结果（2026-12-01）

在独立 `internal/bench/runfile` 完成运行清单、分片身份、清单摘要和离线汇总，`txbench summarize` 可读本地文件。压测直方图使用 HdrHistogram 原生桶导出/合并；总 P99 不平均分片 P99，各分片原阈值仍保留。缺失、重复、混跑、坏数据和异常退出均不能通过，完整分母由清单提供。普通机器人核心不引用新增模块。

全包及相关 race 回归通过，包含拆分等价、慢分片、缺失、取消和坏数据反例；没有启动游戏服务或发流。结果只标记客户端验收，不冒充服务端零丢弃或邮箱清零。契约与实际结果见 [T3-D1](../../txbot/docs/acceptance/t3d1-20261201.md)。

D2 尚未实施：`run` 不读取 Manifest，也尚不输出全局分片身份；已有单进程结果不能直接导入新汇总。下一批才接账号区间、统一窗口、分片结果落盘、看门狗和有限多进程验收，不自动开展容量压测或 KCP。


### T3-D2 同机接线结果（2026-12-01）

完成 Manifest 模式实际运行：全局账号区间与相位、固定未来窗口、Ready/Release 文件屏障、实际客户端包摘要校验、分片结果原子落盘。清单纳入 LoginURL/ServerID，禁止 CLI 覆盖负载与接入身份。接入前失败或取消仍保留完整计划；迟到准备/放行不顺延窗口。

一次性本机编排按清单启动独立 txbench，观察实际退出码写入副本后汇总，超时统一终止/强杀，保留失败证据。未注册集群节点、未新建常驻调度或修改普通机器人核心、服务端、Due fork。

两轮正式有限验收均为两进程共 4 会话、20/50、2 秒，完成 160/160 上行和 400/400 下行；最终分片 P99 1.089/1.255 ms，合并 1.150 ms。全包、相关 race、取消/原子文件和进程强杀回归通过，后置检查已收口。证据见 [D2](../../txbot/docs/acceptance/t3d2-20261201.md)。

当前剩余边界：本次为 same-host，跨机文件分发、启动、校时及系统资源取证未验；服务端零丢弃及邮箱最终归零仍需专项证据。当前先完成 Mac 本地有限冒烟，稳定后再评审目标环境编排与 T3-E 发生器校准预算，不据有限样本直接进入万连或 KCP。


### 后置评审：目标环境与 T3-E 校准准备（2026-12-01）

本节为评审方案，不授权租机、部署或运行容量负载。当前没有确认可用的目标机器，历史地址不能当作本轮资源。只更新文档，未修改运行代码或执行测试。

跨机准备、独立监管、统一窗口和在线取证现由 [txe2e](../../txe2e/bench/README.md) 负责。控制端丢失 SSH 时保留宿主的独立回收期限。系统工具采集、校时、逐 Gate 指标和异常退出单独取证。缺失数据不能当作零。

#### T3-E 首轮建议预算（待确认运行环境）

服务端与发生器宿主分开，依赖服务不与发生器争用同一执行预算。先固定服务端部署与 P 值，不同时调整服务端和发生器。当前不建议仅为评审立即新增实例；物理机数量与规格待目标资源清单确认，不能从 4 会话样本推算。

先以总计 2000 会话、20/50、180 秒为候选校准窗口，沿用每会话 8 在途与 10 秒请求超时。上行计划 7,200,000、下行计划 18,000,000，原完成率 ≥99.99%、各分片及总体 P99 <60ms、零丢弃与顺序要求保持。

单变量候选：同一发生器宿主 A 为 1×P4、B 为 2×P2，各自总会话数和业务包相同。总 P 数相同不等于 CPU 配额相同，须保留实际 CPU 可用范围和用核证据。比较未发、调度迟到、Send 返回等待、响应长尾及单位完成量 CPU 成本；不把增加进程后性能提高直接归因 Due 或网络。

首次分摊对照只提供方向，不能仅凭一对波动结果宣称发生器已有余量。若两组都达标，再看资源余量；若差异明显且影响结论，另行决定是否反序复验或扩大机器分摊，不自动追加矩阵测试。跨机有限联通与取证完整性应在正式校准前通过。

以上窗口与 P 预算是建议，不是已经运行的结果。通过评审后先实施工具准备；目标机器、资源预算和正式发流需明确后才执行。KCP、Bot Node 入群和 L1 万连验收继续后置。


### 当前步骤：Mac 本地有限冒烟（2026-12-01）

用户确认先本地验证稳定性，再租云服务器做正式容量测试。采用 20 会话、20/50、30 秒，先单 txbench，通过后再同总会话数双进程。不修改 RPC，不降低原阈值，不补发漏槽。

本轮只参数化本地验收编排的会话数、时长和分片数，保留默认 4 会话／2 秒／2 分片。实际单进程结果：上行 11,985/12,000，下行 29,967/30,000，响应 P99 1.045 ms；15 个 missed_slot 导致未通过。已发送请求全部成功，无客户端满拒或校验错误。客户端验收失败退出 1，三个服务退出 0，依赖回收完成。

双进程组未执行。下一步先评审少量客户端槽位取证，区分漏槽发生位置与等待来源，不根据本轮结果修改 RPC 或断言 CPU 根因。服务端零丢弃、活动 SID 最终 Ack 裁剪、短断回放不是本轮新增证明。详情与构建摘要见 [本地冒烟证据](../../txbot/docs/acceptance/mac-smoke-20261201.md)。


### 本地漏槽定向诊断（2026-12-01）

只用临时 Go overlay 取证，正式源码和服务端未变。一次同负载单进程运行完成 12,000/12,000 上行和 30,000/30,000 下行，响应 P99 0.806 ms，无漏槽，所有进程退出 0。未运行双进程，也不覆盖首轮失败。

trace 观察到约 37 ms 的客户端定时唤醒迟到，发生在 Submit 之前；支持本机唤醒/调度波动的候选方向，未能还原原轮 15 次漏槽，不能声称已找到 CPU 或 RPC 根因。没有实施性能修复。保留原阈值与不重投语义，不连续刷轮次；下一次若需继续诊断，应携带相同临时取证并以实际漏槽为分析对象。详见[诊断记录](../../txbot/docs/acceptance/mac-slot-diagnostic-20261201.md)。


### 累计追赶与双指标实施结果（2026-12-01）

已移除会话精确错峰及窗口内跳过旧槽位，改为按原计划顺序追赶，每轮 16 条、无工作/在途满时粗周期等待。在途满恢复未接纳请求的计划游标，不重复网络发送。实际 Due Push 调用量及逐请求预期下行独立记账；欠发不再直接使已发请求完成率失败，目标负载仍独立标记。分片及汇总结果升级 v2，历史结果不混用。

回归结果见 [txbot 双指标契约](../../txbot/docs/acceptance/catchup-metrics-20261201.md)。本批不新增流量验收；先前 15 次漏槽和诊断轮属于旧算法证据，不能当作本批收益或稳定性证明。


### 累计追赶版本本地正式入口冒烟（2026-12-01）

单 txbench、20 会话、20/50、30 秒，运行一次通过。供给 12,000/12,000，上行完成 12,000/12,000，下行完成 30,000/30,000；响应 P99 6.491 ms、原计划到响应 P99 8.035 ms。计划到提交最大 68.479 ms，超过一个周期但没有永久欠发；CapacityWaits=0，客户端校验错误为 0。全部请求在正式窗口内完成，服务及客户端均退出 0，依赖回收完成。

服务端与先前包一致，客户端为新累计追赶构建，没有临时 overlay。本轮不修改生产链路、不追加双进程、云测或压测。下一步是同总量两个 txbench 分片的功能验证，不当作等 CPU 预算性能 A/B。完整边界见[本地验收](../../txbot/docs/acceptance/catchup-smoke-20261201.md)。


### 累计追赶版本双进程本地验收（2026-12-01）

复用与单进程相同的客户端和服务端包，两个 txbench 各 10 会话、总量 20 会话、20/50、30 秒，运行一次通过。每分片完成 6,000 上行和 15,000 下行，供给率与已发上下行完成率均为 100%。分片响应 P99 8.495/8.295 ms，合并 8.447 ms；计划到响应 P99 10.543 ms。欠发、在途满等待、未知分片及客户端校验错误均为 0。全部正式窗口内完成，各进程退出 0，依赖回收完成。

本地单/双进程功能和汇总已通过，不作为等 CPU 预算性能 A/B。下一步只读核对云端编排、校时与实际资源取证缺口，再确定租赁拓扑及校准预算；不追加 Mac 规模负载或调整 RPC。证据见[双进程验收](../../txbot/docs/acceptance/catchup-sharded-smoke-20261201.md)。


### T3-D 跨机工具准备（2026-12-01）

范围：复用 txbench 清单、Ready/Release、v2 分片结果与 summarize；新增 Linux 制包、离线部署配置、SSH 上传与全局放行、远端独立监管及系统工具取证。该轮工具按原构建验收，当前执行入口见 [txe2e](../../txe2e/bench/README.md)。

四机建议：8核16GiB，bot P4、Gate P6＋Login P1、Game P6、独立依赖。部署配置在副本中明确私网端点、验收专用 Login IP 限流和独立数据空间。准备期限180秒，运行前冻结，不因接入慢顺延。所有实际结果保留供给率、已发完成率及原P99门槛；宿主回收和证据完整性单独判定。

远端监管不依赖 SSH 持续连接，先停业务后停依赖；未确认业务退出时依赖留至较长本地期限。只使用 pidstat/sar/vmstat/chronyc/docker stats 与既有 metrics 原文，不自研采集平台。最终 Ack 与服务端指标调用映射按下文专节完成工具接线，不把周期采样当作专项成功证明。

本批完成的离线证据、限制与后续部署清单见 [云端工具回归](../../txbot/docs/acceptance/cloud-tools-20261201.md)及[部署清单](../../txe2e/bench/README.md)。未租机、未启动业务负载或云测。实际 SSH 失联、Linux 系统采集及依赖启停必须在目标机器有限联通阶段验证。


### T3-D 最终 Ack 与已发消息零丢失取证（2026-12-01）

已在工具层补齐关闭前取证屏障：全部 Ready 后采 Gate 基线；已发请求结算、累计 Ack 显式提交后保持连接，待活动 SID 数保持不变、积压条数和字节归零，且邮箱接纳增量与已发请求预期下行严格闭合，才发放关闭许可。供给率与已发完成率分离，不减少计划分母，也不因取证延长请求完成期限。

只使用当前正式邮箱调用方指标；旧 Agent/自研 RPC 队列恒零指标不参与判定。零丢失限定本轮 Ping/Notify→Pong 已发请求和邮箱路径，缺指标或请求不闭合记为未证实，不推断为零或直接断言丢在某个 Node。无需修改 Due fork、生产协议或消息热路径。

针对性工具、取消/race 与真实邮箱 Ack 指标回归及适用边界见[取证记录](../../txbot/docs/acceptance/server-evidence-20261201.md)。前一批“最终 Ack 尚无取证接线”的缺口已由本批工具补齐；仍未执行云端取证，不将本地回归写成跨机成功。


### T3-D Linux 验收包重新交付（2026-12-01）

已重新生成包含关闭前 Ack 取证屏障的 Linux/amd64 包；两份归档的逐文件摘要、离线跨机配置与控制端摘要已核对。工具10项回归通过；未执行远端run、未压测。租赁清单固定为四台8核16GiB TencentOS4 x86_64，bot P4、Gate P6＋Login P1、Game P6、独立依赖，先有限联通再校准。连接数沿用当前模板5，不引用历史双连接基线。实际包身份与未验证边界见[交付核对](../../txbot/docs/acceptance/linux-ack-package-20261201.md)。


## 云端测试结束与未完成边界（2026-12-03）

用户确认按量计费实例因欠费进入待回收状态，本阶段测试结束，不再等待SSH恢复。本次仅更新文档，不追加测试、云测或提交。实例状态来自用户，未作云控制台核验。

| 工作项 | 实际状态与证据 |
|---|---|
| 普通包分档容量与资源取证 | 已实测，保留各轮构建/阈值与通过或失败结果；双Gate的6000会话20/50、8000会话20/20各有180秒通过点，非单Gate或生产容量承诺。见[完整报告](../../txbot/docs/acceptance/cloud-final-report-20261202.md) |
| 7000会话20/50 Gate内部往返 | 已实测：2520万上行、6300万下行闭合，Ack后积压清零；全量客户端P99 183.167ms仍未通过，内部抽样P99 56.389ms不替代客户端判定。见[测量报告](../../txbot/docs/acceptance/cloud-gate-rtt-20261202.md) |
| 前30秒同负载细分复验 | 仅完成临时overlay、本地针对性回归、Linux构建与离线配对验证；未上传、未云端发流。见[未执行记录](../../txbot/docs/acceptance/cloud-tail-phases-20261203.md) |

结论：内部与边界外均有长尾，不能确认瓶颈只在txbot或已排除集群内部。前30秒内部抽样P99 324.289ms，后150秒40.539ms；抽样区间不含Gate前置接收、SID邮箱及WS发送，差额不是纯客户端成本，也不能相减两个P99归因。没有证据确认Due实现缺陷，不因本轮结论扩大fork或上调容量。

未完成项保留为未来立项输入，不是待自动执行队列：

1. 同负载下前30秒长尾的可重复性，以及发生器追发与响应长尾的关联。
2. Gate邮箱、pump调度与socket提交等待的实际贡献；仍需与集群内部及客户端处理区分。
3. 新增低扰动接点在云端的有效性与观测开销，不能以本地通过替代。
4. 精确性能上限、长期稳态、登录400～500次/秒及KCP等未验收目标，保持原缺口。

保留原始报告、结构化结果、构建身份与本地归档；历史实测和本地准备目录分开，不删改失败结果，不生成虚构的本轮云测数据。未来若恢复，先重新确认资源、目标与验收口径，不复用旧实例地址直接执行。


## T2 D3-A 原构建交付与边界（2026-12-03）

- 由 txbot `modules/player` 暴露 EnterBattle/ProbeBattle/BattleInput/DisconnectBattle/LeaveBattle，stdio 和 scenarios/battle 复用；Runtime 共享 WS/KCP Due Client。普通大厅 session 与 SID/Ack 未改，txbench 只机械调整 Networks 参数，不接入战斗调度。
- `modules/battle` 单个同步操作在途、无后台发送队列；两种会话共用 transport 原生收发和资源包装。当前没有可共同抽出的异步调度状态机，不新增通用 exchange 层或复制大厅 SID 逻辑。
- Actor 接口新增 PVP_Probe；接收边界与房间队列完成边界记录相对单调 epoch 的微秒时间，返回时间轴/帧间隔/已封帧/未来窗口/终局帧。同源生成 Go/TS 产物，不改变注解或生成器。
- 选帧严格使用下一截止帧；扣除服务端探测停留时间、平滑 RTT/抖动/偏移，Q=10ms、M=2ms。2秒内校准有效，调用者主动探测刷新；异常样本不污染已有校准；校准过期后，时间轴一致且满足绝对时限的新样本可以重新建立 RTT 基线。超未来窗或终局帧明确失败，不改帧重投。新连接强制重校准；InputSeq 重置，存活玩家对象的 CommandID 跨房间也不复用。
- 证据：[D3-A 本地回归](acceptance/t2-d3a-battle-20261203.md)。范围含正式 Login/Gate/Game/Pvp 及 txbot 场景/控制接口；不含弱网、网络对称性证明、性能预算或云测。s3 后编码/返回/发送等待仍包含在扣除后 RTT 估计中。
- D3-A 当批尚未接入 D3-B：连续收到 V、已执行 E、恢复边界 H 与有界追帧；当前 Resume 不能称为战斗状态恢复完成。本批不增加战斗 SID、FIN 或 ACK 协议，不扩大 Due fork，提交推送由用户操作。

## T2 D3-B 原构建交付与边界（2026-12-03）

服务端复用房间队列、共享256帧历史、当前连接登记；恢复时原子固定H，显式Catchup每批最多32帧，Progress确认V/E并控制战斗输入准入。Join从0帧恢复，Resume只使用当前保留状态的同房间时间轴和E；错误或过期历史不会替换健康连接。

txbot的battle核心统一合并历史与实时帧，有界保留至消费者确认E；Read/Catchup/Confirm由player API、stdio和有限场景共用，不由收包回调假定战斗执行成功。取消、断连和上报超时保留已经执行的E，旧代次确认不能污染新连接。大厅SID/Ack不变。

[本批有效证据](acceptance/t2-d3b-recovery-20261203.md)记录D3-B实际命令和构建。后续E的普通源码构建、场景与stdin驱动、两玩家各自房间和两宿主验证已完成，结果独立见[E证据](acceptance/t2-e-formal-20261203.md)，不将D3-A/B旧运行结果计作E新结果。未连接云端、未压测。

## T2-E 原构建验收范围（2026-12-03）

T2-E 原构建已完成有限场景与stdin正式入口的本地增强验收，见[本轮证据](acceptance/t2-e-formal-20261203.md)。两玩家各自单成员房间、同机两个Pvp进程A→B交接、原SID回放与Ack、原60秒截止、旧房间拒绝均有实际结果。此处以当前正式业务准入为边界，不扩展多人组队协议，也不宣称跨物理机或同房间多人战斗通过。生产核心、协议、Due fork未改；后续玩法/弱网/容量工作需另定范围，不自动开启压测。
