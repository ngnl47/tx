# 独立 txe2e 实施与验收计划

<a id="bench"></a>
## P1～P4 旁路压测

2026-12-12 · P1～P3 已完成代码迁移与离线回归，独立于 26 项系统验收。[制品与执行说明](../../txe2e/bench/README.md)列出两种模式的命令。[P4 本机四轮](../../txe2e/bench/README.md#p4-local)已通过，跨机实测待安排。

| 批次 | 职责与交付 | 验收边界 |
| --- | --- | --- |
| P1 | txgame 单独交付诊断 test 归档与 clusterctl，普通验收继续拒绝诊断包。txbot 单独交付 txbench。txe2e 通过公开入口组合平台、修订、归档和程序摘要 | 运行目录无需源码，普通和诊断制品不可混用。20/20 只返回 Pong，20/50 需显式启用诊断构建和交替通知 |
| P2 | txe2e 显式编排 managed 与 external，复用 Go 发生器、预热、统一窗口、分片结果和离线汇总。托管集群支持本机及 Linux 跨机，外部集群由账号登录接入 | external 只接受一个 Login 地址，Gate 由 Login 指派。无需服务包，不探测或控制宿主，不接管 IDE 资源。多 Login 和登录吞吐专项后置 |
| P3 | 同批迁移本机及跨机编排、远端监管与取证断言，退役 txbot 的旧脚本和跨工程打包 | 含缺片、损坏分片、清理异常的失败轮次也保留健康分片和完整分母。保留原构建报告，不把离线检查算作实测 |
| P4 | 验证外部单进程、IDE 采样协作、本机托管集群和跨机部署 | 本机已验证命令行独立启动、GoLand 导入快照、托管单 Gate 与双 Gate。IDE 直接启动采样和 Linux 跨机运行未验证 |

托管流程为准备制品 → 启动集群 → 全片 Ready → 逐 Gate 基线 → 统一放行 → 保持连接提交最终 Ack → 核对邮箱裁剪 → 允许关闭 → 回收与汇总。外部模式只管理本轮发生器，服务端身份与未采集指标标为未知，不产生托管容量结论。

完整供给与已发完成分别判定，保留上下行完成率至少 99.99% 和不重投语义。现有工具及历史轮次的响应 P99 门槛为小于 60 ms。后续按[大厅压测目标](client-protocol-txbot-plan.md#lobby-capacity)同步计划、分片和汇总判定，再执行新一轮容量验收。

托管取证还要求已发与实收严格闭合，在线会话保持且 SID 目录规模符合预期，最终 Ack 后回放计费归零，发布增量符合预期，发布失败及回收为零。各次抓取先检查[邮箱和预算来源](api-reference.md#消息链路指标)，缺项、重复或来源不可用均拒绝取证。新一轮需使用开启预算且带两项来源标记的 Gate 制品。

### S3-C 编排与取证收口

2026-12-13，[离线回归及复核结果](../../txe2e/bench/README.md#s3-c)覆盖错片隔离、完整分母、逐 Gate 发布与实收、关闭前后分片计数、远端受控停止和退出证据缺失。沿用 P4 原构建记录。新托管轮需重新交付 txbench 和 clusterctl，按新契约验证本机及跨机链路。大规模运行另行安排。[生产可观测性](IMPLEMENTATION_PLAN.md#observability)独立推进，保留逐轮直接取证。

[M6 观测开销对照](observability-overhead-plan.md)已接入[本机 managed](../../txe2e/bench/README.md#observation)。组别、窗口资源、Trace 接收及九轮离线比较另列，原有托管判定和历史证据保持不变。[三组有限接线](../../txe2e/bench/README.md#m6b-wiring)各 20 会话、30 秒通过。[M6-B 正式九轮](../../txe2e/bench/README.md#m6b-formal)和 [M6-F 前置抽样复验](../../txe2e/bench/README.md#m6f-formal)均为每轮 100 会话、120 秒，托管与观测取证通过，逐轮离线复算一致。C 组分配从旧制品三次越界降至新制品三次均在预算内。两批 CPU 和实发响应 P99 均受基线波动影响。[本机阶段收口](observability-overhead-plan.md#m6-close)，取消 M6-H，增量预算随云端容量测试另验。

### P1～P3 离线结果

- 在当前未提交工作区交付 darwin/amd64 发生器、同平台托管制品及 linux/amd64 托管制品。核对归档与实际程序摘要。Linux 单 Gate 20/20、双 Gate 20/50 分别核对 25、35 个部署文件，以及各自的包内文件、唯一 Login 和分片命令。仅准备部署目录，未分配正式窗口。
- txgame 命令测试 23 项通过。txbot 的 txbench、internal/bench 及 scenarios/traffic 共 6 个包通过普通和 race 回归。txe2e 离线 89 项和 19 个子测试通过，排除 26 项系统用例。[本机断言](../../txe2e/tests/test_bench.py)与[跨机断言](../../txe2e/tests/test_bench_remote.py)使用替身，含结算与汇总不一致、缺少就绪实例退出记录、取证超时和强杀等反例。
- 另在空目录用本机实际交付的 `txbench summarize` 核对两种模式的全缺片反例。3 会话 × 20 条/秒 × 5 秒，计划和未知上行均为 300，退出码均为 1。Due 提示缺少 `./etc`，标准输出仍为完整汇总 JSON。
- P1～P3 仅做离线回归，未启动服务、Docker、SSH 或发流。[原云端构建结果](../../txbot/docs/acceptance/cloud-final-report-20261202.md)只适用于原构建。

### P4 本机结果

复用 P3 的 darwin/amd64 制品，四轮各 20 会话，供给与已发完成均达标。[逐轮证据](../../txe2e/evidence/p4-local-darwin-amd64.json)单列编排、制品和原始记录摘要。

- external 只传一个 Login，按签票结果接入 Gate。普通 debug 与诊断 test 单进程在发生器退出后均保持原 PID、注册身份及监听。诊断轮窗口内采集 CPU 和堆快照，已用 pprof 解析并在 GoLand 打开。环境持有者独立采集的资料不计入发生器的服务端取证。
- managed 单 Gate 20/20 和双 Gate 20/50 均通过。最终 Ack 后保持在线，邮箱发布增量分别为 4,000 和 30,000，逐 Gate 积压清零。退出后核对本轮进程与容器无残留。
- 本批未直接从 IDE 启动采样，未用 SSH 验证跨机监管、校时或资源回收。本机短窗口不推断容量。

## E0 系统验收起点

2026-12-06 · E0 契约。txe2e 由用户独立建仓，以 pytest 编排系统用例。首批证明测试工程师只拿到指定构建的制品，就能复现一次战斗重连、一次 Gate node 重启。E1 已交付本机普通制品，E2 已完成两套拓扑的无源码启停与登录验收；E3 已用原制品通过两项 pytest 用例，E4 已完成两项定向入口交接及重复编排退役。

<a id="e5-e6"></a>
## E5～E6 玩家端统一

2026-12-12，E6 完成代码切换和离线回归。[txbot 控制层](../../txbot/internal/control) 补齐按代次的控制帧计数、断开来源和异步提交。[玩家驱动](../../txe2e/tools/player.py) 复用普通 stdio，pytest 持有时序、故障和验收断言。txclient 保留独立的前端与诊断专项。txbot 控制层、玩家、会话、应用和流量模块普通及 race 通过。三组制品摘要与离线结果见 [E6 记录](../../txe2e/README.md#e6)。本机 Docker 复用 E6 普通制品，[双 Gate 回放与容量预算](../../txe2e/evidence/e6-gate-darwin-amd64.json)3 项通过，耗时 28.77 秒。[账号与归属](../../txe2e/evidence/e6-account-darwin-amd64.json)3 项通过，耗时 20.98 秒。[Game/Pvp 合进程](../../txe2e/evidence/e6-combined-darwin-amd64.json)两种顺序通过，[Room 生命周期与实例替换](../../txe2e/evidence/e6-room-darwin-amd64.json)两项通过。原制品累计 10/25 项，其余 15 项系统用例未用 E6 制品复验。新增的[大厅主动离开补验](../../txe2e/README.md#大厅主动离开补验)使用新普通服务包，单列结果。

- [发布与回滚](../../txe2e/tests/test_config_rollout.py)核对账号、角色、各次奖励与完整背包。[合服](../../txe2e/tests/test_merge_continuity.py)核对同一连接跨生效点、分榜与合榜、写回及重启只读恢复。
- [账号](../../txe2e/tests/test_account_creation.py)核对真实建选角次数、跨 Game 投影、借号和顶回。[竞争](../../txe2e/tests/test_ownership.py)联合客户端控制帧与服务端接管证据。
- [双 Gate](../../txe2e/tests/test_dual_gate.py)核对原始回放、Ack、容量与预算。暂停时异步提交，回包留在客户端，检查 Gate 积压与离线会话回收后再消费。合进程和房间专项复用 [大厅操作](../../txe2e/tools/lobby.py)。

2026-12-12，E5-D 已将分步账号操作、单向上行、观测与暂停消费接入 [txbot stdio](../../txbot/README.md#e5-d-分步操作与分批读取)。internal/control、internal/app、modules/player、modules/session、scenarios/traffic 普通及 race 回归通过。本机 HTTP/WS 回环经 Due Client 核对账号拒选后改选、单向错误关联、暂停与累计确认、跨页原帧逐字节重组、票据隔离和同名句柄旧游标拒绝。另验证同玩家顺序、多玩家并行、取消、输出上限和关闭排水。每页最多 32 帧及 32 KiB 原始数据。该批只验证玩家接口。

2026-12-12，E5-C 已交付 [按玩家开启的大厅协议观测](../../txbot/README.md#e5-c-大厅协议观测与暂停消费)。session、player、internal/app、internal/control 和 scenarios/traffic 普通及 race 回归通过。会话替身验证原始帧独立持有、消费暂停与有序恢复、断开换代、恢复 Ack 与无业务重投、数量和字节上限、消费及发送失败；双玩家验证观测隔离。普通和压测路径默认关闭。E6 已在真实 Gate 分别核对客户端收帧、消费、发送累计 Ack 和服务端邮箱裁剪。暂停时异步提交一次，收到通知与响应后 Ack 仍为 6，恢复消费后 Ack 到 8，Gate 积压条数、字节和记账字节归零。

2026-12-12，E5-B 已交付 [大厅单向操作](../../txbot/README.md#e5-b-大厅单向操作)。session、player、internal/app、internal/control 和 scenarios/traffic 普通及 race 回归通过。会话替身验证 FightRoom_Act 和 PVP_Act 各发送一次、独立错误早到及迟到、重复下行去重和模拟状态增量。真实 Due Client 在本机 WS 回环验证 PVP_Act 请求序号。[E6 普通制品实测](../../txe2e/evidence/e6-room-darwin-amd64.json)已核对每次发送尝试、独立错误与后续房间广播。错房请求 9 收到同序号错误，下一次广播仍为 1 次操作，合法请求 10 后才增至 2 次。

2026-12-12，E5-A 已交付 [txbot 分步账号 Go API](../../txbot/README.md#e5-a-分步账号操作)。player、session、internal/app 和 internal/control 普通及 race 回归通过，取票与服务器列表由 player 测试覆盖。txbot 全包编译通过。E5-A 使用本机测试替身与回环连接。E6 已用普通制品补验账号创建、跨 Game 归属、跨 Gate 借号及玩家顶回。

txgame 交付服务、环境操作与服务端证据。txbot 管玩家、票据、连接和客户端事实。txe2e 选择拓扑、时机和故障，关联两端证据并断言。通用协议与操作优先复用现有能力，测试步骤仅在 pytest 维护。

| 批次 | 实施与验收边界 |
| --- | --- |
| E5-A | 分步取票、指定 Login 与服务器、使用已有票据连接、建角、选角、明确账号错误及在线和离线 Logout。便利登录复用相同步骤。核对拒选后原连接可继续选角，断开、登出确认和本地释放各自独立。 |
| E5-B | 支持无关联响应的单向上行及独立错误事件。两条房间操作路径各发送一次，业务成功由后续状态确认。 |
| E5-C | 按玩家显式开启有界观测与暂停消费。区分收帧、消费、Ack 发送和 Gate 裁剪，保存回放所需的独立原始字节，换代释放未消费帧。普通及压测路径默认关闭。 |
| E5-D | 将玩家能力接入 stdio，验证同玩家顺序、多玩家并行、取消、输出边界和关闭排水。E5 各批使用离线普通及 race 回归。 |
| E6 | 统一替换 Bag 领奖、合服玩家、账号及归属竞争、双 Gate 观察器。核对奖励与完整背包、跨服生效点和重启读回、借号顶回、原始回放及不重投、容量预算和房间生命周期。制备和运行移除 txclient、Node、esbuild 依赖，定向集群验收按新制品单独取证。 |

归属竞争两端各发一次选角。明确拒绝须核对实际拒绝帧。准备期间的非主动断链须同时证明无 Ready 或拒绝帧、同一旧 SID/CID 已撤销、新 SID 接纳并由新端收到 Ready，保留唯一归属和单次激活。Due Client 不提供精确 WS 关闭码，取消对 1006 数值的依赖。原构建记录独立保留。

## 三方交付

| 维护方 | 交付内容 | 消费者与边界 |
| --- | --- | --- |
| txgame | 同一份普通 test 服务归档，含 server、启动脚本、配置与发布资源、package.json。另交付 txgame 环境工具（`clusterctl`），由 txe2e 提供实例声明，工具管理隔离依赖镜像和就绪检查。两件制品分别计算摘要 | txgame 环境工具从指定归档解出工作副本，按拓扑启动节点。战斗拓扑显式启用安全 KCP，在运行目录生成或装配测试密钥，向客户端交付可信公钥。普通 test 配置默认关闭 KCP，两种拓扑复用同一服务包。见[打包入口](../../txgame/cmd/package.py)和[普通配置](../../txgame/server/assets/test/app.yml) |
| txbot | 与运行平台匹配的普通 txbot 可执行文件，入口为 cmd/txbot 的 stdio 模式 | pytest 驱动玩家；人工可对同一个二进制输入相同指令。玩家进程只获得 Login 地址、测试账号及需要的 KCP 公钥。见[玩家控制契约](../../txbot/README.md#t2-b-stdinstdout-控制) |
| txe2e | 带版本的 pytest 用例、依赖清单、拓扑选择和输入制品清单；每轮生成结果与日志索引 | 测试工程师维护步骤、故障时机、断言及证据。运行机准备匹配的平台、Python/pytest 和可用的容器运行环境及声明的依赖镜像 |

手工交付时由生产工程的打包入口把产物交到指定目录。当前普通包入口为 `python3 cmd/package.py program --env test --output <目录>`（txgame 根目录）；E1 的定向入口为 txgame 的 `cmd/package-test.sh` 和 txbot 的 `tools/package-player.sh`，txgame 环境工具由 E2 交付。后续 CI 可以按同一清单交付。pytest 消费已选定的文件，运行时无需旁边检出 txgame、txbot，无需 Go、生成器或临时编译测试二进制。

当前 txe2e 布局如下：

```text
pyproject.toml                 pytest 配置
requirements-test.txt          pytest 依赖版本
manifests/                     选定的制品组合、适用平台与拓扑
conftest.py                    环境与玩家的创建、取证、清理
tests/test_battle_resume.py    战斗短断与恢复
tests/test_gate_restart.py     大厅接入节点重启
tools/                         制品准备、离线核对和 E2 环境工具回归
artifacts/<制品目录>/          本机接收的归档、环境工具、玩家程序
runs/<运行号>/                 本轮环境、日志、断言结果和退出记录
```

Git 维护用例与清单，制品缓存和运行目录独立保存。每份输入登记生产工程、提交号、平台、相对路径、SHA-256；服务包同时核对包内 server 摘要和普通构建标识。结果记录 txe2e 版本、实际摘要、拓扑、用例、运行号和依赖版本。缺件、摘要或平台不符时在启动前报错。重新打包即记录实得摘要，不能用原报告的摘要填入。

## 公开调用契约

构建机通过 [txgame 验收制品入口](../../txgame/cmd/package-acceptance.py) 按名称请求制品。txgame 维护 Go 源码位置、编译方式和生产清单；txe2e 检查实物摘要并组合玩家、拓扑与独立用例。普通包、Sched 双版本以及合服、配置快照的验收证据按各自清单记录。


```text
人工调试或 pytest ── clusterctl ── Login / Gate / Game [ / Pvp ] 及隔离依赖
人工调试或 pytest ── txbot stdin/stdout ── 大厅 WS / 对局 KCP
pytest 对照环境就绪、节点退出、玩家响应与通知形成用例结果
```

- **启动环境**。使用 `clusterctl up --archive <普通包> --topology-file <实例声明.json> --run-dir <本轮目录>`，前台进程持有本轮资源。lobby 启 Login、Gate、Game；battle 增加 Pvp。按现有编排隔离 Redis、MongoDB、etcd、NATS。环境在依赖可用、所需服务已登记且相应入口可接入后输出一条 JSON 就绪记录，按声明的实例名给出成员身份、实际端点、业务 NID 及已启用 KCP 的公钥位置。节点启动日志走文件；过期目录或残留进程不能满足新一轮就绪条件。
- **操作环境**。沿同一前台进程 stdin 发送带 id 的 `restart(node=gate)` 和 `stop`，stdout 按 id 返回结果。重启只针对本轮指定节点，记录旧进程正常退出、新进程身份、原端点重新就绪，以及其他节点身份。stop、调用方退出或启动部分失败时回收本轮资源；超时、强杀和非零退出写入结果。接入人工已有环境时只消费地址和公钥，离开时释放自己的玩家；gate-restart 必须拥有隔离环境的重启权限。
- **操作玩家**。由测试侧启动 `txbot --run-mode stdio --login <Login地址>`，战斗用例另配可信公钥。stdin 每行一条 JSON，stdout 持续读取，按 id 匹配 result，按 player 区分 event，stderr 单独归档。使用已有 player.*、battle.*；重连、去重、Ack 和帧执行进度沿用玩家核心。环境工具无需认识 SID、帧号或业务协议。详见[战斗操作与取证](../../txbot/README.md#d3-战斗玩家操作)。
- **用例结果**。每步有期限，失败保留最后成功步骤、脱敏的关联指令与事件、相关节点日志及退出结果。pytest 即使断言失败也清理环境；清理异常单独报告并使整轮失败。日志省略房间票、恢复凭据和私钥。

## 首批用例与原构建证据

### battle-resume

1. 通过大厅创建并开启房间，以同一玩家进入安全 KCP，消费并确认若干帧，记下房间、时间轴、连接代次和最后已执行帧 E。断开战斗连接并使大厅保持离线，留出可观测的历史缺口。
2. 使用缓存的房间票直连原 Pvp node。核对同房同时间轴、代次更新、E 保持。首次执行确认前，记录当轮历史响应的末帧及最大连续收帧号 V；要求 V 超过已返回历史的末帧，证明恢复时真实广播已经合入。
3. 从 E+1 开始读取、应用、确认，验证实际执行序列连续且无重复。按已执行帧差与水位新鲜度开放输入，完成选帧后发送操作。此后从实时广播读到目标帧并比对输入序号、指令号、操作码及载荷。发送后若须另拉历史才能观察该输入，此项失败。普通恢复全程共用 15 秒期限。
4. 2026-12-05 原记录使用源码构建的普通 txbot 和四个服务进程，实得 E=2、入场水位 13、历史末帧 34、首次确认前 V=35、输入广播目标帧 37。新用例断言这些量之间的关系，实际帧号逐轮记录。缺 319、超时重查、迟到与重复回包的定向证据来自虚拟时钟夹具；真实 KCP 的单次正常网络结果只证明上述恢复链路。[原构建、摘要及结果](client-protocol-txbot-plan.md#kcp-live-recovery) · [弱网专项](../../txbot/modules/battle/weaknet_test.go)

### gate-restart

1. 通过大厅完成登录、订阅和一次可观察的通知，记录账号对应 RoleID、SID 和 Bag 快照。保持 WS 在线，由 pytest 让 txgame 环境工具正常重启原 Gate node。核对客户端观察到原连接结束、原端点重新就绪，Login node 与 Game node 持续运行。
2. 在任何新登录之前，用旧玩家句柄尝试 Restore，要求精确得到 `session_ended`。超时、网络不可达或先顶号都不能证明旧 SID 失效。释放旧句柄，以同账号新登录，核对既有角色、不同 SID、未再次建角、Bag 快照一致；新 SID 重新订阅后收到 Notify→Pong，并正常关闭。
3. T1-C 及 T2-A 的原编排使用专属测试二进制与文件屏障，玩家先主动断开，再重启 Gate。原结果覆盖旧 SID 拒绝、新登录和数据连续性；“重启使在线连接断开”及“普通 txbot 二进制独立执行”由下文 E3 普通制品验收独立覆盖。Game 存活期间的 Bag 一致只证明角色业务连续性，Ack 本地发送成功也不能证明服务端已裁剪。[T1-C 原构建与结果](../../txbot/docs/acceptance/t1c-20261130.md) · [T2-A 复核](../../txbot/docs/acceptance/t2a-20261203.md)

## 实施批次与完成条件

| 批次 | 交付与完成条件 |
| --- | --- |
| E0 契约（已完成） | 登记三方交付、公开接口、两条用例和原证据。用户已创建 txe2e 仓库。 |
| E1 制品交付（已完成） | 在两个生产工程提供定向交付方式，形成可复核的首份输入清单。在只有制品的工作目录核对平台、摘要、包内资源、普通 txbot 的 stdio 及公钥设置。列实缺的公开观测项，重点核对 WS 断开、登录步骤和通知顺序，避免用日志猜测成功。 |
| E2 环境启动（已完成） | 交付可独立运行的 txgame 环境工具。在无源码目录分别启停 lobby、battle，用同一普通包就绪；人工用普通 txbot 登录。定向验证仅重启原 Gate、部分启动失败可回收、本轮退出无遗留。 |
| E3 首批端到端（已完成） | txe2e 接入 pytest。在无生产工程检出的运行环境，按同一份清单分别执行两个用例，逐项产出上述观察量和退出记录。任何缺失观测明确记为阻塞，不降级断言。 |
| E4 交接与退役（已完成） | Gate 重启已切至 [txe2e 定向入口](../../txe2e/README.md#单独验收-gate-重启)，txbot 已移除专属驱动。普通 lobby、session 测试与 txgame 原生 Gate 断言保留。战斗重连的独有断言已用 E2 原三件制品[定向复验](../../txe2e/evidence/e4-battle-resume-darwin-amd64.json)，txbot 已删除独立快捷入口和完整 battle 内重复的 Python 单人重连段。[完整 battle 本地回归](#e4-完整-battle-本地回归)通过。生产工程的模块测试、弱网夹具、未迁移专项和原构建报告按各自范围保留。 |

首批交付判定以 E3 两条独立 pytest 结果为准。既有 [N3 普通包复验](../../txgame/docs/acceptance/n3-20261128-recheck.md)和 [F6 原构建](acceptance/t2-f6-formal-20261204.md)保留其原包、拓扑与断言；E3 的新结果单独归档。

## E1 本机制品核对（2026-12-06）

[选定清单](../../txe2e/manifests/e1-darwin-amd64.json)记录 darwin/amd64 两份制品、生产仓库及本地 replace 依赖的 HEAD 与工作树状态。用普通包、普通 txbot 和独立核对工具复制到源码树外的临时目录执行，运行时 PATH 仅含系统工具。归档与内层 server 摘要、启动脚本帮助、test 资产引用、初始配置链接与全部业务配置文件摘要均通过。txbot 在无战斗配置和有效 RSA 公钥配置下均从 stdio 返回同 id 的成功退出结果；错误公钥在执行指令前退出。实际 server SHA-256 为 `f16f99909b51769950b8e4a35cbf82e0cda480206bfa42baa6c01bb2679c0e3a`。用例后续需要的登录步骤和原 WS 断开观察缺口见 [txe2e 交付说明](../../txe2e/README.md)。本轮无环境启动、网络握手、场景或容量数据。

## E2 独立环境验收（2026-12-06）

复用 E1 原归档与普通 txbot，只新增 txgame 交付的 Python zipapp。在无源码临时目录用同一组制品运行三项检查。lobby 中普通玩家登录成功，旧 Gate node 正常注销，仅 Gate node 换进程并复用端点，Login node、Game node 保持存活，新玩家再次登录成功。battle 中 Pvp node 已登记并实际持有回环 UDP 监听，玩家带本轮可信公钥配置完成大厅登录，关闭环境工具的 stdin 后全环境回收。故障轮令 OpenSSL 返回 23，验证三个已启动节点及四个容器回收，全程未发布 ready。每轮独立核对 PID 消失及容器 ID 从 Docker 全量列表消失。[实际结果](../../txe2e/evidence/e2-darwin-amd64.json) · [三件制品清单](../../txe2e/manifests/e2-darwin-amd64.json) · [运行与复验方式](../../txe2e/README.md#e2-txgame-环境工具)

本轮在 Gate 重启前先释放测试玩家，未覆盖在线 WS 被重启打断；battle 实测到大厅登录及 Pvp 监听，未执行战斗握手和追帧。两项业务用例继续按 E3 范围验收。

当前命令为 `clusterctl`。改名后的[交付清单](../../txe2e/manifests/clusterctl-darwin-amd64.json)与[本机回归记录](../../txe2e/evidence/clusterctl-darwin-amd64.json)独立归档；上段链接保留 E2 原构建的制品身份。


## E3 独立 pytest 实测（2026-12-06）

在源码树外只部署 txe2e 测试文件、选定清单和 E2 原三件制品，pytest 9.2.0 两项通过，JUnit 总耗时 16.188 秒。两种拓扑独立启停，节点正常退出。首次业务运行因测试把普通场景的 Due 横幅当作 JSON，Gate 用例未通过；修正报告解析后两项均按原断言复验。[实际观测、构建与测试文件摘要](../../txe2e/evidence/e3-darwin-amd64.json) · [复现方式](../../txe2e/README.md#e3-普通制品端到端验收)

- battle-resume 保持大厅离线，战斗连接从第 1 代换到第 2 代，原时间轴与已执行帧 1 保持。一次历史响应最多补至 33，首次确认前连续收帧到 34；已执行 34、服务端水位 35 时操作准入开放，目标帧 37 的实时广播与实际发送的操作一致。本机正常网络结果单独适用。
- gate-restart 在旧玩家在线时仅重启 Gate node。旧玩家 Ping 返回 disconnected，首次重登前原 SID Restore 精确返回 session_ended。首次新登录的普通 lobby 场景报告未执行 CreateRole；公开 Login 列表只含原角色。随后同账号 stdio 登录核对 RoleID、不同 SID（旧 12、新 26）、Bag 快照和重新订阅后 Notify→Pong。SID 26 是此次 stdio 登录的观测值，首次重登由场景报告提供步骤证据。

## E4 完整 battle 本地回归

2026-12-06，从 txbot 运行一次 `python3 -B tests/lobby-local.py --scenario battle`。本次使用工作区源码构建的 server（SHA-256 `3d716055aa1268e235267e08acd50046c6fc97443d473df5157e53edd0356524`）及 txbot（`a3e8b8d29b7a3be6aa1cb56577a888817bf501c7a492e712dc8735ef003140ca`）。普通 battle、两组 battle-pair 和控制进程全部通过，五个服务进程均以 0 退出。

地图 1002 单人准备 2 秒后自动开战，3 秒后结束。其房间 ID 为 400000000004；随后 Pvp A 两个玩家的房间 ID 分别为 400000000005、400000000006。A 排水时两房间均收到终态，A 退出后恢复旧房间被拒。Pvp B 的新房间 400000000007 运行至 60 秒截止，观察终态晚于截止 8 毫秒。大厅 Ping 与累计 Ack 继续可用。以上为本地完整场景的功能结果；普通制品的定向验收沿用 E3 和 E4 已记录的构建。

## 系统编排迁移验收表

[ST11-B/C](../../txe2e/README.md#st11) 单列存储验收，沿用账号拓扑和普通 txbot。两台 Game 交接同一角色，观察原排期到期、Mongo 终态和 Save 结算。有监控部署目录时再查真实进程和共享队列。这项沿用 ST6 的用例标识，独立于下方 2026-12-12 的 26 项统计。

[ST11-E 第 5 项](IMPLEMENTATION_PLAN.md#st11-e-offline)在同一用例补充到期前 Mongo 基线、连续采集失败期间的最后成功时间以及正常发布超窗计数。新增断言已通过离线验证，原构建证据保持不变。

2026-12-12，系统用例迁移收口。按[当前清单及适用构建](../../txe2e/README.md#system-coverage)去重，26 个标识均有通过记录。R2 同一普通归档与 txbot 覆盖 18 项。另 8 项沿用 R1-E、E6 的原构建，包含需双版本制品的 Sched 发布恢复。压测不计入系统验收。

| 范围 | 进度 |
| --- | --- |
| 双 Gate 会话 | [E6 实测](../../txe2e/evidence/e6-gate-darwin-amd64.json)通过两端短断回放和跨 Gate 新登录。各自恢复后仍积压 3 条，对端 Ack 无效，本端消费确认后归零。保留[原构建记录](../../txe2e/evidence/dual-gate-darwin-amd64.json)。 |
| 双 Login 替换与双 Gate 重启 | [普通制品定向验收](../../txe2e/README.md#双-login-与双-gate-实例替换)验证两台 Login 分别停机时的选角和存量会话，以及双 Gate 重启后的拒绝旧 SID、原角色重登与房间操作。[E6 本轮实测](../../txe2e/evidence/e6-room-darwin-amd64.json)在替换 Gate 前主动断开 WS。[R2 单 Gate 在线断链](../../txe2e/README.md#r2-system)确认旧连接同代断开、恢复一次收到 SessionEnded、无 Ready。普通 txbot 取票核对角色列表，重登未重复建角。 |
| 单 SID 容量 | [双 Gate 容量用例](../../txe2e/README.md#单-sid-邮箱容量)已迁移。[实例预算回收](../../txe2e/README.md#gate-实例重放预算)复用同一拓扑。[E6 实测](../../txe2e/evidence/e6-gate-darwin-amd64.json)验证 1024 条或 1 MiB 满额后再发一条才淘汰，实例预算 8 KiB、水位 4 KiB 时回收一条离线会话，健康 SID/CID 保持。 |
| 大厅控制与玩家场景 | [R2 九项记录](../../txe2e/evidence/r2-system-darwin-amd64.json)核对订阅与 Ping 返回顺序、两个玩家的通知隔离及原 SID 回放。普通场景覆盖新老角色、短断、单人战斗及两组双人追帧和冷恢复。 |
| 双 Pvp 宿主 | [R2 复验](../../txe2e/README.md#r2-system)核对准备期自动开战、两个房间排水终局、新宿主独立建房与自然结束，两名玩家的大厅 SID 保持。 |
| 分进程装配与登录分配 | [R2 复验](../../txe2e/README.md#r2-system)及[原五进程装配实测](../../txe2e/evidence/split-services-darwin-amd64.json)覆盖真实成员、NID、Mesh、Route、端点与退出。双玩家房间复用合进程与实例替换用例。双 Gate 五阶段回放与[新账号登录分配](../../txe2e/README.md#新账号登录分配)由 txe2e 验证。 |
| Game/Pvp 合进程与受管数据 | [E6 两种服务顺序](../../txe2e/evidence/e6-combined-darwin-amd64.json)已核对业务 NID、端点、Mesh、Route 及房间操作。正序额外核对两角色 Bag、升级与 Rank，保留 600 秒 Fusion，轮询 608.59 秒后 Mongo 读回一致，停服后再次确认。保留[原构建实测](../../txe2e/evidence/combined-services-darwin-amd64.json)。 |
| Room 生命周期 | [四进程普通包用例](../../txe2e/README.md#room-自然终局与-role-驻留)覆盖跨 SID 操作连续、按地图自然终局、两类 Actor 回收和 Game 先停。[E6 本轮实测](../../txe2e/evidence/e6-room-darwin-amd64.json)验证第 1200 帧自然结束，Game、Pvp、Gate、Login 分别经 txctl 显式排水完成。 |
| 有限 Sched | 普通包双节点由 clusterctl 装配，sched-probe 提供管理调用和只读定位；两目标首次执行及重复登记通过。[实测与制品](../../txe2e/README.md#有限-sched-调度)。A/B 发布恢复保留专属构建。 |
| Game 归属恢复竞争 | [E6 两端各选角一次](../../txe2e/evidence/e6-account-darwin-amd64.json)，一端 Ready，另一端 SessionEnded。两候选仅 Game C 激活一次，独立重登归属不变。仅断链分支本轮未触发，保留[原构建接管实测](../../txe2e/evidence/ownership-takeover-darwin-amd64.json) · [原失败记录](../../txe2e/evidence/ownership-darwin-amd64.json) |
| 跨实例账号 | [建角与账号投影](../../txe2e/README.md#跨-game-建角与账号投影)使用普通制品和本轮两个 Game 的实际 NID。[E6 实测](../../txe2e/evidence/e6-account-darwin-amd64.json)核对 Mongo 投影、Pending 清零、非强制拒绝、强制接管、旧票与旧 SID 失效、短断恢复、顶回及登出。保留[原构建借号记录](../../txe2e/evidence/account-takeover-darwin-amd64.json)。 |

[E6 原构建](../../txe2e/README.md#e6-房间操作与实例替换)正序合进程两间房在玩家离开并登出后各有 59 条用户位置缺失告警。原实现只解绑，房间仍按成员资格发送大厅状态。当时的补验版本在 [Fightrole](../../txgame/docs/runtime.md#可选-pvp-示例) 单独记录大厅暂停，重进成功恢复，短断不改变此状态。房间与 SID/Ack 邮箱离线普通和 race 回归分别通过。[补验清单](../../txe2e/manifests/e6-room-leave-darwin-amd64.json)沿用 E6 的 clusterctl 和 txbot，重新交付普通 test 服务包。[单 Pvp 双玩家同房](../../txe2e/evidence/e6-room-leave-darwin-amd64.json)在本机 Docker 通过。房主在线 Leave 后跨两个 Tick 无新状态，同房重进后恢复操作。短断恢复时原 SID 回放序号 11、12，累计 Ack 从 10 到 12，Gate 积压归零。房主再次 Leave 并登出后，另一名玩家持续收到状态直至第 1200 帧。Pvp 日志未出现房间通知失败或位置缺失。原合进程用例未重跑。以上结果仅代表原构建。

[R2 当前验收](../../txe2e/README.md#r2)通过普通 txbot 各发送一次单向请求，成功由限时查询 `FightRoom_Current` 确认，失败按请求序号核对独立错误。大厅短断回放使用独立业务通知，保留原始字节、消费与 Ack、Gate 裁剪断言。大厅直接 Logout 后用新 SID 确认原对局和操作数，原 KCP 连接继续接收实时帧与终局状态。

现有四个拓扑的调用方已迁至 [txe2e 实例声明](../../txe2e/topologies)，账号专项另见上表。见[声明式入口本机回归](../../txe2e/evidence/instance-topology-darwin-amd64.json)。

### 合服连续性迁移

[五进程接线用例](../../txe2e/README.md#合服制品接线)使用源归档绑定的配置快照、目录管理命令、普通 txbot 和只读存储工具。[R2 实测](../../txe2e/README.md#r2-merge)首轮因误要求 Login 按服 ID 升序返回而失败。改为保留原始顺序、逐端比较排序后的完整 ID 列表，复验通过。

同制品[四阶段验收](../../txe2e/evidence/r2-merge-darwin-amd64.json)通过，两条 WS 原连接跨过生效点，等级 2 → 3 → 5 → 5。保留 600 秒 Fusion 配置，重启前后 Mongo、Redis 和目录读回一致。恢复阶段只查询榜单，不调用可能补榜的升级接口。保留 Redis，未验纯 Mongo 冷加载。

原构建的管理命令日志混入和修复后接线结果见[定向验收](../../txe2e/evidence/merge-wiring-darwin-amd64.json)和[制品清单](../../txe2e/manifests/merge-wiring-darwin-amd64.json)。

### 配置发布与回滚迁移

[R2 发布与回滚](../../txe2e/README.md#r2-config)复用同一普通 test 包，通过两份完整配置快照、clusterctl 和普通 txbot 验证双 Game 逐台停启。七次领奖后道具 1、2 分别为四件、三件。缺表和 schema 不兼容两种候选各拒启一次，原服两次领奖后分别为六件、三件。复验逐次核对角色宿主、身份和背包，结果只证明跨进程业务读回。

Sched A/B 发布恢复、Actor 显式排水及玩家系统场景均由 txe2e 编排。旧源码驱动已退役。各项使用的制品与实测边界见[系统验收说明](../../txe2e/README.md#系统验收与离线回归)。
