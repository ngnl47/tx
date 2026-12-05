# 独立 txe2e 实施与验收计划

2026-12-06 · E0 契约。txe2e 由用户独立建仓，以 pytest 编排系统用例。首批证明测试工程师只拿到指定构建的制品，就能复现一次战斗重连、一次 Gate node 重启。E1 已交付本机普通制品，E2 已完成两套拓扑的无源码启停与登录验收；E3 已用原制品通过两项 pytest 用例，E4 已完成两项定向入口交接及重复编排退役。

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

## 剩余系统编排迁移

| 范围 | 进度 |
| --- | --- |
| 双 Gate 会话 | 普通制品已通过[两端短断回放和跨 Gate 新登录](../../txe2e/evidence/dual-gate-darwin-amd64.json)，源码 transports 快捷入口已退役。普通包保留共享回放与业务装配断言。 |
| 双 Login 替换与双 Gate 重启 | [普通制品定向验收](../../txe2e/README.md#双-login-与双-gate-实例替换)验证两台 Login 分别停机时的选角和存量会话，以及双 Gate 重启后的拒绝旧 SID、原角色重登与房间操作。单 Gate 在线断链独立验收。 |
| 单 SID 容量 | [双 Gate 容量用例](../../txe2e/README.md#单-sid-邮箱容量)已迁移。[实例预算回收](../../txe2e/README.md#gate-实例重放预算)复用同一拓扑，已通过普通制品验收。 |
| 分进程装配与登录分配 | txe2e [五进程装配实测](../../txe2e/evidence/split-services-darwin-amd64.json)覆盖真实成员、NID、Mesh、Route、端点与退出。双玩家房间复用合进程与实例替换用例。双 Gate 五阶段回放与[新账号登录分配](../../txe2e/README.md#新账号登录分配)由 txe2e 验证。 |
| Game/Pvp 合进程与受管数据 | 两种服务顺序复用同一普通包，分别核对业务 NID、端点、Route 及房间操作。正序额外核对两角色 Bag、升级、Rank 与 600 秒 Fusion 的运行中和停服后 Mongo 读回。[本次制品实测](../../txe2e/evidence/combined-services-darwin-amd64.json)。Room 生命周期单独取证。 |
| Room 生命周期 | [四进程普通包用例](../../txe2e/README.md#room-自然终局与-role-驻留)覆盖跨 SID 操作连续、按地图自然终局、两类 Actor 回收和 Game 先停。新入口通过 txctl 显式排水；原构建结果单独保留。 |
| 有限 Sched | 普通包双节点由 clusterctl 装配，sched-probe 提供管理调用和只读定位；两目标首次执行及重复登记通过。[实测与制品](../../txe2e/README.md#有限-sched-调度)。A/B 发布恢复保留专属构建。 |
| Game 归属恢复竞争 | txe2e 普通包验收已通过，接管分支核对旧 SID/CID 解除、新 SID 准入及 Ready。默认旧归属编排已退役。[定向实测](../../txe2e/evidence/ownership-takeover-darwin-amd64.json) · [原失败记录](../../txe2e/evidence/ownership-darwin-amd64.json) |
| 跨实例账号 | [建角与账号投影](../../txe2e/README.md#跨-game-建角与账号投影)使用普通制品和本轮两个 Game 的实际 NID。[跨 Gate 借号与玩家顶回](../../txe2e/evidence/account-takeover-darwin-amd64.json)已纳入同一制品用例，旧账号运行入口已退役。 |

现有四个拓扑的调用方已迁至 [txe2e 实例声明](../../txe2e/topologies)，账号专项另见上表。见[声明式入口本机回归](../../txe2e/evidence/instance-topology-darwin-amd64.json)。

### 合服连续性迁移

首批交付源归档绑定的配置快照、目录管理命令、玩家观察器及只读存储工具，使用[五进程接线用例](../../txe2e/README.md#合服制品接线)核对配置与隔离依赖。[四阶段制品编排](../../txe2e/README.md#合服连续性四阶段)已接入发布、生效前后检查、最终写回与 Game 重启恢复。新入口尚待完整集群实测。

本批无源码接线实测通过，首次管理命令输出混入日志的记录与修复后结果见[定向验收](../../txe2e/evidence/merge-wiring-darwin-amd64.json)和[制品清单](../../txe2e/manifests/merge-wiring-darwin-amd64.json)。

### 配置发布与回滚迁移

[七次领奖编排](../../txe2e/README.md#配置发布与回滚)复用同一普通 test 包，通过两份完整配置快照、clusterctl 和玩家观察器验证双 Game 的逐台发布与回滚。代码与离线回归先交付，无源码目录的集群实测待执行。缺表和 Schema 不兼容的候选拒启、Sched A/B 发布恢复、Actor 显式排水及玩家系统场景均由 txe2e 编排。旧源码驱动已退役。各项使用的制品与实测边界见[系统验收说明](../../txe2e/README.md#系统验收与离线回归)。
