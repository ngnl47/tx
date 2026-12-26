# DA6 · 无旧仓独立验收

2026-12-20，darwin/amd64，Go 1.27.0。[ADR 0005](../adr/0005-due-absorption.md) 的本机交付验收通过。五个 Go 模块、普通 test 制品和回归夹具均能脱离旧 Due 仓库。保留 DRPC、Mesh、客户端包头及 BON。[通信重构](../IMPLEMENTATION_PLAN.md#communication-cutover)另行排期。

## 1. 输入和复现边界

[源码摘要](evidence/da6-20261220/sources.tsv)按仓库列出基点提交、实际文件数及内容摘要。取未提交工作区的 `git ls-files --cached --others --exclude-standard`，过滤已删除文件，按含仓库名的相对路径去重排序。每行用路径、制表符、文件 SHA-256 和 LF 拼接后再算 SHA-256。tx 取本轮文档更新之前，txe2e 取本轮更新后的夹具。提交号本身不能复原未提交的输入。

- 独立目录仅复制 tx、txgen、txgame、txbot、txclient、txconfig、txe2e。排除工作区文件、忽略项和外部软链。设置 `GOWORK=off GOPROXY=off GOTOOLCHAIN=local`，使用已安装的工具链、Go 模块缓存及本机前端依赖。未验证从空依赖缓存下载。
- 先按 [DA4-D 的输出范围](due-absorption-da4-d-20261220.md)将受管输出全部移出源码，再运行下列命令。原地重跑一轮，逐文件比较路径及内容。为出包工具单独保留 tx、txgame 和 txbot 的 Git 元信息。逐文件对照，出包输入与生成后的独立源码一致。
- 仅在临时夹具将固定端口指向本轮本机容器。数据与 Save 各一个 Redis 8.8，另有三主 Redis、MongoDB 8.0、etcd 3.5.15 和 NATS 2.14.6 JetStream。压缩测试单独使用专用 etcd。制品验收通过 clusterctl 为各拓扑独立建环境。

~~~sh
export GOWORK=off GOPROXY=off GOTOOLCHAIN=local
(cd txgen && go run -mod=readonly .)
(cd txgame/gen && bash run.sh config && bash export-txgame.sh && bash export-txbot.sh)
for m in tx txgen txgame/gen txgame/server txbot; do
  (cd "$m" && go mod tidy -diff && go list -mod=readonly -deps -test ./... >/dev/null &&
    go build -mod=readonly -o /dev/null ./...) || exit 1
done
~~~

## 2. 生成、依赖及制品

首轮、二次生成、原工作区三份清单均为 **271 项**，摘要同 DA4-D 的 `12379aaec585ad80385f3a7db13611f6a1a796d882d9b539a06d3027b940705e`。其中 txgen 55、txgame/server 192、txclient 18、txbot 5、配置枚举 1。保留原有 `Role_SyncResp.Payload` 动态类型提示。[三端 26 请求与 28 响应](evidence/da4-a-20261220/client-commands.tsv)、[25 个 Handler 编号](evidence/da4-a-20261220/handler-routes.tsv)与迁移前相同。Go 与 TS 双向 BON 的 23 个正文样本和命令映射通过普通与 Go race 两组。txclient 的 `npm test` 通过 105 项，跳过 1 项可选性能测量，`npm run build` 通过。

| 模块 | 自有包 | 含测试依赖路径数 | 本地替换 |
| --- | ---: | ---: | --- |
| tx | 75 | 791 | 无 |
| txgen | 10 | 692 | tx |
| txgame/gen | 3 | 185 | tx、txgen |
| txgame/server | 69 | 868 | tx |
| txbot | 22 | 328 | tx |

按 `go list` 的 ImportPath 去重，包含标准库和测试变体。五模块 tidy 无差异，全包构建通过。逐包解析物理目录，仅来自独立源码、GOROOT 或模块缓存。检查 go.mod、生成输入、临时编译夹具、出包脚本、入口依赖图和二进制，未发现旧仓路径或远端 Due 回退。

[15 份构建记录](evidence/da6-20261220/builds.tsv)逐行列出目标平台、入口、入口包数、依赖模块数、grpc-go、go-redis 和 SHA-256。每个平台用 `CGO_ENABLED=0 go build -trimpath -mod=readonly` 构建 server、server 加 `-tags=txbench`、server-merge、txbot、txbench。用 `go version -m -json` 检查入口、标签、平台、替换和实际版本。依赖模块按 dep 计，含本地 tx，排除主模块。darwin/amd64 依次为 70、70、70、15、16。linux/amd64 和 linux/arm64 均为 71、71、71、15、16。另编译核对六个验收工具与 txctl。Linux 只做交叉构建。

## 3. 正式制品与跨进程行为

使用 [prepare.py](../../../txe2e/tools/prepare.py) 传入独立出包副本的 `--txgame`、`--txbot` 和新目录 `--output`，留存单独选定的清单，运行 [verify.py](../../../txe2e/tools/verify.py) 核对普通 test 包、配置、stdio 及有效与无效 KCP 公钥。主验收以同一份归档和普通玩家程序运行。以下为实际启动的本机打包结果，含工作树版本信息，与上表无 Git 元信息的编译检查分开记录。

| 制品 | SHA-256 |
| --- | --- |
| program.tar.gz | `417c8a5279ddca7db3d182ab4bb786ee2b0a26bb8a1762465373ec59310fdc1b` |
| 解包 server | `0d7f4b803d6d58ff54ecd5f162a4416c405673d032d1766db96838915eb60d05` |
| txbot | `30d30289a26162dc20cd3a72b10f2c9c1b4dff4f21cf828173b0fcc443138cf9` |

[pytest 通过清单](evidence/da6-20261220/cases.txt)来自 `python -m pytest --bundle … --manifest … --run-dir …` 分批执行，**15 个系统场景、16 个离线断言用例**。首组 13 个系统场景通过 9 个，4 个在日志取证处失败。修正夹具后同制品复跑这 4 个，另外执行跨 Game 自然回写和配置发布。没有将重跑或下列单独观测重复计数。

- [拆分与组合](../../../txe2e/tests/test_combined_services.py)核对 Game、Pvp、双 Gate、Login 五进程的登记与退出。另跑 Pvp 和 Game 同进程、双 Gate 及双玩家对战，核对 Node 和 Mesh 成对登记、路由与端点。Sched 在[有限调度任务](../../../txe2e/tests/test_sched.py)单独验证。未重复相反装配顺序的长等待。
- 建角、选角、归属恢复、Gate 重启与换登通过。[双 Gate](../../../txe2e/tests/test_dual_gate.py)核对原 SID 换 CID、回放原始帧与累计 Ack。[订阅恢复](../../../txe2e/tests/test_lobby_control.py)回放序号 7、8、9，Ack 从 6 推进到 10。WS 与直连 KCP 完成战斗恢复、双玩家离开和自然终局。[四进程显式排水](../../../txe2e/tests/test_room_lifecycle.py)中，房间终局激活与卸载各一次，Role 在关闭前只激活一次，关闭后观察到一次卸载。
- [配置发布与回滚](../../../txe2e/tests/test_config_rollout.py)从独立配置输入分别导出仅启用道具 1 或 2 的快照，使用同一程序和 txbot。重打的 clusterctl 归档摘要不同，内部文件逐项相同。九次登录均为同一角色且仅一个存活 Game 激活，背包最终数量为 6 和 3。缺文件与错误 schema 的候选均退出 1，原服务仍可领奖。
- 独立观测轮复用普通包和 lobby 拓扑，临时启动包装注入回环 OTLP/HTTP、采样率 1 与 Login 指标口。Login、Gate、Game 三个登记 ID 各与 `txgame_process_info`、OTel 资源和 6 条 JSON 日志匹配。实收 3 批 27 段，11 个根、16 条父子关系。建角、选角、Role.Enter 的 Gate → Game Mesh 段按 TraceID 和 ParentSpanID 匹配。4 次 `Gate System_Ping → Role.Ping` 均在 Game 进程内。三个进程退出码均为 0。成功路径未产生带 `trace_id` 的业务日志。字段关联另由 [TestLogTraceCorrelation](../../tests/log_test.go) 验证。

**取证修正。** 旧用例按 Due 的拼接文本统计激活，出现实际有一次却读成零的误报。[共用解析](../../../txe2e/tools/check_environment.py)按结构化事件、kind、数字 ID 和状态顺序取证。房间按当前告警及房间号检查下行失败。成功接入允许客户端静默，保留标准输出逐帧解析、退出与凭据检查，另由 [txbot 子进程测试](../../../txbot/cmd/txbot/stdio_test.go)主动向原 stdout 写入以验证重定向。未为验收恢复高频日志。

## 4. 跨 Game 持久化

[独立场景](../../../txe2e/tests/test_combined_services.py#L72)用时 625.60 秒。采用原 600 秒自然排期，未改时间、未提前触发 Save。记录同一账号和角色，跨 Gate、跨 Game 更换实例。

~~~text
旧 Game 领取 1 件道具、升至 1 级 → Redis 已提交 → 正常退出，MongoDB 仍为 0 级
新 Game 读回背包及 1 级 → 升至 2 级 → 修订加一，原 Save 排期不变
到达原排期 → MongoDB 读到 2 级及同一件道具 → 关闭新 Game 后复读一致
~~~

- 修订从 `2592440269867918435` 增至 `2592440269867918436`，清脏后仍为后者。原任务 `dueAtMs=1797746382761`。
- 到期前 1,377 ms 完成的查询仍为 0 级且空包。到期后 3 ms 发起的查询在到期后 2,443 ms 完成，已是 2 级。这是读回窗口，不能推导 MongoDB 精确写入时刻。
- 新 Game 的 `save_confirm_total{result="confirmed"}` 和 `save_settlements_total{result="complete"}` 各为 1。停服后目标槽 Dirty Index 基数为 0。覆盖计划关闭后的跨实例连续性，未模拟主机突然掉电或存储集群丢失。

## 5. 排水与交付判断

[正式宿主](../../server/node_location_shutdown_test.go)、[已开工 Actor](../../../txgame/server/services/tests/gamecluster/formal_shutdown_test.go)、[Submit](../../../txgame/server/services/game/modules/submit_storage_test.go)及[内核回归](../../tests/kernel_shutdown_test.go)分别覆盖关闭准入、在途工作与 Procedure、服务 Flush、正常退出确认及依赖释放。等待超时不会另起一轮排水。Hang 登记失败仍执行必要写回，注销错误须传回。Actor 的 unloaded 日志只用于观察状态，实际完成证据来自等待返回、退出记录与进程结果。

[受控写回故障](../../../txgame/server/internal/writeback/process_shutdown_test.go)覆盖正常、恢复、耗尽。正常及恢复退出 0。最终三轮仍有未确认项时，子进程在退出前核对未确认数据及所需依赖仍在、没有正常退出记录，退出码 1。三轮限于本次 Shutdown，不限制后台 Flush 的总次数。

**原 Fatalf 路径。** [Node Mesh](../../internal/cluster/node/server.go#L119)的 Serve 异常记录并交给关闭流程汇总，宿主（当时的 `server/cmod_node.go`）传回错误。旧 Container 和该处直接退出入口均已移除。[同步 Fusion 提交](../../storage/redis/scripts/commit_fusion.lua)先在数据 Redis 写入变更、修订和 Dirty Index。当前成功响应所依赖的提交不只存于 Game 内存。这里结合源码和正常关闭实测，未注入 Mesh 监听故障。监听异常后成员仍可能处于 Work，既有 [reportFatal](../../internal/framework/server.go#L351) 的故障退出策略也仍需生命周期专项复核。本次没有恢复该专项或做容量压测。

## 6. 普通与 race 清单

`go test -mod=readonly -count=1 -json -p=1` 各包按选例分组复跑，再加 `-race`。临时路径副本只替换连接地址，未改变断言。txgen 的普通组额外用测试 overlay 去掉五处子进程强制 race 参数，race 组使用原文件并传 `GOFLAGS=-race`。Redis 单机跑 `^Test(Fusion|Indexed|RedisDelayTaskBackend|RedisTaskBackend|Submit)`，排除分槽专属用例，三主另跑 `^TestFusionCommit`。按包路径和顶层测试名去重，子测试不重复计入。

| 模块 | 普通 | race |
| --- | ---: | ---: |
| tx | 665 | 665 |
| txgen | 118 | 118 |
| txgame/gen | 5 | 5 |
| txgame/server | 292 | 292 |
| txbot | 134 | 134 |
| 合计 | **1,214** | **1,214** |

两组通过集合逐项相同。独立枚举跳过的 TestJetStreamConsumerProcess、TestNetworkCrashChild 由对应父用例启动。etcd 压缩恢复在专用实例补验。生成子包的 15 个内部用例未重复计数。另对五模块执行 `go test -c -mod=readonly -o /dev/null ./...`，对宿主、通信、服务入口与客户端执行定向 `go vet`。全包编译和定向执行分列。

- [单邮箱与换代](../../internal/actorruntime/actor_test.go)、[Call 等待与结果](../../server/actor_call_test.go)、[Gate 混合投递](../../internal/cluster/gate/delivery_test.go)、[确认推送换址与超时](../../internal/cluster/link/gate_test.go)通过。[旧 CID 的迟到 Ack](../../modules/msgq/gate_test.go#L146) 被拒绝，未确认帧仍由新 CID 回放。覆盖首次绑定、满载拒绝、旧实例执行权隔离、异常完成与部分投递成功。上述分支为包级验收，未将普通制品成功接入推断为故障注入成功。
- 从 [DA4-D 的 1,153 项](evidence/da4-d-20261220/pass.tsv) 去掉 `txgame-server/internal/cluster` 的 `TestMembershipShutdownErrors`，合并[新增的 62 项](evidence/da6-20261220/pass-added.tsv)即可还原本轮选例。原项目级汇总已随 DA5-B 移除，注销失败、与最终写回同时报错及不重复注销由 [Gate](../../../txgame/server/services/gate/shutdown_test.go)和[宿主](../../server/shutdown_result_test.go)验证。
- 清单按“包路径、制表符、测试名、LF”逐行排序，SHA-256 为 `a6567ca3e52b1dc1032f086e19232cf6d4ba43e80da5170a4efdc87ec61d29be`。发布需包含未跟踪的新增源码及[许可](../../third_party/due/LICENSE)。本轮未制作对外发行包。
