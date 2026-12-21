# SA5 五服务正式制品联合验收

2026-12-22 · `feature/service-assembly` · [装配决策](../adr/0006-service-assembly.md) · [实施计划](../IMPLEMENTATION_PLAN.md#sa5)

**五服务运行与持久化验收通过。** 同版普通 test 制品通过 15 个系统场景。五个 Go 模块均能只读构建，271 项生成结果完全一致。清理 txgen 的冗余间接依赖后，五个模块的 `go mod tidy -diff` 均通过。

## 取证范围

[输入快照](evidence/sa5-20261222/sources.tsv)按仓库记录基线提交、文件数和内容摘要。tx、txgame、txgen 含尚未提交的装配变更，不能仅凭提交号还原。txbot、txe2e 参与验收。txconfig 提供生成输入，txclient 只核对客户端生成目录。前七行取验收开始时的版本，末行 txgen-final 记录依赖清理后的 txgen。按仓库用 `git ls-files --cached --others --exclude-standard` 去重，过滤已删除文件，逐行按带仓库名的路径排序，拼接路径、制表符、文件 SHA-256 和 LF 后计算 SHA-256。

从上述文件建立独立目录，保留出包所需 Git 元数据，未引入旧 Due 工作树。Go 1.27.0，`GOWORK=off GOPROXY=off GOTOOLCHAIN=local`，使用本机已有模块缓存。Luban 5.1.0 使用 .NET 8.0.34。把受管输出移到副本之外，连续执行两轮。

~~~sh
(cd txgen && go run -mod=readonly .)
(cd txgame/gen && bash run.sh config && bash export-txgame.sh && bash export-txbot.sh)
~~~

[生成结果对照](evidence/sa5-20261222/generation.tsv)按 txgen/tests/output、txgame/server/gen、txclient/src/gen、txbot/gen、txgame/gen/data/config_enums.gen.go 顺序记录各处数量、总数和摘要。工作区、快照以及清理依赖前后各一轮空目录生成和再次生成均为 **271 项**，逐字节相同。保留 `Role_SyncResp.Payload` 的动态类型提示。首次出包后逐文件对照，七仓原有文件与输入快照一致。

| Go 模块 | 自有包 | 含测试依赖路径 | 本地替换 |
| --- | ---: | ---: | --- |
| tx | 78 | 802 | 无 |
| txgen | 10 | 680 | tx |
| txgame/gen | 3 | 185 | tx、txgen |
| txgame/server | 70 | 872 | tx |
| txbot | 22 | 328 | tx |

五个模块分别执行 `go list -mod=readonly -deps -test ./...` 和 `go build -mod=readonly -o /dev/null ./...`。检查依赖路径和模块文件，均不依赖旧 Due 模块。首次 `go mod tidy -diff` 只有 txgen 出现差异。宿主移除专用任务接线后，仍列有 nats.go、nkeys、nuid 三个间接依赖和六行校验和。仅从 [go.mod](../../../txgen/go.mod) 和 [go.sum](../../../txgen/go.sum) 删除这九行。复验五模块 tidy、依赖解析和编译均通过，含测试的包路径和来源目录逐项不变。用清理后的输入重新导出并构建，server 和 txbot 与系统验收使用的二进制逐字节一致。

## 正式制品与业务路径

用 [prepare.py](../../../txe2e/tools/prepare.py) 在独立目录打普通 test 包，保留单独选定的 manifest。[verify.py](../../../txe2e/tools/verify.py) 校验平台、配置、归档、玩家程序、stdio 和 KCP 公钥正反例。逐项核对[制品摘要](evidence/sa5-20261222/artifacts.tsv)，后两列为 Go 入口及依赖模块数，归档和 Python 工具用横线标记。txctl 由 txgame/server 通过本地替换构建，模块路径及清单中的 tx 身份一致。运行平台为 darwin/amd64。另用正式构建入口交叉编译 linux/amd64 的 server、txbot、txctl，只核对构建结果。

~~~sh
cd txe2e
python3 tools/prepare.py --txgame ../txgame --txbot ../txbot --output "$bundle"
cp "$bundle/manifest.json" "$selection"
python3 tools/verify.py "$selection" "$bundle"
# 逐批使用新的运行目录，将选例清单第二列的 pytest 用例标识作为参数传入。
python3 -m pytest -m system --bundle "$bundle" --manifest "$selection" --run-dir "$run" "$@"
~~~

[系统选例与耗时](evidence/sa5-20261222/cases.tsv)按批次分开，使用同一份制品和选定清单。每个拓扑独占 Docker 依赖、发现前缀和回环端口。共 15 项，最后一列是各用例用时（秒）。

- [拆分部署](../../../txe2e/tests/test_combined_services.py)实际为 Game、Pvp、两个 Gate 和 Login 共五个进程。业务侧只观察到 Game、Pvp 各自的 Work Node、匹配 Mesh 和互斥路由。五进程退出码均为 0。第五类服务 Sched 在[有限调度](../../../txe2e/tests/test_sched.py)中与 Game 分进程启动。全局和 1001 服两次执行的 Redis 计数各从 0 增至 1，重复登记后仍为 1，执行 ID 未变。
- Game 与 Pvp 同进程按两种顺序启动，核对独立身份、端点、双 Gate 和双玩家进房。Game 在前的一组另核对两名角色领奖、升级、个人排名以及停服前后 MongoDB 记录一致，Pvp 在前的一组侧重同样的房间调用。
- 实际经过建角、选角、跨 Game 归属恢复、双 Gate 接管、重启与战斗恢复。[大厅订阅回放](../../../txe2e/tests/test_lobby_control.py)中累计 Ack 从 6 推进到 10，回放序号 7、8、9。[房间生命周期](../../../txe2e/tests/test_room_lifecycle.py)中，外部 txctl 对 Game、Pvp、Gate、Login 逐个发出 Drain、等待 Drained，再正常 Stop。直接终止与接管的对照见 [SA4-D](../IMPLEMENTATION_PLAN.md#sa4-d)。
- **可靠任务。** 默认 test 配置未启用 TaskQueue。另取同一份 server，在独立配置中启用真实 JetStream。通过临时 Go overlay 仅替换[启动夹具](../../../txgame/server/services/tests/tasks/service_process_test.go)，保留[原有业务断言](../../../txgame/server/services/tests/tasks/task_storage_test.go)。Game 启动前积压 1 条，首投成功，消费序号和确认水位均为 1，待领、待确认和死信均为 0。按已有归属远程调用 Role，任务和 RPC 的两笔数据都由 Redis、MongoDB 分别读回。SIGTERM 后退出码 0，正常退出记录成立，Node 和 Mesh 登记清空。普通与 race 调用端各通过一次，正式 Game 一直运行普通二进制。[探针](../../../txgame/gen/data/storage_probe.go)写回间隔为 1 秒，角色 600 秒回写单独取证。

## 跨 Game 的角色数据

[真实换服](../../../txe2e/tests/test_combined_services.py)沿用 600 秒排期，未调整时钟、触发提前保存或以关闭强制写回替代。核对[原始读数](evidence/sa5-20261222/handoff.json)与[结算断言](../../../txe2e/tools/fusion.py)。

~~~text
Gate A → 旧 Game 领奖、升到 1 级 → Redis 确认 → 旧 Game 正常退出
                         ↓ MongoDB 仍为 0 级、空背包
Gate B → 新 Game 读回 1 级和背包 → 升到 2 级 → 复用原 Save 排期
                         ↓ 自然到期
MongoDB 读回 2 级和背包 → 核对清脏与任务结算 → 新 Game 正常退出后再次读回
~~~

- 同一账号及角色更换 Game 宿主，修订从 `1971764320410252741` 增至 `1971764320410252742`，清脏后未再变化。Dirty Index、任务分值和载荷对应同一到期时间 `1797869748782` 毫秒。
- 到期前 1,768 毫秒完成的读数仍是建角基线。到期后 7,644 毫秒发起、8,347 毫秒完成的读取已见 2 级及背包。时间差来自查询窗口，不能据此给出精确写入时刻。
- 新 Game 领取、确认、完成结算各 1 次，在途为 0。角色所在槽的 Dirty Index 已清除，任务桶的六个键均不存在，停服后该索引基数仍为 0。

## 部署一致性与普通、race 对照

按 [EC-02](../engineering-conventions.md#ec-02) 补充隔离测试。在相同 debug 配置下，通过临时 Go overlay 在测试端追加三项用例。与前面的正式制品系统用例分开计数。

- 从项目清单分别移除 Login 的 `mongo-storage`、Gate 的 `session-id`、Game 的 `redis-storage`、Pvp 的 `due-node`、Sched 的 `due-cluster`。单启、正序合启、逆序合启共 15 个反例均在登记回调前失败，错误指向本服务的直接依赖和对应 CMods 字段。
- 按五次单启与两次五服务合启读取 Registry，Login、Gate 均无 Node。五服合启只出现 Game、Pvp、Sched 三个独立 Work Node。排水后无 Node、Gate 或 Mesh 登记。正逆序均验证真实票据、建角选角、房间调用、原 SID 换 CID 及自然终局。上述五服全合启使用测试宿主，普通制品的双序组合仅合启 Game 与 Pvp。

每组按包路径和测试名去重，普通与 race 各通过 **604 个顶层用例、371 个子项**，两组逐项一致。tx/server 的 8 项复跑只计一次。txe2e 离线测试另通过 164 项和 19 个子项。首次离线执行因回环监听权限失败，开放本轮本机回环后整组复跑通过。

| 模块 | 顶层 | 含子项 | 主要覆盖 |
| --- | ---: | ---: | --- |
| tx | 490 | 717 | 宿主、直接授权、准入、取消与收尾、TaskQueue、独立控制客户端收到 Drained 后 Kill / Stop 对照 |
| txgame/server | 29 | 128 | 装配与依赖反例、真实任务和 RPC、[最终写回成功、恢复和耗尽](../../../txgame/server/internal/writeback/process_shutdown_test.go) |
| txgen | 22 | 35 | 生成宿主、静态分派、临时生成包编译、Fusion 事务 |
| txbot | 63 | 95 | stdio、会话、战斗、玩家行为 |

[包级结果](evidence/sa5-20261222/go.tsv)记录包路径、顶层数、含子项数和按名称排序逐行拼接 LF 后的 SHA-256。全部 975 条按包路径、制表符、用例名和 LF 排序汇总，SHA-256 为 `6c2dd45b4688feef551e55f0a81f7f5676ec28c713dd4d6d7fa1955c19420328`。普通与 race 指外层测试模式，txgen 的五个生成子包按仓库既有夹具固定开启 race。另在清理依赖的隔离副本上对照 7 项生成与 Fusion 夹具。普通组通过测试 overlay 去掉子包固定 race，race 组向子进程传入 `GOFLAGS=-race`，结果相同，不另计数。本轮未重演 Broker 切主、重启和 etcd 压缩、重连专项。

验收限于本机隔离环境。未验证生产认证、外部依赖故障、容量上限、新旧制品混跑或主机断电。当前通信、进程身份与旧 RPC 监听仍按 [SA 过渡边界](../IMPLEMENTATION_PLAN.md#sa5) 处理。
