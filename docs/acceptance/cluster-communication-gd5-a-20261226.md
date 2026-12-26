# GD5-A · 实例就绪与两版制品冻结

2026-12-26，本机 darwin/amd64。[GD5-A](../IMPLEMENTATION_PLAN.md#gd5-a) 通过。旧版与新版各用同一版本的程序、工具和配置启动。两轮使用独立数据，原数据往返切换留给 [GD5-C](../IMPLEMENTATION_PLAN.md#gd5-c)。

## 就绪证据

原探针依赖旧登记与 NID 前缀，组合启动可能超时，同址重启可能认到上一代。仅判断 `running` 还会把已进入 Hang 的 Gate 算作可用。旧断言直接读 Login 的 `kind` 会报错。

```text
本轮进程启动日志 instance_id
    → 匹配 /instances/ 登记的 processID
    → 每个选中服务恰有一条 running 登记，实例 id 唯一
        Login          → 无业务通信端点
        Gate           → work + WebSocket + Messaging + Unary
        Game/Pvp/Sched → work + Messaging + Unary
    → 复核进程存活与整份拓扑，再交付 ready
```

[clusterctl](../../../txgame/cmd/clusterctl/clusterctl.py) 从本次独立日志读取结构化启动事件。该取证方式依赖测试部署保留 Info 事件，仅用于验收工具。运行期发现通过实例目录完成。重启等待旧进程登记全部撤销，正常退出与持久化交接仍须独立取证。[跨机探针](../../../txgame/cmd/clusterctl/cluster_probe.py) 共用登记判据，本次仅做本地和离线验证。

新版另用 Game 与 Pvp 组合、双 Gate、Login 核验 4 个进程、5 个服务实例及 4 个独立 Control 端点。4 份日志与登记的进程身份一致，3 个已开启的指标入口中 `txgame_process_info` 的身份与服务集合一致。Login 未启用指标。控制端再次查询的成员与就绪快照相同。向工具环境传入不存在的 `TX_CLUSTER_CONFIG` 未污染子进程。

## 迁移与保留

| 位置 | 新版契约 |
| --- | --- |
| [内置模组](../../internal/framework/cmod_builtin.go) | `due-cluster`、`due-node` 改为 `cluster`、`node`，无别名 |
| [通信监听](../../modules/cluster/deployment.go) | `TX_CLUSTER_CONFIG` 替代 `DUE_ETC`，支持文件或包含 `etc.toml` 的目录，默认 `./etc/etc.toml`。显式指定不存在的路径和损坏的文件均报错 |
| 运行环境 | 删除 `DUE_MODE`、TOML 顶层 `mode` 的解释及 `IsReleaseMode`。保留应用 `--env`。旧模式值曾触发启动失败，[回归](../../modules/cluster/deployment_test.go)验证旧入口不再生效 |
| [Link](../../internal/cluster/link/peers.go) | 移除内部 Node 的 `Nodes()`、`Gates()` 原始访问入口。按方向维护成员订阅、目标投递与连接退役。保留受限视图，Locator 和 Unary 客户端由实例借出 |
| 普通 test 配置 | 每目标单向连接数由 `cmods.rpc.connectionsPerTarget=5` 改为 `cmods.cluster.connectionsPerTarget=4`，客户端正文上限仍为 1 MiB |
| 兼容边界 | 保留 Redis 的 `/due` 键空间、客户端握手标签 `due-handshake-v1`、来源许可和历史取证。延迟任务的 `due` 表示到期时间 |

## 生成与回归

在独立副本中移出全部受管输出，再连续执行两遍以下命令。从工作区、初始副本、空目录生成、重复生成到最终比对，逐文件路径与 SHA-256 一致。

```sh
(cd tx && bash cmd/protoc/run.sh --all)
(cd txgen && go run -mod=readonly .)
(cd txgame/gen && bash run.sh config && bash export-txgame.sh && bash export-txbot.sh)
```

- 277 份产物含 tx 的 Control、MsgQ、Gate 共 6 份 Protobuf 文件，txgen 夹具 55 份，txgame 服务端 192 份和枚举 1 份，txbot 5 份，txclient 18 份。模板的中文注释同步生成。txconfig 为配置输入，txclient 只在副本生成并通过 `vue-tsc --noEmit`。
- 以 `GOWORK=off` 和 `-mod=readonly` 核对 tx、txgen、txgame/gen、txgame/server、txbot 测试依赖及全包构建，未引入旧仓、DRPC 或 Mesh 传输包。
- 使用隔离 Redis、etcd、MongoDB 与 JetStream。[普通及 race](evidence/gd5-a-20261226/go.tsv) 各通过相同的 594 个顶层用例，tx 422、txgame/server 152、txgen 20。各批按包名和用例名去重，注销测试取改名后的复验结果。所选用例无跳过。首次任务写回测试的临时 Mongo URI 缺数据库名，补齐独占库后重新运行任务和退出写回两项，两种模式均通过。
- clusterctl 通过 32 项测试。txe2e 非系统测试通过 167 项和 19 个子测试，另有 27 项未选。[实际制品用例](evidence/gd5-a-20261226/cases.tsv) 中，旧版验证拆分启动。新版验证拆分、Pvp 与 Game 反序组合、Gate 同址重启、有限调度及归属恢复。

## 制品边界

[源码清单](evidence/gd5-a-20261226/sources.tsv) 按版本记录仓名、HEAD、文件数、逐文件索引摘要与变更标志。旧版取五仓 HEAD，新版取同一基线上的工作区文件，含未跟踪源码。后补的验收记录和计划不参与构建。两版均为未启用诊断的普通 test 制品。

本机 `tx-artifacts/gd5-a-20261226/{old,new}` 分别保存程序、工具、对应 txe2e、选定清单与配置。每版按清单复验 8 项，独立导出的 6 份业务配置与包内初始配置一致。两版业务数据版本相同，配置快照仍按程序归档 SHA-256 绑定，两种方向的错误搭配均被拒绝。运行前在冻结目录执行 `shasum -a 256 -c SHA256SUMS`，本次 75 项通过。

| 清单 | SHA-256 |
| --- | --- |
| SHA256SUMS | `d410226407184cbf85f38071b69076bae9cc52ce4a53feb2055f20329a3cf7a8` |
| generated.tsv | `97bc14fa4cc3c6459c507f01c3488171f7fa9401e6ed3096f00ea081a68952c0` |
| [artifacts.tsv](evidence/gd5-a-20261226/artifacts.tsv) | `046bda0bdb4af548d9de88bcd172ec688a2d5533f5cffac922797776a003e3b0` |

下一步按 [GD5-B](../IMPLEMENTATION_PLAN.md#gd5-b) 完成同版联合验收。此次未验证跨物理机部署、云端容量或跨版本数据接管。
