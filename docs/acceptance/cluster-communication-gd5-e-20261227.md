# GD5-E · 通信退役清理及同版制品复验

2026-12-27 · [实施范围](../IMPLEMENTATION_PLAN.md#gd5-e) · [ADR 0004](../adr/0004-cluster-communication.md#cutover)

## 交付契约

- **单向通道。** [OneWay](../../internal/transport/oneway/) 负责单向帧、握手、连接代与有界发送。登记只写 `oneway` 和 `oneway://主机:端口`。业务 Unary 仍登记到 `endpoint`。受管实例、独立宿主、[就绪探针](../../../txgame/cmd/clusterctl/cluster_probe.py)和端到端断言同步切换。无权重投影。应用的 [messaging](../../../txgame/server/internal/messaging/notification.go) 组装通知与错误正文，借用 OneWay 发送。
- **寻址。** [Gate 上行](../../internal/cluster/link/node_client.go)保留路由与归属解析。内部 Tell 只发给明确实例。即使存在可用路由，[空实例测试](../../internal/cluster/link/node_test.go)仍须拒绝并归还缓冲。[位置视图](../../modules/actor/location/location.go)只查询，接管由权威目录核对资格和退出证明。[迟到解绑](../../modules/actor/location/link_test.go)经 Locator 按旧实例值执行，不删除新归属。
- **观测。** 统一为 `UnaryMetrics`、`--metrics-unary`、`metrics.UnaryInterceptors`、`channel="unary"` 与 `TxgameUnaryUnavailable`。复用 gRPC 原有指标名。正式二进制帮助只列新参数，`--metrics-unary=false --help` 返回 0，原参数返回未知选项和退出码 2。使用本地 Prometheus 镜像离线验证[规则与看板](../../../txgame/monitoring/tests/verify.py)，77 条面板查询及告警测试通过。

## 输入与回归

[五模块](evidence/gd5-e-20261227/dependencies.tsv)在 `GOWORK=off` 下通过依赖解析、含测试依赖解析、`go mod verify` 和 `go mod tidy -diff`，模块与校验文件均无变化。与 [D4](cluster-communication-gd5-d4-20261227.md) 对比，txgen 只调整观测断言夹具。核对 277 份生成物的完整路径集合和逐文件 SHA-256，与 D4 空目录重建及二次生成清单一致。本轮未重新全量导出。

Go 针对性回归覆盖 [50 个包](evidence/gd5-e-20261227/go.tsv)，使用 `-count=1 -mod=readonly` 分别运行普通与 `-race`。两轮各通过 846 个顶层用例，其中 tx 612、txgame 217、txgen 17。逐包核对用例和子测试名，清单中的摘要按通过的顶层用例名排序后逐行计算。配置和装配两包在测试函数更名后重新执行，按复跑结果计一次。唯一单独跳过的 [TestNetworkCrashChild](../../../txgame/server/services/gate/native_crash_test.go) 由崩溃用例在子进程内启动，父用例两轮均通过。回归后副本内容未被改写，临时依赖容器已停止。

txgame 的命令与打包工具测试通过 34 项，txe2e 非系统测试通过 169 项及 27 个子测试。首次工具测试的副本缺少 Git 元数据，3 项取不到 HEAD。换到同源 Git 副本后整组通过。Trace 接收器首次因回环监听受限失败，允许监听后整组通过。

## 正式制品

[冻结清单](evidence/gd5-e-20261227/artifacts.tsv)包含 36 个文件，使用 darwin/amd64 普通 test 包。服务二进制、归档、配置、快照及工具的摘要在验收前后一致。制品构建和主回归各使用一份独立副本，每份包含五仓共 2,233 个文件，两份副本仅有文档差异。后续调整了两个测试函数名和文档，未改变程序、模板、生成物或部署配置。

| 场景 | 结果 |
| --- | --- |
| [7 个系统用例](evidence/gd5-e-20261227/cases.tsv) | 实体接管、双 Gate、Login 替换与 Gate 重启、同址重启、跨 Game 建角与换登、有限调度及 KCP 恢复均通过。38 次服务进程退出码为 0，28 个依赖容器均已停止 |
| [7 个单启和双服务场景](evidence/gd5-e-20261227/close.tsv) | 五服分别单启、Game 和 Pvp 正逆序组合。Drained 时登记归零，实体承载实例已签发退出证明。重复排水和等待结果一致，Stop 后控制口关闭 |
| [五服合启及同址换代](evidence/gd5-e-20261227/supplement.json) | 两种顺序各 1 个进程、5 个实例、3 个 OneWay、4 个业务 Unary。换 CID 后原 SID 可恢复，排水撤销 SID。Sched 同址重启在管理调用前恢复任务且只执行一次。Gate 同址新实例拒绝旧票和原 SID，重新登录成功 |
| 双 Gate 带玩家排水 | 原 Gate 达到 Drained 时已清理角色接入、SID 和 Gate 定位。旧进程未停止即可在另一 Gate 重登并读回背包，随后停止旧进程未误删新连接 |

另核对三组真实业务的 [Trace 父子关系](evidence/gd5-e-20261227/trace.tsv)和 [Game 所在进程指标](evidence/gd5-e-20261227/unary.tsv)。每组都有两个 Gate、一个 Game 和一个 Pvp，共四个单向接收端点。登记未出现旧字段或权重，Actor 远端调用有新标签样本且未出现旧标签。合启时一个进程的统计包含 Game 和 Pvp，不能把该值解释为单独 Game 的调用量。

| 拓扑 | Trace | Span | Unary 父子配对 | Game 所在进程的 Unary Handler 完成次数 |
| --- | ---: | ---: | ---: | ---: |
| 拆分 | 33 | 131 | 28 | 8 |
| Game 与 Pvp 合启 | 33 | 131 | 28 | 24 |
| 跨 Gate 接管 | 13 | 39 | 11 | 6 |

使用回环 OTLP 和全采样。没有按发送次数推断单向消息的业务成功。此次聚焦命名与退役变更，同版接管及数据复读使用新制品。600 秒自然回写和强制终止接管沿用 D4 的适用构建与证据。本轮未做跨版本、容量或长稳测试，未进入 GW。
