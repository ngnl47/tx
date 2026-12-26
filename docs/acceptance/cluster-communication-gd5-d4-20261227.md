# GD5-D4 · 新版通信制品与同版交接复验

2026-12-27 · [验收范围](../IMPLEMENTATION_PLAN.md#gd5-d4) · [ADR 0004](../adr/0004-cluster-communication.md#cutover)

## 输入与删除条件

本轮取自 `feature/cluster-communication` 工作区，含未提交改动。按五仓实际存在的受控和未忽略文件生成清单，构建副本与文档收口前的工作区共 2,223 个文件逐项一致。使用 `darwin/amd64` 普通 `test` 包，未启用诊断标签。服务、配置、控制工具、观察探针、txbot 和 txe2e 固定为同一批，见[制品摘要](evidence/gd5-d4-20261227/artifacts.tsv)。部署只替换本轮回环端点与独立依赖地址，Trace 另在子进程设置采集端和全采样。

- **依赖。** [五个 Go 模块](evidence/gd5-d4-20261227/dependencies.tsv)在 `GOWORK=off` 下通过 `go mod verify`、`go mod tidy -diff`、含测试的依赖解析和只读全包构建。模块文件无变化。txe2e 三项固定依赖与 `pip check` 通过。
- **生成。** 重新导出之前移出副本的受管目录，先跑 tx 的三组 Protobuf，再跑 txgen、配置、服务端、机器人和客户端导出。tx 6、txgen 55、txgame/server 192、txgame/gen 1、txbot 5、配套 TS 18，共 277 件。工作区、隔离副本、空目录重建、同目录再生的相对路径与文件内容一致。生成 Go 包编译、TS 类型检查通过。首次取用的旧临时 .NET 目录不完整，校验并补齐同版 8.0.34 运行时后从空目录重做两轮。配置输入与 TS 输出仅参与生成核对。
- **执行路径。** 对照[删除清单](../adr/0004-cluster-communication.md#remove)，正式入口不依赖旧 Due、DRPC、Mesh、共享业务 RPC 宿主或专属会话拨号缓存。存量 Mesh 观测标识保留。Gate 确认命令和跨 Gate 会话终止走实例 Unary，InspectSession 只查本地许可，Control 仍独立。
- **装配。** 项目不再声明 CModNode、Cluster 或借用 Resources.Registry。Discovery 管理登记与目录，Locator 负责权威归属与按需缓存。Link 保留内部目标访问，内部 Node 承接 Actor 单向接收。全静态实例直接准入，混合入口保留有序 Router。关闭不依赖绑定计数。

## 单启、组合与换代

[单启及双服务关闭](evidence/gd5-d4-20261227/close.tsv)和[组合、同址换代与带玩家排水](evidence/gd5-d4-20261227/supplement.json)均复用冻结制品。五服合启直接使用程序的 `--services`。七组单启或双服务、两组五服组合、两组同址换代共 11 个场景，各用一组临时依赖，44 个容器均已停止。

| 场景 | 实测 |
| --- | --- |
| 五服务逐一启动与 Game/Pvp 两种顺序合启 | 独立 Control 等到 Drained 时登记已清空。仅 Game、Pvp、Sched 签发正常退出证明。重复 Drain 和等待结果一致，Stop 后控制口关闭 |
| 五服正序与逆序合启 | 各 1 个进程、5 个实例。Game、Pvp、Sched 承载实体。Gate、Game、Pvp 各有单向入口。除 Login 外 4 个实例各有业务 Unary。房间操作 1 → 2，原 SID 换 CID 恢复，Drained 时 SID 已退役、登记为 0、3 份退出证明齐全 |
| Sched 同址新实例 | 首代在到期前 12,219 ms 停止，原归属和证明保留。过期 1,176 ms 后启动下一代，在管理调用前补执行 1 次，归属转移。取消状态和幂等结果保持 |
| Gate 同址新实例 | 旧票尚余 291,858 ms。旧票和原 SID 恢复均为 `session_ended`，无 Ready，准入水位未变。重新登录同一角色获得新 SID，Ping 成功 |
| 双 Gate 带玩家排水 | 原 Gate 在 Drained 时撤销旧 SID、角色接入与 Gate 定位，保留票据水位与 Game 归属。对端会话可用。旧进程仍在时换 Gate 重登并读回背包，随后停止旧进程未误删新绑定 |

## Trace

[按父子关系还原的调用](evidence/gd5-d4-20261227/trace.tsv)按部署、次数、进程和 Span 路径、Trace ID 摘要分组。分别核对启动日志、暴露的进程指标和 OTLP 资源身份，按实际 Trace ID、父 Span ID、方向、方法与进程检查调用。业务定位使用服务实例 ID，观测的 `service.instance.id` 使用进程身份。

| 拓扑 | Trace | Span | Unary 客户端与服务端配对 |
| --- | ---: | ---: | ---: |
| 分进程、双 Gate | 32 | 126 | 27 |
| Game 与 Pvp 同进程、双 Gate | 32 | 126 | 27 |
| 跨 Gate 换登 | 12 | 38 | 11 |

共 76 条 Trace、290 个 Span 和 65 对 Unary。覆盖登录、建角与选角、Enter 与 Bind、订阅、房间调用及跨 Gate 终止。换登时 Gate B → Gate A 的 `TerminateLogicalSession` 有一对调用，另核对旧连接断开、旧 SID 记录消失、新 SID 附着及回包。单向入口按实际采集范围核验，不推断每次发送都有独立 Span。

## 真实业务与持久化

[23 个系统用例](evidence/gd5-d4-20261227/cases.tsv)分为 19 项业务、3 项组合与拆分、1 项跨 Game，均使用原冻结断言，首次执行全部通过。按每次启动和换代累计，103 个服务进程退出码均为 0，92 个临时依赖容器均已停止。上面的补充场景、Trace 和控制探针另计。验收前后复算冻结目录 36 个文件，摘要一致。

- [归属竞争与会话](evidence/gd5-d4-20261227/business.json)在原 Game 停止后读到旧归属和正常退出证明。两个新 Game 就绪但尚未访问时原归属仍在。两个 Gate 竞争后，两个候选的激活次数分别为 0 和 1，后续访问归属唯一。双 Gate 均验证同 SID 换 CID、回放与 Ack。每个 SID 与每个 Gate 的容量保护单独验证。
- 房间链路覆盖内部 Tell、玩家上行、错误房间、离房、KCP 恢复与两个 Pvp 宿主。原端点退出后核对恢复失败且未建立新一代输入。无人监听时的超时无法证明在线宿主主动拒绝。分进程与组合进程均跑过真实客户端。
- [跨 Game 用例](../../../txe2e/tests/test_combined_services.py)通过[真实 Redis 观察](../../../txe2e/tools/fusion.py)核对 Dirty Index、任务分数与载荷，首次排期为 600,000 ms。新 Game 读回同一角色和背包，等级从 1 升到 2，修订递增 1，原排期未改变。没有触发提前回写。

```text
首代 Game 写 Redis → 正常退出 → Mongo 仍为等级 0
      ↓ 后继 Game 读回、再修改，沿用原到期点 T
T − 3,842 至 T − 2,106 ms    Mongo 仍为等级 0
T         至 T + 1,666 ms    Mongo 已为等级 2，背包匹配
      ↓ 结算成功 1 次，在途 0，任务和脏索引已清
后继 Game 正常退出 → Mongo 复读一致
```

时间区间表示发起查询至读完结果，无法据此确定实际写入毫秒。交接后轮询等待 595.73 秒，首次写入至交接已经消耗部分排期。独立的 Game/Pvp 合启用例另等 605.70 秒，两个角色在停服前已写入 Mongo，停服后复读不变。Drained 允许由后继实例继续处理已持久登记的延迟任务。

## 普通与 race 回归

在普通及 `-race` 两种模式下使用 `-count=1 -mod=readonly`，按包名和顶层用例名比对。两种模式分别通过相同的 [48 包 846 项](evidence/gd5-d4-20261227/go.tsv)，tx 615 项、txgame/server 214 项、txgen 17 项。逐包摘要按通过的顶层用例名升序、每行一个并保留结尾换行计算。每种模式各有 1 个 [Gate 崩溃子进程入口](../../../txgame/server/services/gate/native_crash_test.go)独立执行时跳过，未计入通过数。对应父测试实际启动该入口并通过。

- [交接子进程](evidence/gd5-d4-20261227/takeover.tsv)在收到 Drained 后分别走正常 Stop 和立即终止，后继进程均能接管。普通和 race 分别覆盖这两条路径。这里使用框架测试程序，正式制品验证正常 Stop。
- [Save 独立性](../../../txgame/server/internal/app/redis_test.go)首轮普通和 race 都使用同址不同库号，各有两个子场景的独占断言失败。[共享故障域](../../storage/runtime/indexed.go)按地址划分。改为独立 Redis 实例和端口后，`internal/app` 整包普通与 race 各 16 项均通过。汇总按整包复验结果统计，源码与断言未改。
- txgame 的 clusterctl、配置快照、命令入口和制品工具共 34 项通过。txe2e 非系统测试通过 169 项及 27 个子测试。

## 本轮边界

- 只使用同一版普通 test 制品，在独立定位空间内交接。未读写旧前缀数据，未复跑跨版本切换。历史 [GD5-B](cluster-communication-gd5-b-20261226.md) 与 [GD5-C](cluster-communication-gd5-c-20261226.md) 保留各自口径。
- 未选取配置发布、两项合服、Sched 软件版本切换四个系统场景。Sched 本次验证的是同版重启接管。未进行云端容量、长稳、生产采样覆盖或对战压测。GW 与服务生命周期调整另行安排。
