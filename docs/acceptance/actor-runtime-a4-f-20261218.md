# A4-F · Actor 运行时四仓联合验收

2026-12-18 · **按 [A4 验收矩阵](../IMPLEMENTATION_PLAN.md#actor-acceptance)通过本机研发验收。** 本轮修复一处按实体取证的回归。未发现阻塞这组源码配套交付的排水或持久化问题。四仓应共同切换，不能将新业务生成物单独搭配旧内核。

## 1. 输入和旧路径

Go 1.27.0，darwin/amd64。重构前取各仓原提交，重构后取同一工作区的修改和未跟踪源码。下列摘要可区分同一提交上的不同工作区。对相对路径排序，逐个累加路径、零字节及文件内容的 SHA-256 原始字节，再取 SHA-256。范围为 .go、.tmpl、.sum、.mod、.proto、.txt、.lua，排除 Git 忽略的未跟踪文件。文档、部署物和额外的资源验证探针不在该摘要内。

| 仓库 | 原提交 | 本轮源码摘要 |
| --- | --- | --- |
| due-for-tx | `22848dc2` | `1537a1283ef8bf5261e93ce16f0e6ffb87b746bd7d284b34f83b620a1d1b022d` |
| tx | `dbda310` | `fee08e5afc942c8ec747fc072133bff09dba604e9931664fe744a179852c59d2` |
| txgen | `ae33b60` | `b19af4fb1cbc114d28c5149d829226ce496ff5c701a149630b02f04e0a6a7cc7` |
| txgame | `99cd2e6` | `c0d424dd641e6bc9dc635ff6f558b8bdcb1039899e9638c1ebb1803f5306f307` |

核对本地 go.mod 替换、生成模板及消费端调用点。按 [ADR 0003](../adr/0003-actor-runtime.md#5-替换与删除条件)区分所属层次。

- [Due](../../../due-for-tx/cluster/node/actor_kind.go) 持有静态方法、实例和显式绑定。[单邮箱](../../../due-for-tx/cluster/node/actor.go)已移除 Actor Task、Processor、逐实例注册和 Invoke。Node / Proxy 自身任务仍使用 goid 防止其同步调用自等，独立于 Actor。Node 的退出计数仍承担实际等待。
- [Entities](../../modules/actor/lifecycle/entities.go) 只处理宿主核验及 Kind 访问。[call.Do](../../modules/actor/call/call.go) 使用单次完成出口。没有第二份实例表、Calls.pending 或本地 Seq 等待表。客户端请求序号仍用于回包。
- [txgen 模板](../../../txgen/gen/templates/protocol.go.tmpl)和[业务接线](../../../txgame/server/internal/routing/entities.go)不再逐实例 Bind，Mesh 服务端解包后把请求对象交给邮箱。Gate 和内部 Tell 只查已有实例，Pvp 只准内部 Create 冷建。未开工、已接管和正常终局各有责任方。保留玩家绑定、目录结算和业务终局处理。
- 在两份隔离副本运行 txgen 的 `go run .` 和 txgame/gen 的 `bash run.sh generate --server-go_out=../server/gen`。两次结果与工作区逐文件相同，tests/output 共 55 个文件，server/gen 共 194 个。已有 `Role_SyncResp.Payload` 使用 any 的提示仍存在。

## 2. 构建与回归

四仓构建与相关包 go vet 成功，txgame/server 的全包空选择编译通过。下表按 `go test -count=1 -json` 的顶层测试统计，普通与 `-race` 独立执行。子测试、无用例包及跳过项不计入通过数。

| 仓库 | 普通 | race | 范围 |
| --- | ---: | ---: | --- |
| due-for-tx | 127 | 127 | cluster/node、errors，含共享请求所有权、满载停止、换代、关闭竞争和激活计数 |
| tx | 101 | 101 | modules/actor/...、server、modules/txn、metrics，含宿主核验、取消、清队、panic、Trace 与 Procedure |
| txgen | 111 | 111 | gen、tests 中协议、装配、投影和生成整包相关用例，编译 tests/output/... |
| txgame | 174 | 174 | 路由、Gate、Game、Pvp、Sched、房间目录、正式装配与写回等 172 项，另有 2 项真实依赖集成 |
| 合计 | 513 | 513 | 两轮逐项核对名称和结果一致 |

Gate 的 `TestNetworkCrashChild` 单独启动时按设计跳过，父用例 `TestNetworkCrashRetainsAdmissionAndAllowsNewLogin` 两轮均通过。真实依赖集成含 [Sched](../../../txgame/server/tests/integration/sched_mailbox_test.go) 单启、Game 与 Sched 两种顺序，以及 [Fusion 冷读](../../../txgame/server/tests/integration/change_storage_test.go)所用的真实 Redis 和 MongoDB。后者把测试任务排期前移，独立于下方的自然到期验收。

## 3. 同版普通 test 制品

通过 txe2e 的 prepare、verify 和 clusterctl 启动本机隔离环境。服务端使用普通 test 包，无资源探针。核对归属恢复、房间和配置的用例按原有入口开启 Debug。未以 Go 测试进程或诊断包代替正式链路。

- program.tar.gz SHA-256 为 `e41bb6c00286584b058568facd881c0f730a544437f5a7a0d49381884d4e26f9`。
- server SHA-256 为 `9fb7c0637c8bc8efaa0e3a1df44983783a81e5d0da967ab667b4b1187850bb42`。

**先失败再复验。** 原 `test_owner_recovery` 在换宿主后已读到正确归属，原先由 tx 记录的按 ID 激活标记随重复实例管理删除，两个候选节点均计为 0。聚合计数无法证明指定 ID 只在一台激活。由 Due 在消费开始和清队结束记录 Debug 的 `ready` 与 `unloaded`，避开实例表锁，无额外实例表或逐消息记录。用原断言复验，旧宿主已确认退出，两个候选对应 0 和 1 次。此标记只描述消费循环，不能证明退出登记或持久化。

**同包分批通过 12 个场景。** 首批 10 项通过，配置发布因缺少 config-a.tar.gz 在前置检查报错。取已有 A/B 测试数据重新制备快照并绑定本轮程序包，单独复验通过，发布前后 server 摘要均一致。跨 Game 自然回写单独执行。三组清单的程序包摘要一致。

| 组别 | 实际验证 |
| --- | --- |
| 服务与归属 3 项 | Login、双 Gate、Game、Pvp 拆分，5 个进程退出码均为 0。Pvp → Game 合启时 Node 与 Mesh 各自登记，两名玩家分别完成房间操作。旧 Game 退出后竞争恢复只有一个宿主激活 |
| 账号与接入 4 项 | 新账号分配、跨 Game 建角与跨 Gate 接管、大厅控制和 SID 回放、Gate 重启后重新登录 |
| 房间 3 项 | KCP 恢复、主动离开与重进、自然终局。核对大厅和战斗动作、错误房间拒绝、下行与会话回收 |
| 配置及存储 2 项 | 配置快照切换和角色操作，跨 Game 热读、多次修订与自然回写 |

## 4. 排水与持久化

~~~text
旧 Game 领奖、升至 1 级 → Redis 确认 → 旧进程正常退出
  → MongoDB 仍为 0 级 → 新 Game 读到奖励，按 1 级再升至 2 级
  → 原 Save 到期 → 新 Game 确认回写 → 停服前读 MongoDB
  → 新进程正常退出 → 复读 MongoDB 及 Dirty Index
~~~

- **实际退出**。房间自然终局时消费起止各 1 次，Role 在停服前为 1 / 0，停服后为 1 / 1。Game、Arena、Gate、Login 的 drain 和 wait-drained 分别观察到 draining 和 drained。单代退出由 [retire](../../../due-for-tx/cluster/node/actor_kind.go) 清绑定、移除、归还计数并关闭 Done。正常进程退出另查关闭结果及 ConfirmExit（当时的 `server/cmod_node.go`）。
- **已开工与失败**。[调用与排水](../../server/actor_call_test.go)覆盖取消、迟到结果、嵌套 Procedure 和实际退出。[正式装配](../../../txgame/server/services/tests/gamecluster/formal_shutdown_test.go)中三个 Actor 完成在执行消息，排水后 Fusion 热读回三次领奖和最终改名。[受控写回](../../../txgame/server/internal/writeback/process_shutdown_test.go)对同一失败目标分别观察到正常 1 次、恢复 2 次、耗尽 5 次且保留未确认项。[关闭失败](../../server/service_node_shutdown_test.go)覆盖失败退出及超时保留依赖。故障由测试注入。
- **自然回写**。原 Save 到期时间 `1797586265773` ms，未提前或缩短 600 秒配置。两次 Redis 修订为 `724283275939236333 → 724283275939236334`，排期未变。距到期 2.006 秒完成的 MongoDB 查询仍为 0 级、空背包。到期后 7.990 秒完成的查询已为 2 级、物品 2 数量 1。两次均为采样时刻，无法据此推断准确写入时刻。新 Game 的 claim、confirmed、complete 各 1 次，清脏后修订未变。停服后读回一致，该分桶 Dirty Index 为 0。

## 5. 重构前后资源对照

四仓原提交对比上述工作区。每种场景各起新测试进程，六轮交替先后，GOMAXPROCS=4，GOGC=100，普通构建取各列中位数。新旧两组小样本先独立通过普通和 race 行为校验。用 Go overlay 在隔离副本接入相同探针，走真实 Node、Role / Fightroom 生成代码及邮箱。定位与注册使用固定夹具，Ping 使用实际业务 Handler，Act 和排队使用可核对顺序与出队结果的受控 Handler。没有改动正式制品和配置。

### 驻留和排队

每次快照前执行 3 次 GC，报告相对基线的 HeapAlloc 和 StackInuse 增量，单位 B/实例或 B/请求。合计先逐轮相加再取中位数。栈按进程分配粒度统计，尤其不能把排队时的栈差解释为 DTO 大小。

| 场景 | 堆，原 → 新 | 栈，原 → 新 | 合计，原 → 新 |
| --- | ---: | ---: | ---: |
| 2,048 个 Role，激活后未收消息 | 32,897 → 19,628 | 3,616 → 2,120 | 36,513 → 21,748 |
| 每个 Role 执行一次 Ping 后空闲 | 32,897 → 19,628 | 4,128 → 4,120 | 37,024 → 23,748 |
| 同一邮箱排队 512 个 Call，正文 32 B | 891 → 639 | 2,048 → 1,984 | 2,939 → 2,623 |
| 同上，正文 4,096 B | 5,460 → 4,658 | 1,824 → 704 | 7,285 → 5,353 |

- 消息容量均为 1,024，原版另有 1,024 个 Task 槽。新激活与处理过一次 Ping 后的驻留分别降低 40.4% 和 35.9%。两版均增加 2,048 个 goroutine，全部停止后六轮均回到基线。停止后堆栈相对起点仍有约 591 → 569 B/实例的摊销增量，不能据此证明长期无泄漏。
- 排队时阻塞首个消费，预建等待协程后拍基线，每个请求独立复制输入。快照前后都核对真实队深 512，放行后逐个验证响应与队深归零。堆增量含输入、解包对象和完成出口。两个正文规模下均下降，4 KiB 正文仍会随实际积压占用内存。

### 每次操作

分配取 TotalAlloc、Mallocs 增量。墙钟耗时和进程 CPU 时间均按操作数折算，单位 µs。回环包含同进程客户端与服务端。旧版销毁走原 Destroy，新版 RequestStop 后等待 Done，另查整批协程回落。

| 场景及每轮次数 | B/次，原 → 新 | 分配次数，原 → 新 | 墙钟，原 → 新 | CPU，原 → 新 |
| --- | ---: | ---: | ---: | ---: |
| 激活 2,048 | 42,611 → 19,694 | 395.2 → 9.0 | 52.09 → 6.99 | 98.61 → 20.20 |
| 销毁 2,048 | 838 → <1 | 7.9 → <0.01 | 4.77 → 1.23 | 7.96 → 2.21 |
| Tell 路由到 Act 32,768 | 368.5 → 368.6 | 7 → 7 | 1.08 → 1.09 | 1.55 → 1.57 |
| 直连 Ping 16,384 | 1,544 → 1,448 | 25 → 22 | 5.13 → 4.38 | 8.90 → 7.54 |
| Mesh 服务端 Ping 16,384 | 2,489 → 1,568 | 39 → 27 | 6.40 → 4.98 | 11.07 → 8.57 |
| Mesh 回环 Ping 1,024 | 12,096 → 11,161 | 199.8 → 187.8 | 126.39 → 119.05 | 272.71 → 257.29 |

Tell 每 32 条核对实际消费顺序，无逐条业务回执。其余三条链路轮转 64 个 Role 并核对返回值。直连从分派开始，服务端从已取得的 BON 包装请求开始，回环包含生成客户端和本机 gRPC。三行是独立场景，不能相加。

**判断**。主要收益在驻留、激活和 Mesh 服务端分配。Tell 基本持平。Mesh 回环每次减少约 935 B，墙钟六轮范围为 118.8～130.4 与 117.3～132.6 µs，区间重叠，不能宣称延迟稳定改善。保留现有消息容量与每实例执行者，不为本次数据增加池化或调度层。

## 6. 边界与复查

工作区同级 `tx-artifacts/a4-f-20261218/` 留有版本摘要、探针、六轮原值、回归清单和制品关键读数，详见目录下 README。该目录独立于四仓，不参与构建。跨进程按上表选例，合启只跑 Pvp → Game 顺序，未穷举部署组合。普通与 race 覆盖针对性用例，制品为普通构建。未做云端容量、P99、长期稳定性、故障切换或全量发布验收。独立通信研判、摘流及 Fleet 继续按原计划处理。
