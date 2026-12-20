# DA5-B · 服务声明与能力访问验收

2026-12-20，`feature/due-absorption`，Go 1.27.0，darwin/amd64。按 [ADR 0005](../adr/0005-due-absorption.md#assembly) 收敛服务声明。本次未调整通信协议、生成模板、部署配置和实体绑定等待计数。

## 声明与资源

[服务声明](../../server/service.go)只保留 Spec 和 Factory。[Builder](../../server/builder.go)按服务名展开唯一的 Node 依赖，自动接入[进程级 Cluster](../../server/cmod_cluster.go)。删除 ServiceRegistration.Node、NodeSpec、NodeFactory、NodeIdentity、NodeConfig 和项目 Cluster Provider。实际身份、监听地址和退出确认由 [Node 宿主](../../server/cmod_node.go)负责。测试按同一配置独立打开观察者，避免把被测宿主的生命周期交给夹具。

```text
五种服务清单 → 选择服务 → 求依赖闭包 → 转换本次配置
   Cluster 按进程创建 → Node 按逻辑服务创建
   → 服务 Factory / Init → 开放通信 → 服务启动与任务消费
```

| 服务声明 | 可以直接借用 | 宿主行为 |
| --- | --- | --- |
| 仅 CModNode | 本服务的 Node | 自动打开共享 Cluster，直接读取 Cluster 会在装配时失败 |
| 仅 CModCluster | 成员发现、Locator、定向调用等借用视图 | 无隐藏 Node，不能取同进程其他服务的 Node |
| 两者均声明 | 本服务的 Node 与共享 Cluster | 所有权仍在宿主 |
| 两者都未声明 | 两者都不可取 | 其他服务的依赖不会扩展访问权 |

[项目清单](../../../txgame/server/internal/app/registrations.go)删除外层 Registration 闭包和 Assembly。每次启动通过 app.Build 创建新清单，项目自定义组合可在 Catalog.Build 前调整直接声明。配置快照与运营时区在构造时交给消费者。Login 和 Game 首次使用时打开[区服目录](../../../txgame/server/services/directory.go)，共用同一绑定，退出或启动回滚时解除。Gate 组合内嵌邮箱，直接报告已经完成的注销错误。Game 将可靠任务绑定到本服务实例。项目统一选择同步 Fusion Procedure，服务依赖决定是否启动。

[配置转换](../../../txgame/server/internal/config/framework.go)只在闭包命中时交付 Cluster 配置、Node 正文解码和按服务绑定的失败观测。txgame 正式节点显式启用 Discovery。Cluster 的 After 只在 Discovery 已选中时排序，独立宿主可仅用集群登记和随机 NID。内部监听由现有部署配置决定，删除旧工厂的单服务地址覆盖。独立探针仍自行管理 Owner。

## 回归结果

使用专用回环 etcd、Redis、Redis Save、MongoDB 和 NATS。应用测试在临时副本中只替换 debug 与测试固定回环端口。以 `GOWORK=off GOPROXY=off` 运行普通及 race。按包路径和顶层用例名去重，子测试、重复运行和生成子进程不叠加。

| 范围 | 普通 | race |
| --- | ---: | ---: |
| tx 的 server/...、internal/framework、modules/cluster、modules/actor/... | 189 | 189 |
| tx 内核关停、Fusion 事务回滚、调度排水、退出及 Save 恢复 | 5 | 5 |
| txgame 装配、配置、路由、写回、服务、相关模块、进程入口及探针 | 175 | 175 |
| txgame 正式业务、任务及集成 | 35 | 35 |
| txgen 六项生成接入测试 | 6 | 6 |
| 合计 | 410 | 410 |

两轮通过集合一致。JetStream 消费进程和 Gate 崩溃子进程入口直接枚举时跳过，父用例均通过。txgen 另用临时 Go overlay 去掉五处测试驱动强制附加的 race 参数，核实真正的普通子进程。六个生成子包均实际执行。手写夹具通过原版本 go-redis 清理本轮 NID 的无过期退出标记，txgen 将该依赖改为直接依赖。定向 go vet、txgen 的 go mod tidy -diff、四模块 `go test -run '^$' ./...` 编译检查通过。

- [能力访问](../../server/node_test.go)验证双向越权拒绝、未选能力配置隔离、不同选择和声明顺序、启动回滚。节点的原生实现与协议未改。
- [组合回滚](../../../txgame/server/tests/integration/server_runtime_test.go)在 Gate、Login 和 Game 初始化后让后继服务故意失败，再在同进程以新清单启动三种服务，确认目录和运行时绑定可以重建。
- [关停与归属](../../server/node_location_shutdown_test.go)在服务收尾后取消本轮关闭上下文，实际退出确认写入失败时保留依赖，下一轮成功。该用例及 Hang 登记失败、[内核 Fusion 关闭](../../tests/kernel_shutdown_test.go)各重复五轮 race。关闭等待仍保留 Redis 权威归属。
- [Gate 注销](../../../txgame/server/services/gate/shutdown_test.go)从服务自身读取关闭结果，验证注销错误与最终写回失败可同时返回，重试不重复注销。
- [Actor 准入测试](../../server/actor_call_test.go)首次回归出现 endpoint not found。重复运行确认共享 Watch 尚未看到 Work。测试在创建 Gate Link 前等待同组快照出现目标 NID 和 Work，业务命令仍只发一次。普通和 race 各重复 80 次通过。未增加运行时重投。

## 真实进程

用最终 server 普通及 race 制品分别启动以下四种部署。核对实际监听、成员与 Redis 订阅。Login 在 DUE_ETC 缺失时返回 HTTP 200，Gate 在 Node 和 Mesh 地址不可绑定时完成 WebSocket 101。

| 服务 | Cluster 数 | 内部成员监听 | Locator 订阅数（Node / Gate） |
| --- | ---: | ---: | --- |
| Login | 0 | 0 | 0 / 0 |
| Gate | 1 | 1 | 1 / 0 |
| Game | 1 | 2 | 1 / 1 |
| Gate、Game、PVP、Sched | 1 | 7 | 1 / 1 |

组合部署三个 Node 身份独立，与 ServiceNodeID 一致。共八次 SIGTERM 均退出 0。监听、订阅、进程发现与集群成员全部清空，运行期间不存在的正常退出标记在退出后逐个核实。

**证据边界。** 联测观察到进程 Discovery 标为 Running 后 Gate 可能仍未登记。[原有启动顺序](../../internal/framework/server.go)先 MarkRunning 再执行服务 Start。本轮同时等待启动成功日志并核对实际监听和登记，不用单次 Running 观测推断完整就绪。保留该顺序，后续全局状态核对时区分这两个时点。未重复 DA4-D 空目录全量导出、Linux 制品矩阵、容量压测或 600 秒回写。
