# DA5-A · Cluster 与 Node 资源接管验收

2026-12-20，`feature/due-absorption` 工作区。Go 1.27.0，darwin/amd64。本轮只调整进程资源和服务借用边界，沿用 [ADR 0005](../adr/0005-due-absorption.md#ownership) 的装配顺序和通信协议。

## 资源作用域

ClusterModule（当时的 `server/cmod_cluster.go`） 实现现有 CMod 接口。项目按一次 Build 登记一份配置，依赖闭包选中后宿主才打开 [Owner](../../modules/cluster/resources.go)。每个需要 Node 的服务由 nodeCMod（当时的 `server/cmod_node.go`） 单独管理身份、监听、准入与销毁。直接使用集群能力的服务与 Node 工厂分别声明依赖。服务只拿到借用视图，无法关闭底层资源或登记正常退出。独立工具仍自行打开并释放自己的 Owner。

```text
Discovery
  └─ Cluster（进程共享）
       ├─ Gate 借用定位与定向调用，独立管理接入和邮箱
       ├─ Game  → Game Node
       ├─ PVP   → PVP Node
       └─ Sched → Sched Node
```

项目装配（[DA5-B](due-absorption-da5-b-20261220.md) 已迁移）仍将借用视图、解码和失败观测交给工厂，并接线正常退出回调和 Gate 注销错误。未扩展 Context，未改变服务 SPI。移除项目 Provider、合并服务声明及按直接依赖限制强类型访问归 [DA5-B](../IMPLEMENTATION_PLAN.md#da5)。

## 三种真实进程

使用隔离的 etcd、Redis、Redis Save、MongoDB 和 NATS。用最终接线分别构建 server、sched-probe 和 account-observe 普通与 race 制品，六份均经 `go version -m` 核对无旧仓依赖。未使用日常数据与固定端口。

| 启动选择 | 两轮实测 | Redis 定位订阅数（node / gate） |
| --- | --- | --- |
| Login | 指向不存在的 DUE_ETC，HTTP 200。无集群 Gate、Node 或 Mesh 成员，仍按需使用服务发现 | 0 / 0 |
| Gate | 指定无法绑定的 Node 和 Mesh 地址，WebSocket 101。只登记一个 Gate | 1 / 0 |
| Gate、Game、PVP、Sched | 一份进程登记，一个 Cluster，1 Gate、3 Node 和 3 Mesh 共 7 个独立内部监听。三个 NID 与各自 ServiceNodeID 一致 | 1 / 1 |

[接入隔离回归](../../../txgame/server/tests/integration/server_runtime_test.go)覆盖缺失和不可用配置。[组合业务回归](../../../txgame/server/services/tests/gamecluster/formal_business_test.go)另核对三个工厂取得同一资源指针、各自 NID 不重复、停止后不再出借资源及 Mesh 拒绝借用。

独立 sched-probe 先查询服务，再按 NID 查询与登记 `rank.inspect`。Server 1001 的任务产生 executionID 并进入 done，account-observe 核对同一 Game 归属。两轮共六次 SIGTERM 均退出 0。服务发现和成员登记、监听及订阅均清空，组合部署三个 NID 均有正常退出确认，已建立的 Sched 和 Game 权威归属仍在。

## 关闭和失败路径

正常路径沿 [Server 关闭流程](../../internal/framework/shutdown.go) 执行。

```text
关闭准入 → 解除本地绑定等待，等待已开工任务和关闭回调结束
         → 必要写回和服务收尾 → 按 NID 确认正常退出
         → 等根任务实际退出 → 逆依赖销毁 Node 与 Link
         → Cluster 关闭 Mesh、Locator，再释放专用 Redis 和 Registry
```

- [Locator](../../internal/cluster/locator/watch.go) 原先在停止和积压同时可读时，Next 可能继续交付正常事件。[复现用例](../../internal/cluster/locator/watcher_close_test.go)在真实 Redis 订阅上向两个观察者排入同一事件，停止其中一个。修复后由观察者自身的取消上下文同时承接单独停止和组取消，选中事件仍检查有效性。另一个观察者保持原订阅，最后一个退出等待共享任务结束。覆盖父任务取消、断开重订阅、无新事件唤醒和借用客户端仍可用。
- [Registry](../../internal/discovery/membership/registry_test.go) 覆盖共享快照、阻塞读取和退出等待。[Link](../../internal/cluster/link/link_test.go) 断开五条连接之一，等重连发出握手但不回包，关闭后对端观察到重连和另外四条连接均断开。[独立 Owner](../../modules/cluster/resources_test.go) 验证借用视图不暴露关闭权。
- [Node 退出顺序](../../server/node_location_shutdown_test.go)验证等待取消、最终写回及确认失败时保留依赖。[写回子进程](../../../txgame/server/internal/writeback/process_shutdown_test.go)覆盖正常、恢复与失败耗尽。另跑 Fusion 排水、退出恢复、Save 恢复、内核关闭和事务回滚五项。解除绑定等待只影响本地关停，正常退出标记也不能证明异步 MongoDB 保存完成。

## 统计口径

`GOWORK=off GOPROXY=off`，`go test -mod=readonly -count=1` 及对应 `-race`。应用集成用临时副本，仅将 debug 配置和测试中的固定外部地址换为回环隔离端口。按包路径和顶层测试名去重，两轮通过集合相同。

| 范围 | 普通 | race |
| --- | ---: | ---: |
| tx 组件、Cluster、Gate、Link、Node、Locator、DRPC、Mesh | 84 | 84 |
| tx Registry 专用 etcd | 5 | 5 |
| tx server、framework、Actor | 185 | 185 |
| tx 持久化专项 | 5 | 5 |
| txgame 装配、配置、路由、写回、五种服务、入口与探针 | 165 | 165 |
| txgame 正式业务、任务和集成 | 34 | 34 |
| 合计 | 478 | 478 |

首次缺少 TX_REDIS_ENDPOINT 和 TXGAME_LOGIN_MONGO_TEST_URI，补设后分别重跑 Fusion 回滚与 Login 号段两项，已计入。TestJetStreamConsumerProcess 和 TestNetworkCrashChild 仅由父测试启动，直接枚举时跳过，父测试均通过。定向 go vet 通过。未重复全量生成、Linux 制品矩阵、容量压测或 600 秒自然回写。
