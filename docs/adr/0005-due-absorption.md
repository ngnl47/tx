# ADR 0005 · Due 吸收与服务装配

2026-12-20 · **已实施，[独立验收通过](../acceptance/due-absorption-da6-20261220.md)。** DA2 确定服务与资源的装配边界，DA3 确定包依赖和选择性迁移策略。批次与验收只在[实施计划](../IMPLEMENTATION_PLAN.md#due-absorption)维护。当前接入见[公开 API](../api-reference.md)，原生路径的演进记录见[迁移说明](../due-native-routing-plan.md)。[ADR 0004 的通信方案](0004-cluster-communication.md#decision)另行实施。

<a id="decision"></a>
## 1. 决策与取舍

决策时，Node 由项目装配、服务声明和 NodeSpec 重复描述，项目还需传递原生类型和接线退出确认。直接跨仓重构通信会让生成器和应用先适配 fork，再适配 tx。

采用**方案 B，先吸收，再重构通信**。把实际使用的运行时迁入 tx 主 Go 模块，按职责组织。跨仓类型与生成产物成套切换，先证明行为等价，再收敛资源所有权。复杂执行路径保留原有回归，无调用且无副作用的机制直接消除。原仓保留历史、上游版本和补丁依据，迁入代码保留[许可与版权](../../third_party/due/LICENSE)及来源版本。

| 备选 | 收益与代价 |
| --- | --- |
| 长期独立维护 fork | 可独立构建和对照上游。公共类型、嵌套模块、生成器与应用仍须配套演进，资源边界仍跨仓 |
| 整仓搬入并保留插件体系 | 初次搬迁容易核对文件。tx 将持续维护未使用的实现、隐式注册和第二套装配规则 |
| 吸收时同时替换通信 | 减少旧实现的搬迁量。若出现消息丢失、资源提前归还或停服失败，难以分清依赖切换与执行语义变化 |
| 选择性吸收 | 需短期维护迁移前后两组验证基线。以一套正式运行时交付，后续可在 tx 内按职责替换 |

<a id="assembly"></a>
## 2. Service、CMod 与 Component

> 以下记录吸收阶段的决策。SA1 首版曾采用显式构造与有序登记。[现行接线](../design.md#cmod-lifecycle)依据[声明式装配决策](0006-service-assembly.md)以每个服务实例的依赖图统一授权，切换进度见[实施计划](../IMPLEMENTATION_PLAN.md#service-assembly)。

项目选择服务并提供业务构造参数。宿主从选中服务的直接依赖求闭包，按作用域创建和回收资源。**依赖闭包决定启动什么，直接声明决定调用者能取得什么。**

| 对象 | 目标职责 | 可收敛的部分 |
| --- | --- | --- |
| Service | 一个逻辑服务声明名称、直接依赖和延迟构造函数，实例负责业务生命周期 | 用一份声明承载现有 `ServiceRegistration` 的有效信息，消除项目外层 Registration 闭包和重复规格转接 |
| CMod | 宿主管理的强类型能力。保留 `CModSpec` 的稳定身份、依赖与必要顺序。按身份和作用域去重 | `Requires` 启用前置能力，`After` 只排序已选能力。复用 Context 的具名访问方法，无需通用 `Ref[T]` 或服务定位器 |
| Component | CMod 内部选用的具体实现，父级构造、校验并负责释放 | [ComponentSpec](../../server/cmod.go) 中实际需要的校验和诊断留在能力内部，收敛重复的公开拓扑描述。不增加独立注册、依赖图或生命周期 |
| Node | 服务直接声明一次 `CModNode`，宿主按逻辑服务创建独立实例，内部接入 Cluster、分配 NID 并确认退出 | 移除项目 `NodeFactory`、`NodeSpec` 与手工 `ConfirmExit`。服务取得路由和执行能力，不取得销毁权 |

借鉴 Due 在构造时选择具体实现的做法。固定使用的 etcd、Redis、grpc-go 可直接构造。需要应用策略时由能力所有者提供窄接口，避免全局插件注册表、反射注入和按字符串查找资源。

### 五种服务的装配检验

下表列出[现有五种服务](../../../txgame/server/internal/app/registrations.go)中影响分工的依赖，完整声明以实际使用为准。

| 服务 | 直接使用的关键能力 | 作用域与约束 |
| --- | --- | --- |
| Login | Mongo、发现、发号 | HTTP 入口，单独启动无需 Cluster 或 Node |
| Gate | Cluster、发号、SID 邮箱所需的 Redis 和会话 RPC | WS、邮箱与会话由 Gate 管理，无隐藏 Node |
| Game | Discovery、Cluster、Node、Procedure、Fusion、项目用到的存储，按需启用任务队列 | Role 方法与任务处理器由 Game 装配 |
| Pvp | Discovery、Cluster、Node、Redis | KCP、房间、Tick、最终通知及销毁时机归玩法 |
| Sched | Discovery、Cluster、Node、Redis | 调度业务与任务声明归项目 |

Gate、Game、Pvp、Sched 组合时，共享一个 Cluster，分别创建 Game、Pvp、Sched 三个 Node。服务使用本 Node 已提供的定向调用或定位能力时，通过 Node 取得。若仍直接使用独立的 Cluster 能力，必须显式声明。不能从 Node 的间接依赖取得整份资源。

<a id="ownership"></a>
## 3. 资源所有权与运行时绑定

| 所有者 | 创建、借用与释放 |
| --- | --- |
| tx 进程宿主 | 选择服务，创建依赖图、根生命周期和共享能力，协调启动回滚、排水及最终释放。进程 InstanceID 与服务 GID/NID 各有作用 |
| 进程级 CModCluster | 宿主组件（当时的 `server/cmod_cluster.go`）持有[进程资源](../../modules/cluster/resources.go)，包括成员登记、Locator、正常退出记录、Mesh 及其专用连接。保留现有发现、发号、实体定位各自的键空间与生命周期 |
| 服务级资源 | Node 由宿主管理。服务管理自己的业务模块、监听和后台任务。借用方先退出，创建方最后关闭共享连接。Locator 使用外部 Redis 时只释放自身订阅与任务 |
| 项目组合根 | 负责服务选择、配置转换、业务快照、时区、任务回调与[区服目录](../../../txgame/server/services/directory.go)。仅在实际需要的组合中构造，保留共享与解除绑定的时机 |
| 独立工具 | [调度探针](../../../txgame/server/tools/acceptance/sched-probe/main.go)和[归属查询](../../../txgame/server/tools/acceptance/account-observe/ownership.go)可单独打开所需客户端并自行关闭。无需启动本地服务或登记 Node，不授予管理集群的权限 |

[项目清单](../../../txgame/server/internal/app/registrations.go)直接收集服务声明。项目参数传给实际消费者，共享业务资源按一次启动管理。区服目录由实际消费者决定是否启用，避免仅凭选中 Mongo 就启动。Gate 组合本地邮箱，Game 声明消费回调，框架负责正确的启停时点。

区分[应用的操作范围](../../../txgame/server/internal/operation/operation.go)与集群资源访问。SA2-C 已将[运行时绑定](../runtime-access.md)收归目标实例的接收入口。tx 不设置进程全局默认 Provider。去掉捕获整个 Cluster 的项目 Provider，保留强类型能力入口。消息、事务与取消上下文仍按调用传递。

保留[按闭包解析配置](../../../txgame/server/internal/config/framework.go)。先选择服务，再转换所需能力的配置，未选能力不创建外部资源。替换隐式初始化前核对 [`TX_CLUSTER_CONFIG` 多网卡与动态端口](../../../txgame/README.md#内部通信地址)、运行模式、包头、包长和日志。变更部署入口时同步调用方。WS、KCP、回放解包使用一致的配置，后一次启动不能复用前一次的可变状态。

<a id="packages"></a>
## 4. 包依赖与跨仓类型

目标职责树用于限定可见性。目录表示职责归属，删除或新建包以实际依赖为准。

~~~text
tx/
├── server/                       服务声明、CMod、受限能力访问
├── modules/{actor,cluster,gate}/ 业务和生成代码使用的执行、寻址与接入契约
├── modules/{msgq,rpc,control}/   SID、业务 RPC 与独立运维入口
├── client/、protocol/            客户端接入、握手与公共协议
└── internal/
    ├── framework/                私有装配、依赖排序与关闭协调
    ├── cluster/                  实例、路由、登记、定位及其适配
    └── transport/                连接、DRPC、Mesh 及底层实现
txgen/                            生成输入、模板、夹具和完整生成包编译
txgame/                           服务选择、项目资源、业务策略与服务端产物
txbot/、txclient/                 客户端接入与协议互通
txe2e/                            正式制品编排、取证与判定
~~~

遵守[层级基线](../architecture_audit_standard.md#依赖层级基线)。应用依赖公开契约，宿主组合实现。底层包和私有装配内核不反向依赖 `server`，tx 不依赖示例或生成工程。可独立使用的客户端无需启动服务端运行时。保留必要的内部可见性，避免公开原生构造器、连接池和关闭句柄。

[原生 Context](../../../due-for-tx/cluster/node/context.go) 包含包内方法，[协议模板](../../../txgen/gen/templates/protocol.go.tmpl)和 [Actor 模板](../../../txgen/gen/templates/actors.go.tmpl)迁移前直接使用 Kind、投递及 Mesh 类型。包路径变化会改变类型身份。生成代码只能引用 tx 公开契约，不能导入 `tx/internal`。成套更新模板、夹具、生成物和消费方，禁止手改生成物或让新旧内核长期并存。

**构造代码随私有类型迁入。** [DA4-C](../acceptance/due-absorption-da4-c-20261220.md) 已将原生 Node 的构造、开放和释放收归 tx 宿主（当时的 `server/cmod_node.go`）。DA5-A 接管进程资源。DA5-B 删除项目持有者和工厂，宿主自动接线退出确认。项目只提供[通信配置与策略](../../../txgame/server/internal/config/framework.go)。若先隐藏实现、稍后再迁移工厂，跨仓编译就会中断。切换时将必须访问私有类型的构造与释放代码一起移入 tx，应用传递配置和策略。先保持原选择、创建次数和启停时机，再由宿主统一推导声明和资源作用域。无需过渡用的公开原生构造器。

底层专属断言随实现迁入 tx。txgen 保留通过生成包验证的路由来源、接入权限、分派和错误交付，应用验证真实接线。不为[原生测试夹具](../../../txgen/tests/testdata/native/origin_entries.go.txt)扩大正式接口。

<a id="scope"></a>
## 5. 迁移与删除条件

以[实际入口和 fork 回归](../due-fork-retention.md)及[通信保留清单](0004-cluster-communication.md#retain)为依据。Go 包被编译只能证明存在依赖。还需核对初始化副作用、构建标签、嵌入资源、配置、测试和工具。

| 分类 | 取舍与删除条件 |
| --- | --- |
| 无需迁入 | 未用插件、示例、发布设施及隔离原型。确认没有安装实例和有效副作用后，连同 Cache、Lock、EventBus 空关闭入口一起剔除。tx 的 JetStream 任务独立保留 |
| 直接替代 | 静态选择替代通用插件登记，确定性数据替代测试专用随机工具。已有共享日志输出接管等级、来源、身份及 panic 堆栈后移除重复后端。须保留有效断言和并发安全 |
| 等价迁入后收敛 | 先保留 Actor、Gate、Node、客户端、网络握手、缓冲、登记定位、任务等待、有效配置和 Container 关闭语义。依赖接管并完成针对性回归后再清理全局状态和装配转接 |
| 留到通信正式重构 | DRPC 收发、回执及请求关联，Mesh、定向解析和服务端接线按 [ADR 0004 删除条件](0004-cluster-communication.md#remove)逐项替换。保留 Control、SID/Ack 与可靠任务各自的完成语义 |

Node 的 `Invoke`、Tasker、`goid` 以及未用负载均衡策略仅列为删除候选。证明无有效调用方并覆盖相应退出路径后才删除。保留异步任务等待及 `direct://NID` 所需的解析与成员更新。无需为本次吸收改写通用任务池。

<a id="lifecycle"></a>
## 6. 启停与数据安全

沿用[启动路径](../../internal/framework/server.go)和[关闭契约](../engineering-conventions.md#ec-08)。下图记录 Due 吸收完成时的顺序。此后 [SA4-C](../IMPLEMENTATION_PLAN.md#sa4-c) 将退出证明与业务登记撤销前移至 Drained 之前，现行顺序见[统一关闭进度](../design.md#shutdown-progress)。

~~~text
选择服务 → 求依赖闭包 → 转换并验证配置 → 按依赖启动 CMod
  → 项目绑定 → 初始化服务并登记路由 → 开放通信 → 服务就绪 → 启动任务消费

关闭新准入 → 等任务消费回调 → 封闭 Actor 准入并等待已开工工作
  → 等服务后台任务和完整 Node.Close → 等已接纳 Procedure 与 Submit
  → 服务 Flush → CMod 最终写回 → 服务 Stop → 满足条件才 ConfirmExit
  → 等根任务实际退出 → 解除项目绑定 → 按依赖逆序释放
~~~

- 未开工普通 Tell 可丢弃，Call 仍须结算。已开工 Handler、事务内部嵌套及待写数据必须收尾。保留 Gate 断开清理、邮箱停止与绑定释放的顺序，以及 Pvp 最终通知依赖的连接。
- [进程关闭](../../internal/framework/shutdown.go)由宿主直接协调。[DA4-D](../acceptance/due-absorption-da4-d-20261220.md) 已移除 Container。一次关闭共用总期限，Run 加入已有任务时须等实际返回。排水或写回失败保留所需依赖，有限重试仅针对未确认项。注销错误须上报，不重复注销。
- [正常退出确认](../../internal/framework/shutdown.go)要求正常启动、正常排水、无致命错误且此前收尾成功。确认按 NID 登记，后续注销结果单独核对。成员缺席不授予接管权，保留[原子首次绑定与条件清理](../actor-placement.md)。
- [同步 Fusion](0001-fusion-storage.md#layout)以数据 Redis 确认变更、修订及 Dirty Index 为提交边界。任务发布、消费 Ack、正常退出确认均不能证明 MongoDB 已写回。迁移保持原键空间、租约、条件清脏和恢复路径。

吸收不扩展到 Actor 回收、Fleet、灰度、协议替换、存储改造或完整的故障隔离重构。现存缺陷与迁移回归分列，按[实施计划的阻塞条件](../IMPLEMENTATION_PLAN.md#da6)判断交付。
