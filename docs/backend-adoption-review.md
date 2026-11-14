# 成熟游戏后端替代方案

2026-11-14，初评。当前验收基线与未决问题见[里程碑](IMPLEMENTATION_PLAN.md)。本方案用于决定先深入哪个后端，尚未形成生产选型。

## 先决定谁运行游戏

**直接接入的前提是个人开发者能够使用公开版本自行部署目标拓扑，商业发布和运行所需能力均无需购买软件授权、订阅或指定托管服务。** 逐项核对拟使用的版本和组件。云主机、数据库等基础设施成本单独估算。商业游戏采用案例用于判断成熟度。

按能力选型：优先复用符合部署条件的公开实现；有成熟替代时比较替代；仅对仍缺少且业务必需的契约参考设计、自行补齐。集群底座首先比较 due 与 Pitaya v2，有状态世界另看 GoWorld。排行榜等独立业务功能放到最后评估；其中可考虑 Nakama OSS，付费集群能力仅作参考。tx 的已有价值是可执行的业务用例和已验证的语义；四个标准节点、现有传输拓扑、每个 CMod 的方法签名都可以列为迁移成本，由业务判断是否值得保留。

| 候选 | 如何实际使用 | 最可能移交的职责 | 采用前必须回答 |
| --- | --- | --- | --- |
| due | 直接评审 Gate、Node、Node Proxy 及 registry 公开接口。另一条可独立核对的路径是仅引用注册发现等公开模块。 | 网关、节点消息路由、成员发现和进程组合。若 Gate/Node 承接收发，则对应 tx 的发送器、连接池和发现适配有明确的退役候选。 | 公开 `Deliver/Push` 的返回点、顺序、断连恢复能覆盖哪些业务要求？若仍须在外面维护整套 tx 路由与队列，采用收益需要重算。 |
| Pitaya v2 | MIT 开源集群框架，官方示例由 frontend connector 和 backend room 经 etcd 发现并用 gRPC 通信，也提供 NATS RPC。 | 可与 due 逐项对照网关、成员发现、跨节点 Handler 与推送，复用团队熟悉的基础设施。 | 对同角色顺序、普通投递的返回点及恢复回放，逐项查公开 API 和代码；商业部署规模仍待核验。[集群示例](https://github.com/topfreegames/pitaya/tree/955929e76f2dcf8dd049c2c8fcb5a58999f80f5e/examples/demo/cluster_grpc) · [项目与许可](https://github.com/topfreegames/pitaya) |
| GoWorld | 由 Gate 接客户端，Dispatcher 定位并转发，Game 承载 Entity 和 Space。将一种玩家实体和一张世界地图映射到引擎，比较空间内访问、跨空间 RPC 与兴趣区域广播。 | txgameslg 的实体寻址、世界内实体共置及广播；可能连带替换 Gate 和现有部署单元。 | 玩家离开 Space、世界卸载或进程重启时，谁拥有数据和最后一次存档？Dispatcher 部署、客户端改造、维护和真实商用证据是否满足项目要求？ |
| Nakama OSS（最后评估） | 集群底座与有状态世界评审完成后，再按独立业务需求比较服务 API。 | 两组示例的排行榜沿用 Redis ZSet 排序、Hash 记录 RoleID 对应的排序成员，Lua 原子更新两者并裁剪榜单。 | 若现有模块出现明确缺口，再比较 OSS 能力、数据迁移和新增服务的运维成本。 |

**Nakama 的授权与持续维护风险。** 已核对版本采用 Apache-2.0，允许遵守许可条件的免费商用和自托管。未来版本改变授权不会追溯撤回既有版本的版权许可；固定版本仍需承担安全修复、升级和数据迁移成本。官方把多节点集群列为 Enterprise 能力。需要该能力的场景只参考其设计；独立 OSS 功能可进入直接采用评审。复制或修改上游代码时应按许可证履行分发义务。[版本许可证](https://github.com/heroiclabs/nakama/blob/73ad9c15d64e75eba241a80211ba1adb94019010/LICENSE) · [Apache-2.0 正文](https://www.apache.org/licenses/LICENSE-2.0)

《Mr Autofire》和 Whatwapp 的案例用于了解工作室如何在成熟后端之上组织业务。[开源仓库](https://github.com/heroiclabs/nakama) · [Enterprise 集群](https://heroiclabs.com/nakama-enterprise/) · [Lightheart 案例](https://heroiclabs.com/blog/lightheart-case-study/) · [Whatwapp 案例](https://heroiclabs.com/blog/whatwapp-case-study-part-2/) · [版本与基准](https://heroiclabs.com/docs/nakama/getting-started/benchmarks/) · [Go 扩展入口](https://github.com/heroiclabs/nakama/blob/73ad9c15d64e75eba241a80211ba1adb94019010/sample_go_module/sample.go)

due 作者公开了《捕鱼大神》等商业实战项目说明，运行规模、运营周期和第三方工作室上线情况仍待核实。GoWorld 官方材料能核验 Gate/Dispatcher/Game、Entity/Space、AOI 与演示工程；本次未核实具名商业上线项目。进入生产候选前应补查对应版本、维护窗口、故障修复渠道和可核验的使用方。[due 项目说明](https://github.com/dobyte/due-fishing-desc) · [GoWorld 官方仓库](https://github.com/xiaonanln/goworld) · [官方包职责](https://github.com/xiaonanln/goworld/wiki/GoWorld游戏服务器引擎目录结构)

**due 的接入限制已经能从源码确认。** 本地核对版本为 `2247a3d`。Gate/Node 的批写实现在 Go 的 `internal/transporter/internal/drpc`；外部项目可使用 Node 的 `Proxy.Deliver/Push`，公开的 Mesh gRPC Transporter 另有 `NewClient/Call` 契约。直接引入后者不能取得前者的发送队列。该快照的主模块和 gRPC 子模块均声明 Go 1.27.0，tx 当前声明 Go 1.26；正式比较应先选兼容发布版，或明确升级两组工程的构建成本。[批写实现](https://github.com/dobyte/due/blob/2247a3dac9131748638ebf764d9b21e03b430e17/internal/transporter/internal/drpc/client_conn.go) · [Node 公开入口](https://github.com/dobyte/due/blob/2247a3dac9131748638ebf764d9b21e03b430e17/cluster/node/proxy.go) · [Transporter 契约](https://github.com/dobyte/due/blob/2247a3dac9131748638ebf764d9b21e03b430e17/transport/transporter.go) · [due 模块版本](https://github.com/dobyte/due/blob/2247a3dac9131748638ebf764d9b21e03b430e17/go.mod)

## 按 tx 现有分层判断替代范围

层级沿用[设计职责树](design.md#包结构与依赖方向)。下表是待验证的替换方向；只有应用改走上游入口、原路径可以删除，才计为减少维护。

| 层级与现有代码 | 优先交给上游 | tx 的保留条件及迁移影响 |
| --- | --- | --- |
| L0 · protocol、meta、change、storage 契约 | 采用平台原生协议、序列化和对象版本时，删去对应旧协议与变更表示。 | txgen 的类型化业务消息、GD 定义及配置可独立评估。若原生 SDK 已覆盖协议，客户端和生成器一起迁移，避免同时维护两张协议表。 |
| L1 · etcd、Redis、Mongo 等适配 | 优先使用宿主已有驱动、注册组件和连接管理；现有 tx 也已依赖成熟驱动。 | 只有仍承担槽位条件更新、GD 持久化或外部存储的接口需要保留适配。替换存储后端时单列应用数据迁移与回滚成本。 |
| L2 · RPC、Discovery、Actor、Agent、MsgQ | due 优先核对网关、节点 RPC 和成员注册；GoWorld 核对实体与空间路由。 | 成员 Watch 与业务分组归属是两个问题。另列同角色顺序、SID/CID 独占、Ack 裁剪与重连回放。候选支持即可删除对应 tx 实现；有缺口则说明是业务必需、可调整，还是能用小扩展补齐。 |
| L2 · Procedure、EntityCache、WriteBack、Fusion、可靠任务 | 比较宿主原生数据写入、版本冲突和恢复能力；可靠任务可继续使用现有 JetStream。 | 用一次跨实体失败回滚和一次独占 World 排水存档判定等价性。每份可变数据只设一个权威写入者。若示例只需原生存储，允许整组退役；不能仅凭两边都有“事务”就认定可替换。 |
| L3 · Bee、Ant、CMod、Provider、进程装配 | 一个部署方案由一个宿主管理启动、停止、发现和连接。 | 按 txgame、txgameslg 各自的调用保留必要入口；只有实际需要隔离的政策才留在各自门面。采用宿主后避免重复启动或排水。 |
| L4 · 标准节点与应用接入 | 通过费用筛选且能交付整项的上游能力可直接使用，首轮聚焦账号接入、房间、网关及相应 SDK。 | 应用保留选角、独占借号、分服合服、赛季选 World、奖励规则等业务决策。逐项核对登录/UI、现有数据和发布脚本的迁移量。 |

## 首轮比较及交付物

1. **先对照一条共同业务链。** 取 txgame 的账号选角、角色请求、Notify→Pong 和断线恢复。分别画出 tx 现状、due Gate＋Node 和 Pitaya Connector＋Backend 公开接口的时序，标出接纳、完成、排序与状态归属。单列能直接删掉的 tx 包、要改的 txgen 输入/产物和两端调用。原 Session 回放若只能靠再造 MsgQ，交给产品决定是否保留这项体验，再算替代收益。
2. **再对照有状态样例。** 从 txgameslg 的主服归属、直接进入 World、Role→World 及排水后恢复中各取一次真实调用。分别核对 due 的节点绑定与 GoWorld 的 Entity/Space，由谁定位实体、持有运行状态、保存并恢复。针对同主服共置和大世界独占恢复分别给出可用 API 或缺口。
3. **提交采用或淘汰意见。** 每条直接接入候选先记录目标部署所需组件及其授权依据，通过费用筛选后，再列可直接依赖的公开版本、可删除的模块、保留的增强、所需客户端/数据迁移、部署单元、授权与升级成本、商用证据等级。允许全平台采用、只用一个组件，或两个示例作不同选择。若只能复制私有实现或长期维护两套权威状态，说明其代价后再决定。
4. **选定候选后再决定验证。** 先用上述业务链核对行为，再决定是否安排同配置的真实客户端容量验收。保留万连 20/50、180 秒、完整计划分母、上下行 ≥99.99%、各客户端 P99 <60 ms、零队满丢弃、顺序和最终 Ack 清零；采用不同会话模型时，先记录获确认的契约变化。上游 TPS、Go 内部闭环和真实客户端成绩分别列示。
