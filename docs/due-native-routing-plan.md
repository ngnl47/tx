# Due 原生路由主线实施计划

**历史记录。** 本页保留 N2、N3 及 v2.6.8 时期的职责和证据。2026-12-20 已通过 [DA6 无旧仓验收](acceptance/due-absorption-da6-20261220.md)。当前接入以 [API 参考](api-reference.md#服务级-node-装配)和 [ADR 0005](adr/0005-due-absorption.md)为准。

## 当时的契约

### 职责与装配

```text
Due
├── Container / Component         # 组件运行与关闭
├── Gate node                     # 客户端连接、原生收发与用户绑定
├── Registry / Locator            # 成员、UID 与服务 Node 的绑定
└── Node / Route / Actor          # 服务路由、原生邮箱与串行分派

tx
├── server/                       # L0～L4、CMod 按需组合，进程级关闭
├── modules/actor/{call,lifecycle,location}/
│                                 # Call 结果、原生实体创建/销毁、归属准备与退出确认
├── modules/msgq/                 # Gate 内嵌 SID 邮箱、Ack、回放与预算
└── GD / Procedure / EntityCache / WriteBack / Fusion
                                  # 数据访问、事务、快照和持久化边界

txgame/server/services/
├── login/                        # HTTP 认证、角色列表、Gate 选址与签票
├── gate/                         # 固定 WebSocket、登录控制与 SID 邮箱接线
├── game/                         # Account/Role 等业务与建房编排
├── pvp/                          # Room 业务实例与玩家进入/离开
└── sched/                        # 定时业务与可靠任务调用
```

每个逻辑服务自行装配一个服务级 CModNode；Game node 与 Pvp node 合进程时仍是两个 Node，跨 Node 统一走 Due。Login 不创建 Node；Gate node 不创建隐藏 Node。共享资源按需创建、只登记一次，排水以进程为单位。

### 玩家接入与 SID

<a id="n2-w"></a>
玩家 Gate 固定单个 Due WebSocket Server。配置 `services.gate.listen`；公开端点 `gate.websocket` 由部署注入当前实例的对外地址，不枚举集群。Login 不接受 transport 选择。

```mermaid
sequenceDiagram
    participant C as 客户端
    participant L as Login
    participant G as Gate node
    participant N as Game node
    participant R as Role actor
    C->>L: 认证、查询角色列表
    L-->>C: 账号接入票据及 Gate 地址
    C->>G: WebSocket / AccountAuth
    G-->>C: AccountReady
    C->>G: 建角或一次 RoleLogin
    G->>N: AccountActor 校验；确定实际宿主并准备角色
    N->>R: 创建或复用原生 Actor
    N-->>G: 角色准备结果
    G-->>C: Ready（SID、角色恢复凭据）
    C->>G: 业务 Route
    G->>N: Due 原生定位与分派
    N->>R: Context.Next 按 UID 查已有 Role
    R-->>G: Due Response / Push
    G-->>C: SID 邮箱 → 当前连接 pump
    C->>G: 累计 Ack，裁剪邮箱
```

建角是显式业务操作，不在签票时预分配角色。AccountActor 负责账号侧两阶段建角，成功后客户端走一次 RoleLogin；Login 不参与会话邮箱管理。

SID 是逻辑会话，CID 是本 Gate 的物理连接。同 Gate 同 SID 短断可按最后 Ack 回放；迟到下行仍归原 SID，旧 CID Ack 不裁剪新接入。Gate 重启或邮箱溢出后旧 SID 拒绝恢复，重新登录并从业务快照和订阅恢复。

集群业务单播、广播、组播和频道下行统一进入 SID 邮箱。无 SID 时单播/订阅拒绝、批量跳过，不回退 socket；Gate 本地登录控制响应可直接发送。订阅随 SID 生命周期保留和清理。

单 SID 硬上限为 1024 条／1 MiB。在线慢连接与短断会话共用 Gate 实例预算；提前回收任务扫描最大积压 SID，Ack 已降低占用则取消回收。淘汰不能影响其他健康 SID。生产预算值由部署校准，不在本阶段寻找最优值。

进程统一使用 `runtime.packet.bufferBytes`，沿用 Due 正文上限语义，Gate 和业务 Node 共用。WS 使用原生 packet.Read 与 Queue.Write 限时等待；客户端每条 WS 消息发送一个 Due 数据帧。SID 累计邮箱预算与单帧限制互不替代。

### 四条业务路径与两种绑定

必须保留 client→Gate node→Game node、client→Gate node→Pvp node、Game node→Pvp node、Pvp node→Game node。Pvp node→Gate node→client 使用同一 SID 下行链。

```text
Role actor 校验建房意图
  → 选择 Work 状态的 Pvp node
  → 为新 RoomID 建立实体归属
  → 内部 RPC 创建 Room 业务实例及 Room actor

进入房间
  → Role actor 业务编排 → 已选 Pvp node 校验实例与资格
  → 玩家 UID 绑定 Pvp node（BindNode）
  → 玩家 UID 绑定 Room 本代实例（Actor.Bind）
  → 后续客户端 Route 经 Gate node 直达 Pvp node
  → Context.Next 分派到 Room actor

离开/换房
  → 清理对应玩家绑定，不删除其他新绑定
  → RoomID 实体归属与玩家进入绑定分别管理
```

内部实体调用按目标 UID/RoomID，不借客户端玩家绑定确定业务实体。进入、离开和普通操作不因缺失归属或房间过期而重新建房。建房失败或结果未知不换宿主重投。

### 归属与生命周期

实体 UID 全局不重复；Locator 使用 Due 原生 `(UID int64, ServiceName)`。Actor Kind 区分本地 Actor 类型，不增加另一套分布式目录。同 UID 的不同 Kind 可在同一服务 Node 上绑定；不按 MainServerID 强制共节点。同机和跨机使用同一业务流程。

- Account／Role 多入口首次归属由 `BindNodeIfAbsent` 原子决定，调用方使用获胜 NID。
- Room 新 ID 由唯一建房方使用原生 BindNode；候选按逻辑服务与 Work 状态筛选。
- 有绑定就使用已有宿主，不因扩容或成员暂时缺席重新散列。
- 旧 NID 已摘除且有正常退出确认，才按旧 NID 条件清理并重新选择；无确认、查询失败或暂时不可达则返回错误，不自动接管。
- Gate 缓存旧端点不存在时，发送前条件清缓存并有限重定位一次；发送后不重投当前请求。
- Role actor 按需创建，驻留至 Node 关闭；SID 结束与离线内部调用完成不触发 Role actor 回收。
- Room actor 按业务结束显式销毁；过期/不存在实例拒绝并清理无业务承接的通信 Actor。业务实例的 Tick、结果和结束由应用负责。

### 数据与关闭

Procedure 保留失败回滚与存储原子性契约，EntityCache、WriteBack、Fusion 各守现有边界。不同实体所有者之间不因碰巧同机直接修改对方 GD。JetStream 可靠任务与普通 Tell 分开，不在本批展开分布式事务设计。

```text
进程停止新工作准入
  → 各服务关闭 Hook / Due Node.Close
  → ReleaseNodeBindings 只释放本地绑定等待
  → 等待完整 Close（已开始 Handler、原生任务结束）
  → 数据所有者最终写回：总期限内有限重试
  → 成功后登记正常退出确认
  → Destroy 摘除成员，关闭共享存储依赖
```

普通 Tell 尚未开始的消息允许停服时丢弃，不重投；已开始 Handler、已接纳 Procedure 与待写数据必须排水。Container 等待超时不代表原 Hook 已退出，存储依赖保留到收尾结束。最终失败记录具体错误并非零退出，不假报退出确认。

### 范围约束

当前只维护 txgame/txclient 作为活动示例；Room 用于验证场景机制，不宣称已经验证长期大世界运行和持久化恢复。容量筛选与预占、txbot、PVP KCP 直连、txgen Protobuf 输出、GM、K8s 部署及异常崩溃自动接管均不属于 N2/N3 本次授权。

Due fork 仅保留[当前清单](due-fork-retention.md)中有真实调用或明确缺陷依据的改动；新增范围须先确认。不保留兼容层或双轨运行。

## N2 验收表

**状态：已收口（2026-11-28）。** 已归并有效断言、既有结果和适用构建，完成文档引用核对；本次未重新运行测试。N3 普通包与专项的当前结果见下表，不继承首轮失败状态作为最新结论。

以下为已取得的分批证据索引，不表示本轮重跑或 N3 完成。现行测试路径以仓库代码为准；日期记录中的耗时只属于对应构建。

| 状态 | 能力与验收边界 | 有效证据 |
|---|---|---|
| 已完成 | txgen 原生 Route、Actor 登记与 Call/Tell 生成；整包编译、取消和顺序 | [正式运行时回归](acceptance/due-n2-capability-evidence.md)、[驻留与生成回归](acceptance/due-native-resident-20261127.md) |
| 已完成 | WS Login、显式建角、选角、双 Gate、容量及正常退出 | [WS 正式包验收](acceptance/due-ws-only-20261127.md) |
| 已完成 | Role 校验、选择 Pvp node、内部 RPC 建房；实体与玩家绑定分离 | [归属建立权限](acceptance/due-room-ownership-20261127.md)、[WS 正式包验收](acceptance/due-ws-only-20261127.md) |
| 已完成 | 四条通信路径，Pvp node 独立下行、Notify→Pong 和 SID 回放 | [正式 Network 断言](acceptance/due-n2-capability-evidence.md)、[WS 正式包验收](acceptance/due-ws-only-20261127.md) |
| 已完成 | 原 SID 回放、旧 CID 隔离、顶号、频道、预算与部分溢出隔离 | [正式 Network 回归](acceptance/due-n2-capability-evidence.md)、[SID 契约](acceptance/due-sid-only-downlink-20261127.md)、[最新针对性结果](due-fork-retention.md) |
| 已完成 | 首次绑定竞争、取消顺序、候选筛选和退出记录 | [正式入口回归](acceptance/due-n2-capability-evidence.md) |
| 已完成 | Role 驻留、Room 显式结束、原 Hook/写回排水及失败可见 | [生命周期与持久化回归](acceptance/due-native-resident-20261127.md) |
| 已完成 | packet.Read、正文上限、客户端封包与配置 | [包契约](acceptance/due-native-packet-20261127.md)、[配置接线](acceptance/due-runtime-packet-config-20261127.md) |
| 已完成 | fork 实际调用、有效断言与文档导航 | [按流程分组的 fork 清单](due-fork-retention.md) |

框架测试放在 tx，生成测试放在 txgen，正式接入和业务断言放在 txgame/txclient；tx 不反向引用示例工程。[Registry 故障契约验证](../internal/discovery/membership/registry_test.go)已迁入主模块，按[复跑说明](../prototypes/due-registry/README.md)使用专用 etcd。

## N3：正式入口有限验收（已收口，2026-11-28）

当前结果以 [N3 证据总表](../../txgame/docs/acceptance/n3-entry-map.md) 为准，分三类维护：

- **A 普通包实测**：同一普通 test 归档九项通过；包括组合/拆分、WS 登录与短断、账号、容量、预算、Room、归属和有限 Sched。保留 600 秒 Fusion 延迟，两角色 Mongo 读回通过；54 条进程退出记录均为 0，成员清空、临时依赖回收。
- **B 当前独立专项**：正式 Network 的旧 CID Ack、正式 Resolve 的确定性首次绑定、正式 Run/CModProcedure/Node 的故障排水，普通与 race 通过。注入方式与适用源码独立记录，不计为普通包实测。
- **C 继承 N2**：真实服务登记顺序、暂时不可达不改派、清理失败/不重投、Room 过期拒绝/不重建、Sched 发布恢复等沿用既有分批证据。没有在本轮重跑，不宣称与 A/B 同构建。

| 收口项 | 状态与依据 |
|---|---|
| 正式装配与四条业务路径 | A＋B 完成；登记顺序等底层边界按 C 标注 |
| SID 邮箱、累计 Ack、短断回放与隔离 | A＋B 完成；Gate 重启/淘汰仍走新登录与业务恢复 |
| 首次绑定、退出确认与归属清理 | A＋B 完成；不因暂时失联改派及失败不重投按 C 标注 |
| Handler/Procedure/原生 Task 排水、最终写回与错误 | B 完成；正常 Mongo 读回由 A 证明 |
| 构建与原始证据归档 | [九项最新矩阵](../../txgame/docs/acceptance/n3-20261128-latest.json)、[当前专项](../../txgame/docs/acceptance/n3-20261128-special.json)、[归档清单](../../txgame/docs/acceptance/evidence/n3-20261128/README.md) |

原 N3 收口只整理已有记录并校验复制摘要；v2.6.8 有限补验另列如下。两者均不修改生产链路或 Due fork、不压测、不提交。当前结果保留适用构建与必要证据，不维护已淘汰方案和逐次调试过程。N3 完成仅指上述有限本地范围，不表示全库同构建验证或生产容量保证。

下一步审阅各工程待提交清单，由用户提交。后续容量、长期稳态及部署专项需另行确定目标和授权；不继续已暂停的旧 RPC 调参。

## v2.6.8 升级收尾

本次升级基于官方 `v2.6.8`（`75fb214d`）和当时的集成提交 `a55dceb0`。[DA4-D](acceptance/due-absorption-da4-d-20261220.md) 已解除旧仓依赖，见[历史维护清单](due-fork-retention.md)。

1. 同步版本、路径与分支说明，保留现有工作区改动。
2. 生成一个普通 test 包，复用该归档执行 Game/PVP 拆分和合启；合启开启受管数据与最终 Mongo 读回。覆盖 WS 登录、回放、Gate 重启重登、PVP 操作与正常退出，不重复完整九项矩阵。
3. 独立记录新构建与实际结果；旧 N3 和迁移专项按各自适用构建保留，不拼接为新版本全量验收。
4. 按工程汇总待提交内容，由用户提交；不合并 Due main、不进入新功能或压测。

当前状态：两轮通过，合启保留 600 秒 Fusion 延迟并完成两个角色的最终 Mongo 读回；19 条进程退出记录均为 0。构建、结果与适用边界见 [升级补验](../../txgame/docs/acceptance/due-v268-package-20261128.md)。

## 交付基线与下一阶段

四工程已提交的 [交付基线](acceptance/due-v268-delivery-baseline-20261128.md)记录提交号、普通包摘要与验收索引。后续 [客户端协议、txbot 与 KCP 分批评审](client-protocol-txbot-plan.md)独立维护；当前仅评审，建议先确认 P0 声明与产物契约，不重开 N2/N3、不直接开展压测。
