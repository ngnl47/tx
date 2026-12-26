<p align="center">
  <img src="icon/tx-teddy-avatar.png" alt="tx 项目图标" width="160" height="160">
</p>

# tx

`tx` 是 Go 游戏后端框架。通信内核与 Actor 已[迁入 tx](docs/acceptance/due-absorption-da4-c-20261220.md)。框架提供 Gate 接入、服务发现与定位、OneWay、业务 Unary、ActorRuntime、SID 邮箱与短断回放、GD/GDView、Procedure、EntityCache、WriteBack、Fusion、可靠任务及进程收尾。应用通过统一的 `server` 入口声明服务，按需装配 CMod，并实现业务协议和玩法。

## 第一次阅读

| 你要做什么 | 从哪里开始 |
| --- | --- |
| 理解进程、子服务、Actor、GD 之间的关系 | [设计总览](docs/design.md) |
| 写角色业务、受管 GD 与房间玩法 | [txgame](https://github.com/ngnl47/txgame/blob/master/README.md) 与其 [设计](https://github.com/ngnl47/txgame/blob/master/docs/design.md) |
| 定义 GD、命令、配置并生成代码 | [txgen](https://github.com/ngnl47/txgen/blob/main/README.md)、[txconfig](https://github.com/ngnl47/txconfig/blob/main/README.md) |
| 查公共 API、配置字段与低层示例 | [API 参考](docs/api-reference.md) |
| 检查实现是否符合团队约定 | [工程约定](docs/engineering-conventions.md)、[审计标准](docs/architecture_audit_standard.md) |
| 确认已完成能力与下一阶段计划 | [当前计划](docs/IMPLEMENTATION_PLAN.md)、[集群通信验收](docs/acceptance/cluster-communication-gd5-d4-20261227.md) |
| 装配单向投递、业务调用和本地执行 | [通信装配契约](docs/api-reference.md#actor-communication)、[架构决策](docs/adr/0004-cluster-communication.md) |

[txgame](https://github.com/ngnl47/txgame/blob/master/README.md) 展示受管角色数据、Procedure 和短时对战房间。[txclient](https://github.com/ngnl47/txclient/blob/main/README.md) 展示 TS 协议与大厅 WS；[txbot](https://github.com/ngnl47/txbot/blob/main/README.md) 通过 tx/client 驱动大厅与 Pvp node 的 KCP 乐观帧同步示例。接入、Actor 和通信内核均在 tx 内。构建无需旧仓工作副本，见 [无旧仓构建和跨进程验收](docs/acceptance/due-absorption-da6-20261220.md)。

## 最小系统模型

下图将会话接入、按需建角和常规上下行放在同一个模型中，只展示成功路径。横向是参与方，时间从上向下推进；虚线表示操作结果，开口箭头表示异步消息，不代表远端已经执行完成。

```mermaid
sequenceDiagram
    participant C as 客户端
    participant L as Login 服务
    participant A as Gate node
    participant Q as Gate 内嵌邮箱
    participant G as Game node（Account / Role actor）
    C->>L: 认证、选服
    L-->>C: 已确认角色列表、账号接入票据、Gate 地址
    C->>A: Handshake(账号票据)
    A-->>C: AccountReady
    opt 客户端显式建角
        C->>A: CreateRole(name)
        A->>G: AccountAt(验票所得目标账号).CreateRole
        G->>G: Account actor 分配或复用 RoleID，写 GDUser.PendingRoles
        G->>G: RoleAt(RoleID).CompleteCreation，幂等创建 GDRole
        G->>G: 确认 GDUser.Roles，清除对应 Pending
        G-->>A: 已建角色编号
        A-->>C: AccountResult(roleID)，沿当前连接直回
    end
    C->>A: RoleLogin(roleID)，仅发一次
    A->>G: AccountAt(目标账号).SelectRole
    G-->>A: 已确认角色与出生服
    A->>A: 分配 SessionID，绑定身份，准备恢复凭据
    A->>Q: 校验 TicketOrder，接入 SID 并绑定 CID
    Q-->>A: 本地接入就绪
    A->>G: 内部 Role.Enter，准备角色并更新 Gate/CID 绑定
    G-->>A: 准备完成
    A-->>C: Ready(roleID、sessionID、recoveryCredential)
    C-)A: 常规上行
    A-)G: Route、BindActor / Context.Next
    G-)A: Response / Push / 频道
    A->>Q: 下行委托写入 SID 邮箱
    Q-)A: 从当前 SID 邮箱读取下行
    A-)C: DownMsg
    C-)A: 已处理的下行 Ack
    A-)Q: 按当前 SID/CID 确认并裁剪邮箱
```

短断后，客户端向原 Gate 提交恢复凭据及 Ack。原进程仍持有有效 SID 时，更换 CID 后续发未确认下行。Gate 重启或邮箱被淘汰后，旧 SID 收到 SessionEnded，客户端重新登录、选角并恢复业务状态。

业务服务还可以使用以下能力，它们不属于每次客户端请求都必须经过的步骤：

- 跨实例的 Actor Tell 通过 OneWay 投递，Call 通过业务 Unary 等待结果。Game 与 Pvp 合启时各有独立实例 ID，沿用拆分部署的通信路径。NATS JetStream 只用于可靠任务。
- [可靠任务](docs/api-reference.md#task-cmods)可按服务独立启用发布和消费。发布者等待 JetStream 持久确认，消费者通过业务回调执行任务，可按需调用 Actor。
- **数据存取**：通过生成的 GD/Store 使用 Redis、Mongo 或 Fusion 路径。

### 职责边界

- Login 业务流程、业务身份、排行榜、定时结算、合服和玩法实例的创建/结束规则在应用侧。
- `Ready` 表示本地会话接入和内部 Role.Enter 准备完成，不表示后续所有业务快照均已到达；重连仅恢复邮箱下行，不自动重投业务请求。登录、借号、顶号与退出流程见[会话设计](docs/design.md#客户端协议与-gate-node)，txgame 普通包入口见[实施计划](docs/IMPLEMENTATION_PLAN.md)。
- tx 管理寻址、连接、Actor 分派、会话、事务和资源收尾，业务校验权限，不从消息名称推断权限。
- 同一进程可以组合多个 Service。各实例独占业务资源，按需启用自己的 [Unary 监听与客户端](docs/design.md#instance-unary)。进程协调发现租约与发号。排水以进程为单位。
- Actor 不等于 GD 缓存条目，卸载 Actor 不等于删除数据库或回收全部实体缓存。
- Role actor 按需创建并驻留至所属 ActorRuntime 关闭；Room actor 随业务结束显式销毁。实体首次绑定、旧归属清理与正常退出确认见 [归属契约](docs/actor-placement.md)。

## 包结构

```text
tx/
├── server/         # [L3] 服务声明、实例级模组装配与授权
├── cmod/           # [L3] 模组定义、参数、能力导出与可选生命周期
├── runtime/        # 操作范围中的 Actor、存储、Procedure 访问
├── modules/        # Actor 公开能力、接入身份、SID 邮箱、发现、事务、缓存与可靠任务
├── etcd/           # etcd 通用原语
├── sessionid/      # 独立 SessionID 分配器
├── storage/        # Redis / Mongo / Fusion 及文档能力
├── meta/           # GD 元数据
├── change/         # 字段级变更内核
├── protocol/       # 命令哈希、身份与 BON
├── component/      # 按给定顺序管理资源启停与回滚
├── lifecycle/      # 准入与生命周期
├── log/            # 日志封装
├── metrics/        # Prometheus 封装
├── internal/       # 进程装配、通信与执行内核、可靠任务实现
└── cmd/            # 运维工具与固定版本协议生成入口
```

各模块的源码位置、输入输出、状态和流程见 [设计文档](docs/design.md#包结构与依赖方向)。应用不直接 import tx 的 internal 包。

## 接入步骤

1. 在项目 `gen/` 定义 GD 与统一 cmd，使用 txgen 输出 `server/gen/data`、`server/gen/cmd` 和客户端代码。
2. 项目解析配置，组装 `server.Config`；服务显式声明 CMod，不由 GD 注解推导。
3. 在服务清单中登记各服务，通过 `Spec.Requires` 声明直接依赖。服务在 `Init` 取得本实例的能力。只启动当前进程选中的服务。
4. 各服务 Init 组合 Module 与共享 Handler，通过生成接口按需创建原生 Actor；必要的启动工作在 Start 中完成。
5. 使用显式 ctx 的生成 GD 入口和生成 Actor 调用器；不要在业务方法中创建数据库连接。

以下片段中的 `projectcmod.Project()` 在项目清单中登记[任务模组](docs/api-reference.md#task-cmods)，由各服务按需选择。登记定义不会创建连接。只使用内置模组时可直接调用 `server.New(config)`。示例的 `data`、`config`、`services` 来自项目，完整接线见 [txgame 入口](https://github.com/ngnl47/txgame/blob/master/server/internal/app/app.go)。

```go
app, err := projectcmod.Project().New(config).
    GeneratedData(data.DefaultTypeRegistry()).
    Services(services...).
    Build()
if err != nil { return err }

return app.Run(ctx, server.RunOptions{
    Services:          []string{"gate", "game", "login"},
    InstanceVersion:   buildVersion,
    InstanceEndpoint:  internalEndpoint,
    ServiceEndpoints: map[string]map[string]string{"gate": {"gate.websocket": "wss://gate.example.com/"}},
    RPCListen:         rpcListen,
})
```

`InstanceEndpoint` 只向装配业务 RPC 的实例公布内部地址。`ServiceEndpoints` 按服务名公布具名端点，txgame 的 Gate 和 Login 约定使用 `gate.websocket`。进程身份用于观测，各服务实例拥有独立的 `AppID-UUID`，定向调用使用完整的实例 ID。见[实例登记](docs/design.md#member-identities)。

Login 签票时分配 `TicketOrder`。Gate 将 `s.CMods.SessionID.AllocateSessionID` 交给选角流程，选角成功后为新 Session 发号，短断恢复沿用原编号。两处发号各自写入同一 etcd 键，以成功响应的 revision 取得 `0 < id <= 2^53-1` 的编号。发号不编码 InstanceID，也不申请 work slot。Registry 成员记录与 Locator 实体绑定分别管理存活和归属。派生发号键、取消/空号、首次切换与恢复要求见[运行身份与发号](docs/design.md#运行身份与-sessionid)。

部署 etcd 时配置自动历史压缩并监控容量；这属于依赖服务的运维要求，Login/Game 不承担历史清理。配置示例、Watch 恢复和碎片整理边界见 [etcd 使用与维护](docs/api-reference.md#etcd-使用与维护)。

`Requires` 自动展开依赖，但不会扩大当前服务的直接访问权；`After` 不自动启用能力。配置错误在启动前失败，启动/关闭失败保留明确错误。详见 [能力组合](docs/design.md#启动能力组合与执行上下文)。

## 选择正确的数据路径

| 场景 | 读取 | 修改与保存 |
| --- | --- | --- |
| 独立存储根（未声明同步域、未受缓存管理） | `data.FindGD*(ctx, ...)` | Store 修改后显式 `db.Save(ctx, value)` |
| 共享缓存只读 | `data.SnapshotGD*(ctx, ...)` | 返回独立快照，不作为保存入口 |
| 事务内同步 Fusion（txgame 默认） | [生成受管根](docs/api-reference.md#fusion-procedure)在 Procedure 内 Find 或 Create | 根提交等待 Redis 数据和 Dirty 索引确认 |
| 共享缓存修改 | Procedure 内 `data.FindGD*(tx.Context(), ...)` | Store 修改，提交登记 WriteBack |
| 应用独占数据（扩展用法） | 项目选择的存储读取入口 | 明确唯一所有者与收尾，不绕过共享缓存对象的事务边界 |

`db` 是应用薄封装，不是 tx 强制要求的包名。共享缓存开关由生成配置选择，少数独占根使用 `@noEntityCache` 排除。GD、子对象和 map/slice 不能从事务逃逸后继续读写；普通查询使用安全快照。完整说明见 [执行上下文与 GD](docs/runtime-access.md)。

Procedure 使用 `txruntime.Call(ctx, p)` 执行根事务；子过程使用 `tx.Call(child)`。`CallAfterCommit` 是提交解锁后的同步后续事务，`Submit` 是独立异步队列，不是 Actor 邮箱。默认 64 执行、8192 总接纳只是资源保护配置，不能当生产吞吐指标。用法见 [同步调用](docs/procedure-calls.md)、[异步 Submit](docs/procedure-submit.md)。

## 必须区分的成功边界

- Gate 上行提交成功，不代表远端业务已经执行；取消上行确认和重放不取消下行 Ack。
- 请求 Seq 用于关联响应；SID 下行序号独立，累计 Ack 只裁剪邮箱。当前正式 Gate 不提供基于上行 Seq 的业务去重。
- 普通业务 RPC 只保留 Call 与 Tell：Call 等待业务结果，Tell 不等待远端业务执行；二者均不保证持久化，也不自动重投。
- txgame 的 Role、Legion 和存储探针由根 Procedure 等待 Redis 确认数据、修订和 Dirty 索引。建角单独确认 Mongo。显式缓存宿主的内存提交只登记 WriteBack。两种模式下的 Fusion 延迟回写都需另验 Mongo。
- 超时不证明操作未发生或 goroutine 已退出；不据此自动重投业务。
- 正常排水允许丢弃尚未开始的普通 Tell；已开始 Handler、已接纳 Procedure 和待写数据完成收尾，失败不能伪装成成功交接。

## 开发与验证

Go 与工具链要求以 [go.mod](go.mod) 和协议生成入口为准。在 tx 根目录运行：

```sh
go test ./...
go test -race ./modules/txn ./modules/entitycache ./modules/writeback
```

外部依赖专项按相应测试的环境变量显式启用；默认跳过不算通过。tx 保留框架可靠性、并发和存储契约测试，txgen 保留生成校验，真实部署、客户端流量及滚动发布由应用入口验收。文档修改不要求重跑集群。

[实施计划](docs/IMPLEMENTATION_PLAN.md)区分当前本地证据、待做联合验收和生产部署待办。历史云端 20/50 结果只证明当时构建与负载条件，不证明当前版本或长期稳态容量。

当前 [Actor 归属](docs/actor-placement.md)使用 Locator。旧 NID 已摘除且存在正常退出确认后才允许条件清理；不因成员缺席自动接管，不重投已发送业务请求。

普通 test 制品、生成产物及同版交接见 [GD5-D4 验收](docs/acceptance/cluster-communication-gd5-d4-20261227.md)。BON、txbot、大厅阶段容量与 KCP 正式重连各自的交付范围见[统一实施计划](docs/client-protocol-txbot-plan.md)。

设计与 README 维护现行方案；专题文档维护详细契约；有日期的报告保留原始条件。已完成施工步骤由 Git 历史追溯，不保留互相矛盾的多轮使用说明。
