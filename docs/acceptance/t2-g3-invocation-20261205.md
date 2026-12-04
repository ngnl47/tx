# T2-G3 可信调用来源与生成分派

日期：2026-12-05。G3 已实施，普通/race 定向回归与全包测试编译完成；G4 未开始。没有扩大 Due fork、启动正式装配依赖、运行整套 F6、云端测试或压测；未提交或推送。已有未提交变更保留。

## 当前实现与所有权

- tx 的 [source.go](../../modules/actor/call/source.go) 提供轻量 Source、私有 Context 键及入口核验。来源只能为 client/cluster/local 之一；缺失、未知或复合来源被拒绝。客户端正文不能设置该私有键。
- [生成模板](../../../txgen/gen/templates/protocol.go.tmpl) 从 Actor 接口生成 client 解析器、准备前查询和 Handler 前权限检查。`IsFightroomClientRoute` 与 `DispatchFightroomClient` 共用一个 resolver；已删除直连 selected 参数及 KCP 手写方法列表，没有旧签名兼容层。
- Gate 接收路由核验原生 GID，建立 client 并 Next；内部 Tell 接收路由核验原生 NID，建立 cluster 并 Dispatch/Next。RPC Service 在接收端建立 cluster，直连 Dispatch 建立 client，再复用 Calls 的结果与 Context 关联。
- 本地 Tell 不携带标准 Context，生成的 local 接收入口仅在来源缺失且原生 GID 为空、NID 等于本 Node 时建立 local。这是可信入口检查，不是对通用缺失来源提升权限；共享 cluster/local 方法保持 Node 路由已建立的 cluster。无参 local 仍不做 BON 编解码。
- [Pvp 薄接入](../../../txgame/server/services/pvp/battle.go) 先用生成集合拒绝非 client 方法，再做原有房间/身份预检和投递；Connect/Resume 的识别仍是凭据准入分支，不是另一份开放名单。Fightroom/Fightrole 的鉴权、连接代次、取消/排水、ReleaseAbsent 与 Leave 宽限未替换。
- Gate 的 `FightroomClientRoutes{Play: true}` 不变；KCP Connect/Resume/Input 不自动经 Gate 开放。回复保持 RPC 原调用、Gate 原 SID、KCP 原连接/Seq；来源不决定响应出口，也不是用户身份授权的替代品。

```text
Gate 原请求 → 接收路由 Client → 原生 Next ┐
内部 RPC/Tell → 接收入口 Cluster         ├→ 生成来源检查 → 同一 Handler → Fightroom 队列
KCP → 生成 client 集合 → 房间预检 → Client┤
本地 Post → 原生同 Node local 入口       ┘
                      结果沿原调用关联返回，不改投、不重投
```

## 有效断言与迁移

| 用例 | 本批证据 |
| --- | --- |
| tx `TestSourcePermissionAndContext`、`TestSourceTrustedNativeEntry` | 来源允许矩阵、缺失/非法/伪造键拒绝、取消/期限保留、原生入口身份核验 |
| txgen `TestInvokeFromTrustedEntries` | 外部 socket 用有限已认证报文夹具；真实 Due Gate→Node→Next→Actor 仍为 client，新内部 RPC/Tell 为 cluster，local 为 local，裸客户端路由投递拒绝。Registry 使用静态快照及消费屏障，不以重投等待就绪 |
| txgen `TestClientRoutesDispatchReturnsActorResult` | 新 client 方法自动进入直连集合；内部/私有/未知路由拒绝；非法来源时 Grant Handler 次数为 0；接收 RPC 覆盖发起上下文的 client 来源；结果、业务 Context、顺序、取消不重投保留 |
| txgen `TestNativeProtocol*`、local 无参夹具 | Gate 显式选择范围、原生内部调用、local 无 BON、生成完整包与客户端边界 |
| Pvp `TestKCPRejectsNonClientMethodBeforeAdmission` | GrantAccess/Create 内部方法及未知命令在解析、凭据查询、Actor 准备前拒绝 |
| Pvp admission/handler/room/network 包 | 已有房间预检、凭据/连接代次、原 Route/Seq 回复、宽限回收、队列取消及关闭边界；仅按实际未跳过项计入 |
| txbot battle/player/control | 现有玩家核心、会话、SID/Ack 与取消/控制关闭契约，源码未改 |

两个旧夹具的边界同时修正：`actor_integration_test.go` 的内部 Tell 改从独立 Node 经原生接收入口投递（Due 禁止 Proxy.Deliver 到自身）；`network_pvp_delivery_test.go` 改调用现有 cluster Ping，保留独立反向调用、顺序、Notify→Pong、SID 回放、旧 CID Ack 和 Handler 不重执行断言。没有为验收新增生产协议或扩大声明。前者属于本批依赖跳过项，后者本批只编译未运行；正式验证留 G4。原生内部 Tell 的执行证据由生成器入口夹具保留。

## 实际命令与结果

使用 `GOCACHE=/private/tmp/tx-go-build GOTMPDIR=/private/tmp`。测试均 `-count=1`，全包编译命令可能使用 Go 构建缓存。日志与逐文件摘要置于本机 `/private/tmp/tx-g3-20261205/`，不提交运行日志。

```sh
# tx
go test -json ./modules/actor/call -count=1
go test -race -json ./modules/actor/call -count=1
# txgen；相关测试内部对新生成的独立包执行 -race
go test -json ./tests -run 'Test(InvokeFrom|NativeProtocol|ClientRoutes)' -count=1
# txgame/server
go test ./... -run '^$'
go test -json ./services/pvp/... -count=1
go test -race -json ./services/pvp/... -count=1
# 夹具接线最终修订后单独复验所在包，其他 Pvp 子包实现未再改变
go test -json ./services/pvp -count=1
go test -race -json ./services/pvp -count=1
# txbot
go test -json ./modules/battle ./modules/player ./internal/control -count=1
go test -race -json ./modules/battle ./modules/player ./internal/control -count=1
```

| 范围 | 普通 | race | 跳过边界 |
| --- | --- | --- | --- |
| tx call | 4 个通过事件，0.019s | 4 个通过事件，1.058s | 无 |
| txgen 定向 | 28 个通过事件，19.608s | 新生成包内部 race 通过；未声称整个 txgen 全包 race | 无 |
| Pvp 五包 | 70 个通过事件 | 70 个通过事件，无数据竞争报告 | 两轮各 6 项依赖跳过 |
| txgame/server 全包 | 测试编译通过 | 非全包 race | 不计作运行验收 |
| txbot 三包 | 54 个通过事件 | 54 个通过事件，无数据竞争报告 | 无 |

计数包含子用例，不代表独立函数数量。Pvp 六项跳过：`TestCommunicationActorRetainsActiveRoom`、`TestTwoRoomHostsPublishAndClearAssociations`、`TestCanceledPreflightReleasesOnlyPendingOperation`、`TestRoomBindingsAcrossPvpNodes`、`TestFormalCreatePreflightReclaimsOnlyAbsentActor`、`TestFormalKCPRoomAdmissionAndShutdown`。本批没有设置其正式依赖环境，也未把跳过写成通过。

初始 RED 是新 API/生成签名尚不存在造成的编译失败。新增原生入口夹具随后暴露自身配置缺口：四字节 Route 配置、Registry 初始快照、BindActor，以及误用 Proxy.Deliver 给自身；依照原生语义修正夹具后通过。没有放宽来源检查、延长超时或重投来掩盖失败。最初受限沙箱不能绑定回环端口，获得本地测试权限后运行，不把环境错误当业务通过。

## 适用源码

以下 HEAD 加当时未提交源码共同构成适用构建，不是新提交或普通包二进制摘要。摘要算法为相对路径排序，将 `路径 + NUL + 文件 SHA256 + 换行` 汇总 SHA256；不代表完整依赖闭包。

| 工程 | HEAD | 源码范围摘要 |
| --- | --- | --- |
| tx | `eebb3383595d035f63e5a716222891b8b66b07e2` | `b0565a2de086b9c9599440b79c06381cae27c783e181aa9c75e753d748c95153` |
| txgen | `b8ecc2a01650d7d231da8d9acf659b7d9f9b903d` | `5f5e47838867030977e3427105d5a996805da4069d62367edf42ec588415e073` |
| txgame | `8f9e1ec0e6c3c8f63ac984951d76e63dfad9ae86` | `ae0f7732763993a0ca2679b9a9a0ba5cc098b4c489f44d4c3cb4e1e5bad7a7a1` |
| txbot | `2968b1d346c400dc01193a30ae2f81954d64ab8f` | `fb97c01159aab51c2061a25232002bb15416f547505b92108422bfcef9887d82` |

范围：tx 为 modules/actor/call 与 go.mod/go.sum；txgen 为 gen、invoke_from/gate_routes/native_protocol 测试与 native 夹具及模块文件；txgame 为 server/gen/cmd、server/services/pvp、修改的 Gate 回放夹具及模块文件；txbot 为 battle/player/control、gen/cmd/data 及模块文件。目录摘要仅收集 Go、JSON、模板和夹具文本；文档修改不改变源码摘要。

txgame 重新生成的差异限于七个 Actor 接线文件；客户端消息、cmd_registry、RouteID、BON 和数据结构无本批差异。txbot/txclient 与 Due fork 相对本轮开始的内容摘要一致。txgen actors 模板无需修改。未增加遥测、压测逻辑、队列或通用连接抽象。

## 审查与下一步

一次独立 ponytail-review 只读审查确认未发现必须修复项，覆盖来源、Next/Calls、Gate 范围、房间鉴权和响应归属，并明确正式依赖跳过。文档同步当前签名和边界，已有 G1/G2/F6 原构建结果不改写。

G3 收口；下一步需另行授权 G4：复用本机隔离依赖，定向验证正式 KCP、空 Actor 回收、Gate→Pvp、Game↔Pvp 和相关 SID/Ack。当前生成包入口测试不等于完整登录/安全握手/正式业务装配验收，也不外推弱网、跨机或容量结论。
