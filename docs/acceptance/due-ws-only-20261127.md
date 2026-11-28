# N2-W 玩家 WebSocket Gate 收敛验收（2026-11-27）

## 范围与契约

- 玩家 Gate node 固定一个 Due WebSocket Server。Login 不接收 transport，仅返回所选 Gate 的 gate.websocket。监听使用 services.gate.listen；公开地址继续通过 TXGAME_GATE_WEBSOCKET_ENDPOINT 配置。
- 保留账号票据、RoleLogin、SID/Ack、原 SID 回放、旧 CID 隔离与四条业务通信路径。两个 Gate node 分进程。没有 GM node、N3、压测或 Git 提交。
- 删除 txclient TCP transport、地址解析、CLI 和增量解帧 API；单次命令改为 npm run ws。保留有效业务断言和历史报告。
- Due fork 删除 TCP WithServerFrameReader、WithServerDisconnectOnQueueFull 及其专属分支；保留上游 TCP/KCP、CloseIf、监听回滚与必要 WS/SID 修复。没有扩大 fork。

## 先失败后修正

- 新 Login 测试先复现：无 transport 被旧流程拒绝，旧选择器无法选出 Gate；实现后同组测试通过。旧 transport 字段按严格请求契约拒绝。
- 首次解包容量运行失败于测试账号选中另一 WS Gate：原工具依靠协议过滤将两个账号固定到同一 Gate。现复用已有 loginOn，在发业务请求前选择测试目标 Gate；不修改生产选择器，不重投业务消息。失败记录保留于 txgame-due-package-nlhjhs4w。

## 本地验证

| 验证 | 结果 |
|---|---|
| txgame Gate / Login / Due Game race | 通过，包含真实 Network、Pvp node 独立投递、Notify→Pong、SID/旧 CID、生命周期与关闭写回 |
| txgame 全包测试编译 go test ./... -run ^$ | 通过 |
| clusterkit / clustere2e / deploytest / cmd/server / config 单元回归 | 通过 |
| txclient npm test | 166 项通过；仅移除 TCP 专属测试，控制帧及业务断言迁至 WS |
| txclient npm run build / build:perf | 通过；后者只编译未运行压测 |
| Due network/tcp 定向 race | 通过：ServerConn、ServerListens、ServerConnect、ServerDisconnect、ClientConnect |

## 同一普通 test 包解包验收

二进制 SHA256：`4bdfb5b8e38b5cbe99330204d6a4bc89a7a82033b6e071ba86149682f5913b6f`。两轮 diagnostics=false，均保留独立证据。

| 场景 | 证据目录 | 结果 |
|---|---|
| 单 SID 容量 | `/private/var/folders/gq/xxck3g710bq4w3q85kq21jfm0000gn/T/txgame-due-package-zdlb5kfs/evidence.json` | passed |
| 双 Gate 会话、重启与房间 | `/private/var/folders/gq/xxck3g710bq4w3q85kq21jfm0000gn/T/txgame-due-package-4u2shwi9/evidence.json` | passed |

- 条数边界：1024 条 × 512 B = 512 KiB；字节边界：64 条 × 16 KiB = 1 MiB。恰好上限仍可用，额外一条淘汰当前 SID；健康角色保持原 SID/CID 按序收信。旧 SID 恢复拒绝，重登获得新 SID。
- 双 Gate 各自核对实际业务消费、原始回放正文、连续 Ack 与原 SID；替换 Gate 后旧 SID 拒绝，新登录恢复原角色并执行 Role actor→Room actor 流程。双 Login 替换保留有效断言。
- 客户端及服务进程退出码全部为 0，退出后两份成员目录为空；最终会话及积压归零。

## 审查与边界

- 按 ponytail-review 追踪配置→Login→WebSocket→Network，以及旧 TCP 调用、打包模板和 fork 删除范围。当前调用方不再使用旧字段/API；历史报告、Due 上游 TCP、内部 RPC 的 TCP 底层不作为玩家 TCP 残留删除。
- 本批复用正式 Game-only 回归保留关闭写回断言；没有运行 600 秒 Fusion 延迟的发布包 managed-data 组合，也未开始 N3 完整验收。
- 最终独立只读审查未发现新增功能缺陷或有效断言丢失；已清理其指出的当前注释与测试数据 TCP 残留，并定向复验。
- 下一步只读评审实体归属建立权限与剩余 fork 的原生替代，契约差异须再确认。
