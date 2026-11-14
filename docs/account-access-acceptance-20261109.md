# 账号接入与角色会话：本地正式包验收（2026-11-09）

## 范围与执行方式

复用两组工程 `cmd/cluster-e2e.sh --session-lifecycle --timeout 8m`，以普通无诊断正式包解压搬迁、独立工作目录启动。使用本地既有 etcd、Redis、Mongo 与 NATS，沿用专用数据 ownership 校验与清理；不跑云测试，不改变 1024 条 / 8 MiB 邮箱限额。

本轮是有限正确性验收，不是 180 秒持续流量或 99.99% 完成率复测。此前持续流量报告的完整分母和失败结论不改写。真实 GM 的认证授权 HTTP 不在本次集群范围，应用授权 SPI 保留定向测试；工具仅复用 debug codec 构造受控借号输入，不新增生产借号后门。

```text
Client       Login          Agent          MsgQ         Game
  |--认证------>|              |              |            |
  |<--账号票据+角色列表--------|              |            |
  |-------------账号票据----->|              |            |
  |<------------AccountReady-|              |            |
  |-------------CreateRole-->|----------Account.CreateRole>|
  |                         |     Reserve → Role.CompleteCreation
  |                         |               → Confirm GDUser
  |<------------建角结果-----|<----------------------------|
  |-------------RoleLogin-->|-----------Account.SelectRole>|
  |                         |<-------------已确认角色-------|
  |                         |--分配SID、OPEN->|            |
  |                         |<----OPENED-----|            |
  |<-------Ready(角色恢复凭据)|              |            |
```

AccountActor 按账号分区，Role 保留自己的放置策略；跨实例建角通过实际 etcd 槽位 owner 取证，不通过模拟路由断言替代。

## 新增断言

- 新账号 Login 不分配 SessionID；AccountReady 后无角色 Session。一次 CreateRole 完成后仍为账号连接，尚未收到 Ready；随后只发送一次 RoleLogin。
- GDUser 角色摘要包含新 RoleID/OriginServerID，Pending 已清除；AccountActor 与 Role 的实际 owner 不同。
- 非强制借号在线角色得到 HandshakeRejected，玩家继续操作；强制借号在不同 Agent 上替换旧会话。
- 新建客户端对象携旧恢复凭据、旧账号票据分别被真实服务端拒绝；GM 可普通断线恢复；玩家新登录顶掉 GM；退出确认后凭据不可恢复。
- 原生命周期验收继续覆盖 TCP/WS 慢消费、离线下行、Agent 原地址重启后的原 SID/新 CID/原 MsgQ owner、无上行重放、MsgQ 邮箱失效后新登录、容量边界、正常退出与专用数据清理。

## 结果

txgame 一轮完整通过，SLG 在首次失败后连续两轮完整通过，机器索引见 [验收摘要](validation/account-access-20261109.json)。SLG 首轮还有未定位的 WebSocket 恢复失败，当前不能声明该偶发问题已解决。

| 工程 | 新账号/一次 RoleLogin | 跨 Game 建角 | 借号与凭据生命周期 | 正常停止次数 |
| --- | --- | --- | --- | --- |
| txgame | 通过 | 第 1 个候选取得不同 owner | 全部通过 | 12 |
| txgameslg | 通过 | 第 2 个候选取得不同 owner | 全部通过 | 13（含验收 peer） |

成功各轮均从普通正式包、独立 cwd 启动，Login 替换不影响既有连接；Agent 原地址替换保持 SID、改变 CID、接续未确认下行；MsgQ 停止后旧邮箱恢复明确拒绝，新登录成功。最终正常退出、发现目录为空及 ownership 清理均通过。SLG peer 只服务跨实例建角取证，关闭后原 Role/World 归属检查继续执行。

运行命令（在各工程根目录，artifact-root 分别指定）：

```sh
GO_BIN=/Users/a47/sdk/go1.26.5/bin/go GOCACHE=/private/tmp/tx-go-build \
  ./cmd/cluster-e2e.sh --session-lifecycle --timeout 8m --artifact-root <证据目录>
```

成功原始摘要位置和二进制 SHA256 见机器索引。两应用 `server` 的 `go test ./...` 通过；两客户端 `npm test` 分别 163、173 项通过，`npm run build` 通过。新增验收代码已进行独立只读审查，未发现必修项；失败取证的后续补充由本轮再核对类型检查与回归。

## 失败记录与修正范围

- txgame 首轮新增探针误用测试协议名 Ping/Pong，正式生成表只提供 System_Ping/System_Pong。修正工具后重新构建验收；未修改生产协议。
- txgame 第二次把非强制借号占用误判为 SessionEnded；现有契约与框架测试规定它只拒绝本次接入，应为 HandshakeRejected。修正工具断言，没有放宽旧凭据的永久失效断言。
- SLG 首轮账号/借号检查通过，后续 WebSocket 恢复未追平离线通知。保留失败包与日志，补充探针的客户端错误、传输错误和接收进度取证；未将超时改为通过。加入错误取证后，`txgameslg-r2` 和 `txgameslg-r3` 连续通过，正式程序二进制 SHA256 一致；尚未复现首轮失败，因此保留为待定位项，不宣称修复。

原始证据根目录：`/Users/a47/workspace/tx-artifacts/account-access-20261109/`。其中 `txgame`、`txgame-r2`、`txgameslg` 保留失败记录，`txgame-baseline` 是新增探针前的基线，不代替新断言验证。

后续处理见 [恢复窗口修复报告](ws-restore-window-20261109.md)：真实 gRPC 中确定性复现第 65 条触发背压，修复后专项与正式包通过；不改写上述首次失败的证据边界。
