# T2-D1：声明与客户端输出隔离验收

日期：2026-12-03。适用构建：本轮 `feature/pvp-kcp` 当前工作区，包含已存在的 T2-A/B 工作，当前尚未提交。本报告只记录 D1 实际变更与本地回归，不改写 [T2-A](../../../txbot/docs/acceptance/t2a-20261203.md) / [T2-B](../../../txbot/docs/acceptance/t2b-20261203.md) 原构建证据。

## 交付契约

- Actor 接口是唯一 Handler 来源。`@invokeFrom client/cluster/local` 明确入口，独立下行用 `@resp:"说明"`；不保留 scope/push/principal 别名，也不由生成注解假造身份校验。
- 仅 client 方法省略 mode，由返回值确定是否有关联响应；cluster/local 保留 call/tell，local 仅 tell。仅 local-only tell 可无参数：nil 正文经原生邮箱投递，不执行 BON 编码或 Parse。有参数 local 和现有业务 Room Tick 不变。
- Gate public Route 使用生成的 `XClientRoutes` 显式选择。未选中的方法不广告为 Gate 路由，内部 Route 不受过滤，Actor Bind 仍登记同一 Handler 的全部入口。
- Go/TS 客户端只输出 DTO、可达 data、RouteID、请求响应/独立下行映射和 BON；删除 ToService/Stateful 及旧查询接口，不生成调用流程。手写 txbot Runtime、玩家 API、Call/Submit、SID/Ack 保留。
- 正式声明、登记调用方与产物已统一重新生成；全部 CommandHash/RouteID、响应与通知映射核对一致。Bag/Rank/PVP Go↔TS BON 互通通过。txgame 服务端产物最终仅 cmd_Role.go、cmd_Fightroom.go 的显式选择器变化，registry 无差异，既有协议编号和消息 schema 保持。

## 实际验证

| 工程 / 范围 | 命令或用例 | 结果与适用边界 |
| --- | --- | --- |
| txgen | `go test ./... -count=1` | 通过，42.764 秒；包含生成整包编译、原生邮箱/路由夹具内部的 `-race`，不代表 KCP 联通 |
| txgame/server | `go test ./... -run '^$'` | 全包测试编译通过；本命令不执行测试 |
| txgame/server 定向 race | 下列六类正式装配用例 | 全部通过：Pvp node 2.722 秒、Gate node 2.067 秒、duegame 4.555 秒 |
| txbot | `go test ./... -count=1` | 全包通过；覆盖当前客户端核心与现有功能，不将既有 T2-A/B 功能说成本批新增 |
| txbot 核心 race | `go test -race ./internal/app ./internal/control ./modules/player ./modules/session -count=1` | 四包通过，1.13～1.16 秒；使用 `GOCACHE=/private/tmp/tx-go-build GOTMPDIR=/private/tmp` |
| txclient | 测试及 `npm run build` | 合计 109 条有效通过，1 条基准跳过；构建通过。三项初次受沙箱监听/缓存限制，已在允许监听、临时 GOCACHE 条件下定向补验通过 |
| Go/TS 互通 | txbot Bag、Rank、PVP 样本 | BON 双端交叉编解码通过；不扩展安全整数或字节所有权保证 |

正式装配定向 race 命令：

```sh
TX_ETCD_ENDPOINT=127.0.0.1:2379 go test -race \
  ./services/pvp ./services/gate ./services/tests/duegame \
  -run '^(TestCommunicationActorRetainsActiveRoom|TestNetworkPVPDeliveryAndSIDReplay|TestNativeGeneratedCommandAndClose|TestQueuedGeneratedCommandRetriesUntilHandlerCompletes|TestNativeQueuedCallCancellationAndOrder|TestFormalBagAndActorsShutdown)$' \
  -count=1
```

上述用例保留 Room actor 与业务房间的生命周期、Pvp node 独立下行/SID 回放、生成命令与关闭、可靠任务、排队 Call 取消和顺序，以及正式 Bag Procedure、多 Actor 排水和最终写回。

生成器关键新增断言包括：显式选择 Play 时不广告 Join，但 Join 仍能在同一 Actor 内按原生入口分派；内部 Tell、Authorized/Stateful 维持；选择器名称与 DTO 冲突时先失败，不写部分输出。另覆盖新注解与返回推导、无参数 local、客户端输出不受服务端路由/内部声明变化影响及真实生成包编译。

## 验证边界与后续

D1 功能及上述回归已完成。独立只读 `ponytail-review` 已完成，无阻塞项；文档相对链接与 `git diff --check` 通过。

本轮 tx 仅修改文档，Due fork 无改动。没有连接云实例、实施 KCP、运行压测或提交/推送。SID 邮箱、累计 Ack、短断回放及已开始 Handler/Procedure/写回排水边界保留；没有用本地回归替代 KCP、完整正式入口或云端性能验证。

D2/D3/E 未开始。下一步先核定房间凭据与 Due 原生安全握手组合，再实施 Pvp node KCP；txbot 战斗连接复用现有玩家核心，恢复与结束另批验收。范围以 [T2 主线](../client-protocol-txbot-plan.md#t2-常驻客户端与-kcp-接入)和[声明与响应契约](../../../txgen/docs/due-native-declarations.md#响应与主动通知)为准。
