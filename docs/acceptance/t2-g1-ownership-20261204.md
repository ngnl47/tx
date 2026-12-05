# T2-G1 房间接入状态所有权迁移

日期：2026-12-04。只实施 G1；G2 正式入口补验、KCP 白名单收敛和压测均未进入。未修改 Due fork 或 tx 运行时代码，未提交/推送。

## 本批实现

- Fightrole.ModConnection 保存待消费凭据、当前接入、通知通道及宽限期限；ModState 保存退出/连接位。授权、校验、消费、换代和 Leave 都通过同一 Fightroom 队列。
- 删除独立 Battle 模块、全局成员/连接表及专属夹具。生产调用统一通过 modules.Room()；没有旧 API 兼容层。
- Peer 仅持物理可用事实、原连接和不可变 Route 句柄。Route 条件交换与发送锁独立，队列不等待网络 I/O；同一物理连接不能同时进入两个房间。Connection 的原子字段是发送资格与响应完成的发布，不另存成员资格。
- ResolveTicket 在已有房间队列只读预检。Handler 重新校验并一次消费；失败 Resume 不更换连接、不消耗凭据。预检后房间结束仍拒绝；在 Prepare 后统一登记 ReleaseAbsent 收尾，覆盖生成分派在 Handler 前取消或解码失败。
- 帧/状态通知直接使用房间产生的原代次快照，在物理发送锁内复核原子资格，同物理连接换代后旧通知不能排在新接入响应之后；短断不回退 Gate。Leave 保留原响应及 Tick 宽限，结算先排空任务并尝试最终通知，随后回收连接。关闭超时保留依赖。
- 凭据过期检查改为实际任务执行时刻；排队不延长有效期。该反例先失败（“排队等待延长凭据有效期”），修正后通过。

代码入口：[房间准入](../../../txgame/server/services/pvp/modules/internal/room/admission.go)、[连接与退出](../../../txgame/server/services/pvp/modules/internal/room/connections.go)、[恢复原子切换](../../../txgame/server/services/pvp/modules/internal/room/recovery.go)、[通知与排水](../../../txgame/server/services/pvp/modules/internal/room/manager.go)、[薄 Peer](../../../txgame/server/services/pvp/network/peer.go)。完整断言映射见 [G1 原构建断言](#g1-assertions)。

## 本地结果及适用构建

工作目录 `txgame/server`，设置 `GOCACHE=/private/tmp/tx-g1-20261204/go-build`；未设置 `TX_ETCD_ENDPOINT` 或 `TXGAME_ROOM_REDIS_URI`。真实网络用例只使用本机临时 TCP/UDP 端口。

```sh
go test -json ./services/pvp/... -count=1
go test -race -json ./services/pvp/... -count=1
```

两条命令均 exit 0：普通 **69 个通过事件**、race **69 个通过事件**（均含子用例），各 **6 个跳过**。race 未报告数据竞争。

| 包 | 普通耗时 / 秒 | race 耗时 / 秒 |
| --- | ---: | ---: |
| `services/pvp/modules` | 0.043 | 1.103 |
| `services/pvp/handler` | 2.045 | 3.111 |
| `services/pvp` | 3.156 | 4.24 |
| `services/pvp/modules/internal/room` | 20.255 | 21.371 |
| `services/pvp/network` | 22.301 | 24.087 |

以下 6 项因依赖未启用而跳过，不能算作当前实现的正式集群实测：

- `TestCommunicationActorRetainsActiveRoom`
- `TestTwoRoomHostsPublishAndClearAssociations`
- `TestCanceledPreflightReleasesOnlyPendingOperation`
- `TestRoomBindingsAcrossPvpNodes`
- `TestFormalCreatePreflightReclaimsOnlyAbsentActor`
- `TestFormalKCPRoomAdmissionAndShutdown`

未知 RoomID 的 Prepare 前拒绝、预检后结束且 Handler 未运行的空 Actor 销毁已在本批运行：后者使用真实 Due Actor/Calls/生成分派，发现与定位 I/O 使用本地测试替身，不访问外部依赖。真实 Redis/etcd 下的正式 KCP 成员编排及建房回收专项仍归 G2。原 F6 及建房回收报告保持原构建边界，本批未制包或重复 F6。

构建基线 HEAD：`8f9e1ec0e6c3c8f63ac984951d76e63dfad9ae86`，本次未提交源码不在该提交中。对 `server/services/pvp/**/*.go`、`server/go.mod`、`server/go.sum` 按相对路径排序，将每项 `路径 + NUL + 文件SHA256 + 换行` 汇总后的 SHA-256：`efcecf47ae12c535e9fc60b8c35d34b065f67423e0b8488b26fc50da3d14bda4`。该摘要限定本批源码范围，不代表完整二进制或依赖闭包。

本机日志及逐文件摘要在 `/private/tmp/tx-g1-20261204/`，不入库。首次受限沙箱运行中网络用例因本机 UDP bind 权限失败，随后使用本地网络权限完成上述有效运行；不把环境失败计为业务缺陷或通过。

## 差异审查与反例

本批完成一次独立差异审查，发现 Handler 前取消/解析失败漏掉空 Actor 收尾，以及同物理连接换代后旧通知可能排在新响应后。两项均先补确定性反例并观察失败，再修复并纳入本次普通/race。补齐准备期原连接开战后继续 Probe/Input 的断言。没有扩展 Due API。

## 交付范围

本轮仅修改 txgame 的 Pvp 接线、房间实现、测试和职责说明，以及 tx 的计划/证据文档。其余工程既有 feature 变更原样保留。Due 工作区仍干净。

下一步：评审 G2 的正式 KCP/空 Actor 回收定向补验，按隔离命名空间启用本机依赖；不自动启动完整场景、压测或提交。

<a id="g1-assertions"></a>

## G1 原构建断言与适用入口

| 行为 | 当前用例/位置 |
| --- | --- |
| 凭据成员范围、同票串行换代、跨房间物理连接排他 | `room/admission_test.go` 的 `TestAdmissionTicketCompetitionAndCrossRoomPeer` |
| 换代提交前拒绝 Resume 保留原连接/凭据、旧关闭与帧快照隔离 | `TestAdmissionResumeFailureAndOldGenerationIsolation` |
| 同物理连接换代、重复授权、关闭连接不得重入；旧通知不得晚于新响应 | `TestAdmissionSamePeerGenerationAndGrantRotation`、`TestAdmissionDelayedOldNotificationCannotFollowNewResponse` |
| 准备期不提前开战、同 UID 换人、旧凭据撤销、旧连接宽限 | `TestAdmissionPreparingRejoinRetainsOnlyOriginalLeaveGrace`、`TestAdmissionPreparingConnectionSurvivesStartFight`；原 lifecycle/recovery 用例保留 |
| 凭据执行时到期、开始前取消、已接纳结果和排水 | `TestAdmissionChecksTicketExpiryWhenQueuedTaskExecutes`、`connections_test.go` 的 `TestAdmissionCancellationWaitsForAcceptedResult`、原 executor 用例 |
| Leave 响应机会、重复响应不延长宽限、Tick 有限回收 | `TestAdmissionLeaveTickAndExpiredAccess` 及原 connections 用例 |
| 最终通知先于回收、关闭超时保留依赖、迟到 Act 不提前清理 | `TestAdmissionFinalNotifyDrainTimeoutAndLateAct` |
| 慢收件人不占房间队列/阻塞其他房间、短断不回退 Gate | `TestAdmissionDisconnectDoesNotFallbackAndSlowPeerDoesNotBlockQueue`；原 Service/帧广播断言保留 |
| 未知房间不 Prepare、预检后结束再拒绝并 ReleaseAbsent | `pvp/admission_test.go` 的 `TestUnknownKCPRoomRejectsBeforeActorPreparation`、`admission_actor_test.go` 的 `TestPreparedKCPActorReclaimedWhenHandlerDoesNotRun`（真实 Due Actor，覆盖 Handler 前取消/解析失败） |
| Handler 接入晚于原连接关闭、可信 UID/RoomID、离场后拒绝 | `handler/battle_test.go` |
| 真实 KCP 握手/原 Seq/原 Peer、心跳、取消与 Stop | `network/server_test.go`，本机 UDP，非集群正式装配 |
| 真正 Actor 消失与成功房间保留、正式 KCP 编排 | 原 `create_cleanup_integration_test.go`、`kcp_integration_test.go` 保留；G1 未启用依赖；G2 已定向复验这两项，见 G2 记录 |

`room/` 指 `modules/internal/room/`。帧算法夹具仅在 `_test.go` 安装传输替身；正式接入只能通过房间的凭据校验入口，不提供无凭据安装的公共入口。
