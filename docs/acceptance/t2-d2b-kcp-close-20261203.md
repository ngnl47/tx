# T2-D2-B：KCP 原连接宽限回收

日期：2026-12-03。状态：D2-B 已完成针对性本地回归；下一批 D2-C 未开始。主线见[六批实施表](../client-protocol-txbot-plan.md#t2-de-后续分批实施计划2026-12-03-确认)，运行契约见 [Pvp KCP 说明](../../../txgame/docs/pvp-kcp.md#d2-b-原连接宽限与结算回收)。

## 适用构建

- txgame `8f9e1ec`、tx `eebb338`，叠加已有 T2-D1/D2/D2-A 未提交工作区及本批修改；不是已提交版本或普通归档包验收。
- Due fork `a55dceb0`，`feature/tx-integration` 工作区为空；本批没有修改 Due fork、tx runtime、txgen、客户端协议或 txbot。
- `txgame/server/services/pvp/**/*.go` 按相对 `server/` 的路径排序，依次拼接路径/NUL/内容/NUL 后的 SHA-256：`b7af2546749afe748bd39ed202d22820ba1af52e90394e985df13aeb51003176`。只标识 Pvp 源码子集，不代表完整交付包。
- 本机 macOS、Go1.27；正式装配使用本机 etcd `127.0.0.1:2379`、Redis `127.0.0.1:6379` 与本机临时 KCP/gRPC 端口。未连接云实例、未压测、未提交或推送。

## 实际变更与有效断言

| 边界 | 当前实现与验证 |
| --- | --- |
| Leave 生效 | Room actor Handler 经 Fightroom 队列设置主动退出位，保留连接位；同一玩家后续 KCP 和原业务入口操作均被拒绝。重复 Leave 不延长截止点 |
| 原连接响应 | 结果回原 Peer/网络 Seq；首次发送尝试完成发布原子事实，即使失败也记录并由 Tick 有限回收。正式安全 KCP 实收 LeaveResp，重复 Leave 有响应，退出后操作收到 System_Error |
| Tick 宽限 | 固定2秒，当前1秒 Tick 检查；缺失响应完成事件按原请求 deadline＋2秒兜底，无 deadline 内部调用使用5秒请求期限。纯状态测试核对精确截止及较早期限；真实 Manager Tick 验证不少于2秒且有限回收 |
| 状态与资源所有权 | Fightrole 保存原 Binding 引用、退出/连接位和截止点；battle/network 只维护凭据、连接索引和接入事实。业务状态不在网络回调直接修改，不新增房间目录 |
| 通知通道 | Leave 后新快照排除退出玩家；已产生的快照继续沿战斗通道，防止中途回退 Gate。正常结算发送最终状态且不设置玩家主动退出位 |
| 接入取消 | 接入登记必须取得已接纳房间任务的最终结果，再发布连接索引；开始前取消不安装连接，外层可取消等待但 Handler 保留排水。临时 overlay 恢复提前返回逻辑，反例失败；当前实现普通/race 通过 |
| 旧连接隔离 | 回收针对原 Binding；关闭中的同一物理连接拒绝重入，新 Peer 可以替换。旧发送完成、旧断连和旧 Close 不清新连接。同一物理连接重新接入与断连等锁交错时，断连重新核对最新索引 |
| 结算与关闭 | 封闭准入、已接纳任务排水、最终快照发送、连接宽限、房间清理，再停止 KCP Server。宽限内 Close 超时保留资源；再次 Close 等待同一排水，最终只关闭原 Peer 一次 |
| 底层实际退出 | 房间回收撤销 Peer 资格并提交原生异步关闭；Server.Stop 等待连接回调与关闭协程实际结束。不修改原生 KCP/Due，也不新增 FIN、终局 ACK 或 Unbind 认证超时机制 |
| 原生及现有路径 | 正式安全 Join/Resume/Play/Leave 共用原 Room actor，保留大厅 Gate 绑定、不建立玩家 Pvp Locator 绑定；既有 Gate SID 回放、双 Pvp node 绑定、慢通知隔离、Handler/队列取消及关闭断言继续通过 |

## 实际验证

工作目录 `txgame/server`；均设置 `GOCACHE=/private/tmp/tx-go-build GOTMPDIR=/private/tmp`：

```sh
go test ./... -run '^$' -timeout=60s

go test -race ./services/pvp/modules/internal/... ./services/pvp/handler -count=1 -timeout=60s

go test -race ./services/pvp/network -count=1 -timeout=60s

TX_ETCD_ENDPOINT=127.0.0.1:2379 go test -race -v \
  ./services/pvp ./services/pvp/modules ./services/gate \
  -run 'Test(FormalKCPRoomAdmissionAndShutdown|CommunicationActorRetainsActiveRoom|RoomBindingsAcrossPvpNodes|BusinessTick|FlushWaits|TransientNotification|ConcurrentRoom|BlockedRoom|NetworkPVPDeliveryAndSIDReplay)' \
  -count=1 -timeout=90s
```

结果：全包测试编译通过（未运行全包功能测试）；battle/room/handler 三包 race 分别11.219s、1.098s、3.069s通过；原生网络接线包全部回归 race 24.262s通过；正式集成三个包分别9.040s、1.274s、1.462s通过，9个顶层用例实际运行，未跳过。正式 KCP 用例健康本地链路实收最终 Ended 状态，并确认停服等待结算宽限结束。

先补宽限断言，观察未实现 API 的编译失败，再实施。原 `TestDisconnectKeepsBattleChannelWithoutGateFallback` 在 Close 完成后才尝试最终通知，与本批“完成通知和回收后 Close 才返回”冲突；已迁到正式 OnNotify 阶段，保留断连不回退、最终通知及资源清理断言，没有恢复旧关闭时序。原 D2 的 LeaveResp 失败仍归[原构建证据](t2-d2-kcp-20261203.md)，本页记录新工作区补验结果，不改写旧结果。

后置 ponytail-review 复查本批与 D2-A 基线的差异、真实调用方、锁顺序和通知路径。复查中收敛未使用的连接 ID 接口，修正关闭过程中重入、同物理连接换代的索引核对及接入取消半提交；最终版本重新完成上述回归。未发现本批剩余阻塞项。

## 恢复边界与下一步

- 2秒宽限只提供有限发送和重传机会；1秒 Tick、业务队列/发送等待及调度可能使实际关闭晚于截止，不承诺硬实时或 UDP 弱网必达。客户端可在收到响应后关闭，未收到不等于业务未执行，不自动重投。
- 普通通知仍可能延迟本房间下一次 Tick，继承 D2-A 边界；不阻塞本房间业务执行者或其他房间。本批不声称50ms时序、吞吐或容量达标。
- 当前仍是计数式单人房间示例，没有 ModFrame、SModFrame、50ms统一封帧、时间探测/目标帧计算或追帧。下一批 D2-C，须按计划另行开始。
- txbot 战斗核心、stdin/stdout 战斗命令与完整恢复流程留在 D3/E；本批只用正式 Service 与原生 Due Client 做有限接入验证。
