# T2 D3-B 有界追帧与消费进度本地回归

日期：2026-12-03。适用范围：本批 `feature/pvp-kcp` 未提交工作区的协议、房间恢复接线和 txbot 有界消费。主线入口见 [原构建恢复契约](../client-protocol-txbot-plan.md#t2-d3-b-原构建交付与边界2026-12-03)。提交与推送由用户操作。

## 当前流程

```text
Role actor 建房、签发 Access
  → txbot 使用 Due Client 直连 Pvp node 安全 KCP
  → Join 从0帧 / Resume 携带当前 RoomId、TimelineID、已执行E
  → Room actor Handler 投递 Fightroom 队列
  → 校验历史窗口、替换当前连接并固定恢复边界H
  → Catchup 每次最多32帧，与持续到达的实时帧合并
  → 连续收到推进V → Read返回副本 → 消费者应用 → Confirm推进E
  → 服务端收到当前连接Progress，E≥H允许输入
  → 刷新时间校准后继续PVP_Input
```

不复制第二套服务端历史。`SModFrame` 保留256帧环形记录；`ModFrame` 保存输入去重及当前玩家恢复进度。首次接纳响应与恢复边界在同一房间队列任务中完成；取消后的已接纳接入任务仍返回最终结果供索引登记，保持原关闭排水边界。

客户端的 V、E 与收到的最大帧号分离。旧未执行缓存不带入新连接；旧代次确认和旧连接回调不污染新代次。读取返回独立载荷，只有显式确认才释放缓存并推进E。确认上报取消、断连或响应未知时，不回滚已经执行的E，不自动重投；下一次Resume携带本地E。

## 本批有效断言

| 范围 | 已验证行为 |
| --- | --- |
| 原子恢复与历史 | H固定后Tick继续封帧；256帧窗口边界与32帧批次；错误时间轴、超窗或未来E不替换健康旧连接；历史覆盖明确失败，不结束其他健康玩家的房间 |
| 输入准入 | PVP_Input及PVP_Act均拒绝E尚未达到H的当前玩家；V/E单调且E≤V≤封帧；接纳新输入不抹掉恢复进度 |
| 缓存与所有权 | 接纳响应前先到实时帧与补帧合并；乱序去重；不能跨缺口推进V；外部修改读取副本不污染缓存；256帧和1MiB估算结构载荷上限 |
| 实时交接 | V=E=H=10时只收到12帧，Read返回已知缺口并释放准入位；调用方显式Catchup补齐11/12，不在Read内发送或后台重试 |
| 消费与重连 | E只能确认已交给消费者的连续帧；超时、取消和断连保留已执行E；Resume从E继续，丢弃旧未执行数据；旧代次确认拒绝，重连重新校准 |
| 取消与关闭 | Catchup取消后的迟到响应不推进V、不重投；Close解除读帧等待；已接纳房间接入任务完成后才发布索引；原宽限、旧连接及排水断言保留 |
| 正式KCP接线 | `TestFormalKCPRoomAdmissionAndShutdown` 使用正式Pvp装配与原生安全KCP，实际执行Join/Resume后补帧及Progress，再操作、离开和关闭；同时保留内部RPC、Gate绑定隔离断言 |
| 客户端入口 | `modules/player` 暴露状态/读取/补帧/确认，stdio登记对应命令；有限场景与外部脚本复用这组API，不另建帧状态机 |
| 协议 | 服务端、Go客户端、TS客户端由同一Actor声明生成；Bag/Rank与新增Join/Resume/Catchup/Progress/Frames的Go↔TS BON互通 |

## 实际运行

Go命令使用 `GOCACHE=/private/tmp/tx-go-build`。需要监听的测试已获本机执行授权；依赖仅使用既有本地etcd/Redis和测试专属命名空间，不连接云端。

| 工程与命令 | 实际结果与边界 |
| --- | --- |
| txgame/gen `./export-txgame.sh`、`./export-txbot.sh` | 成功；不手改生成产物，不修改txgen实现 |
| txbot `go test ./... -count=1` | 全包通过 |
| txbot `go test -race ./... -count=1` | 全包通过，包含断连/预取消确认、结束通知、实时缺口及场景完整输入核对断言 |
| txgame/server `TX_ETCD_ENDPOINT=127.0.0.1:2379 go test ./services/pvp/... -count=1 -timeout=120s` | 六包通过，实际执行正式KCP用例 |
| txgame/server 同范围 `go test -race ...` | 六包通过；最终修复后重新执行，实际执行正式KCP用例 |
| txgame/server `go test ./... -run '^$'` | 全包编译通过；不代表全库功能测试 |
| Go/TS协议互通 | 全部命令映射及Bag/Rank/PVP样本双向通过 |
| txclient `npm test`、`npm run build` | 110项中109通过、1项既有条件测试跳过；构建通过 |

[精简取证](t2-d3b-recovery-20261203.json)记录工程HEAD、相关源码摘要、命令及日志摘要。日志留在本机 `/private/tmp/tx-d3b`，不将临时依赖或密钥归档。

首次失败分开记录：新契约测试按RED→GREEN实施；协议互通发现样本将Go nil切片误写为TS空数组，修正样本后通过，BON未改变；沙箱禁止socket/tsx IPC时重新授权本机回归后通过。最终审查补验中，移除无用参数曾导致调用编译失败，已修正并重跑，不将失败算成功。

## 限制与下一批

- 本批没有运行E的完整普通包、多玩家、两宿主、stdin进程联动及弱网验收。更新后的 `tests/control-process.py` 已迁移显式读帧/确认，但未以D3-A旧运行结果冒充本批实测。下一批E应复验场景和控制进程。
- 当前消费者只验证连续顺序和载荷，不包含真实战斗核心、预测回滚或重建进程后的快照恢复。E是消费者报告的事实，服务端不能据此证明客户端模拟正确。
- 客户端1MiB限制计量保留的结构载荷估值，不包含Go分配器、map和临时解码开销；帧数另限256。12.8秒是50ms×256的历史跨度，不是承诺的可重连时长。
- H只表示本次固定恢复截止；实时帧持续增长，消费者仍需读取和确认。库不增加自动补帧、重投或后台发送调度。
- 大厅SID邮箱、累计Ack与短断回放保持独立。Due fork、tx运行时与txgen实现未改；不压测、不连接云端、不提交推送。

## 交付审查

已完成一次只读独立审查与ponytail-review，发现并修复：接纳成功响应覆盖已到达的结束通知、场景只核对CommandID而漏验目标帧和载荷、实时交接后已知缺口造成读帧等待。对应 `TestEndedAfterAdmissionResponseCannotReopenSession`、`TestConsumerChecksTargetFrameAndFullInputBeforeConfirm`、`TestReadReportsLiveGapAndAllowsExplicitCatchup` 均先复现失败，再通过修复；随后txbot全包race通过。没有遗留本批必须修复项，也未重新委派复审。更新的外部进程脚本只做语法核对，真实运行仍属于E。
