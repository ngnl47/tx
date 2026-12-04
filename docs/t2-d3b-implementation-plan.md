# D3-B 有界追帧实施计划

更新：2026-12-03。状态：已完成；[本批有效证据](acceptance/t2-d3b-recovery-20261203.md)。主线入口为 [T2 计划](client-protocol-txbot-plan.md#t2-de-后续分批实施计划2026-12-03-确认)。

目标：复用 Fightroom 队列和 SModFrame 共享历史，客户端分批请求缺失帧，将历史与实时下行合并为连续、可显式确认的消费流。

执行：本会话按 executing-plans 连续实施，每项先补关键失败断言，再实现和定向回归；不提交、不推送、不扩大 Due fork、不进入 E、不连接云实例或压测。

本页描述 D3-B 原构建；当前历史保留与实时交接以 [T2-F4](t2-open-room-plan.md#整局帧历史与恢复) 为准，旧测试结果不代替 F4 验证。

## 原批次契约

- Actor 接口仍是唯一 Handler 来源；txgen 只重新生成现有 Go/TS 目标，不给客户端生成流程框架。内部 RPC、BON 与大厅 SID/Ack 不变。
- V 为客户端连续收到并保留的帧，E 为消费者显式确认的已执行帧，E≤V。服务端只能验证上报范围，不能将 E 当作可信战斗裁决。
- Resume 使用同一 RoomId/TimelineID 和保留状态的 E。连接重建时丢弃旧未执行缓存，从 E+1 恢复；首次 Join 从零帧开始。没有状态的进程重启不支持冒充 Resume。
- 在房间队列内核对历史、安装当前连接并固定恢复边界 H；无效恢复不得替换健康旧连接。恢复成功响应前到达的实时帧也进入客户端有界缓冲，不能丢失。
- PVP_Catchup 从 AfterFrame 后读取最多32帧，首次追赶只到固定 H；实时交接后的显式缺口读取可到当次 sealed。复用256帧环形历史，不冻结房间，不复制整局历史、不自动重投未知结果的输入。
- PVP_Progress 上报连续收到 V 和执行 E；仅当前连接可提交，进度单调且 E≤V≤已封帧。E达到 H 后允许恢复输入，仍需业务状态和有效时间校准。
- 客户端保留至多256帧、1MiB估算结构载荷的有界缓冲；超范围或容量明确失败。历史覆盖、时间轴不符、已结束房间明确拒绝，不跳帧、不伪造快照、不重建旧局。
- 使用 Resume/Join 响应的时间轴与 H，不从最大见过帧推断连续性。读取返回独立副本；确认仅覆盖已经交给消费者的连续帧。旧连接收到的迟到响应及旧批次确认不能推进新代次。
- txbot 的场景消费者只验证顺序与载荷后确认 E，不模拟战斗、不宣称恢复了真实战斗状态。

## 步骤与验收

### 1. 协议与服务端恢复

- [x] txgame/gen/cmd/fightroom.go：扩充 Join/Resume 返回时间轴和 H，Resume携带 E；新增 Catchup/Progress 请求响应；PVP_Frames携带时间轴。
- [x] room/recovery_test.go：可控时间验证历史边界、32帧分批、H不随Tick改变、旧连接、错误时间轴、E/V范围及回收后拒绝；先运行失败断言。
- [x] room/recovery.go：队列中建立恢复点、复制补帧、推进进度；ModFrame保存当前恢复进度，原输入序号与指令号独立。
- [x] battle/handler/接入白名单：复用当前凭据和 Binding，原连接响应，Join/Resume原子安装恢复状态，恢复未完成不能输入。
- [x] 固定脚本再生成服务端、txbot和txclient；定向 Go 测试、整包编译及 Go/TS BON 互通。

### 2. txbot 有界消费与恢复

- [x] battle/frames_test.go：实时先到、历史补齐、去重、连续性、复制所有权、V/E区分、帧数/字节上限、代次隔离。
- [x] battle/frames.go、recovery.go：有界缓存，ReadFrames/Catchup/ConfirmFrames；Confirm携带读取批次代次，不在收包回调执行用户逻辑，不增加后台发送调度。
- [x] session.go：Connect保留E并清除未执行缓存，Resume携带恢复点，先接纳新连接通知再完成响应；Input校验恢复完成，Close解除等待。
- [x] player API、control及scenarios/battle：共用读帧、补帧、确认入口；迁移仅观察最大操作号的Observer。人工通过battle.frames/catchup/confirm显式消费。
- [x] session/player/control定向测试：取消及迟到响应不推进、旧连接不污染、新连接重校准、仅发送一次、关闭排水；Go普通/race。

### 3. 回归、审查与文档

- [x] txbot go test ./...；txgame Pvp相关包普通/race、全包编译；txclient npm test与build；生成协议交叉编解码。
- [x] 定向本地KCP接线用例验证恢复协议；不运行E完整多玩家/两宿主验收，不将旧D3-A结果当作本批实测。
- [x] ponytail-review与独立差异审查，修复本批问题并复验；Due fork及tx运行时保持不变。
- [x] README、KCP提案、主线计划和验收报告记录本批实际结果、源码边界与未验证事项。

## 重点风险与处理

1. Join/Resume回复与实时通知并发：客户端在等待响应前设置新代次缓冲，响应只验证边界，不清掉已收的新帧。
2. 历史补发期间被覆盖：每次读都检查窗口，失败只终止该玩家恢复，不结束健康房间。
3. 确认上报取消、断连或超时：本地已执行事实不回滚；保留E，下次Resume从E继续，不重复执行，原请求不自动重投。
4. 输入确认与执行进度混淆：InputSeq/CommandID独立，E不由KCP ACK、Probe或帧最大值推进。
5. 房间结束及旧批次回调：当前Binding、时间轴及客户端读取代次联合校验；不在回调中复活房间。

审查收口：结束通知记入当前连接终态，禁止被入场响应覆盖；有限场景核对目标帧、InputSeq和完整输入载荷后确认E；实时交接后的已知缺口返回ErrFrameGap，释放操作准入位，由调用方显式Catchup。三项均先失败复现、再修复及全包race，不增加后台补帧调度。
