# 集群链路排查顺序

先按失败时的构建和时间窗口对齐证据。txe2e 在运行目录保存 manifest.json、各实例日志、environment.json 和 observations.json。先取场景、二进制摘要、进程退出状态，再按下列步骤查协议响应或状态变化。日志未逐条记录成功调用时，用同轮客户端结果或测试观察点补证；历史通过记录只说明其原构建覆盖过该路径。[编排与日志命名](../../../../../txe2e/conftest.py) · [N3 普通包与专项归档](../../../../../txgame/docs/acceptance/evidence/n3-20261128/README.md)

## 大厅登录或 SID 回放失败

1. **拿不到票或连错 Gate node。** 从 Login HTTP 响应核对账号、角色列表、目标 Gate 实例及 WS 地址。无 HTTP 响应时查本轮 `login.log` 的监听地址和服务退出错误；拿到票后才转查该实例的 `gate.log`。HTTP 签票阶段应当尚未分配 SID。[签票与选角断言](../../../../../txgame/server/services/gate/native_login_http_test.go)
2. **WS 已连但没有 Ready。** 对照 Gate 控制响应查票据目标、选角结果和 Game node 的 Role 准备。账号就绪与角色 Ready 分开观察；角色 Ready 后首条上行应能直接分派。发现超时，转查下一节的服务发现、绑定和准备次数。CID 从 Gate 接入状态关联，客户端 Ready 不提供物理 CID。[登录失败与半接入断言](../../../../../txgame/server/services/gate/native_login_test.go) · [首次 Ready 发现延迟断言](../../../../../txgame/server/services/gate/native_login_discovery_test.go)
3. **Ready 后漏通知、重复回放或积压不降。** 对齐原 SID、旧/新 CID、客户端最后已消费的累计 Ack 和 Gate 邮箱积压。先分清原 SID 短断恢复与 Gate 重启后的重新登录，再查恢复请求携带的 Ack、回放顺序和消费后的确认。旧 CID 的 Ack 应返回 SessionChanged，积压保持；当前连接确认后积压应清零。Gate 出现“释放 SID 绑定失败”时按 sid 和错误核对关闭阶段。普通包场景和旧 CID 注入专项各有独立记录。[重启用例](../../../../../txgame/server/services/gate/native_login_restart_test.go) · [普通包结果](../../../../../txgame/docs/acceptance/n3-20261128-recheck.md) · [旧 CID 专项](../../../../../txgame/docs/acceptance/n3-20261128-special.md)

## 角色准备失败或 Actor 请求未到达

1. **确定寻址对象和入口。** 从失败的控制响应或调用错误取服务名、Route、玩家 UID、目标实体 ID。大厅建房查 Game node 的 Role actor 调用；内部调用 Room actor 按 RoomID 寻址；经 Gate node 的 Play 使用已建立的玩家服务绑定和本地 Actor 绑定。对照实际节点注册的 Route、生成 Handler 的可信来源及 Gate 开放范围。KCP 的 client 权限与 Gate 的开放集合分别核对。[正式四条路径与观察点](../../../../docs/acceptance/t2-g4-formal-20261205.md)
2. **核对宿主选择，再判断是否发过请求。** 对照该服务的 Registry 成员/端点、Locator 绑定和原 NID 正常退出确认。首次绑定竞争看两个 Resolve 是否得到同一获胜 NID、落败端激活次数是否为零。遇到旧 NID，未确认退出时应保留绑定并拒绝准备；已确认且成员摘除后按旧值条件清理。漏位置通知且旧端点不存在时只在首次发送前重定位一次。重点取准备次数、实际宿主和返回错误，发送后超时保留执行结果未知。[条件清理与准备次数](../../../../../txgame/server/services/gate/native_login_origin_test.go) · [首次绑定竞争实测](../../../../../txgame/docs/acceptance/n3-20261128-special.md) · [Due 定位缓存回归入口](../../../../docs/due-fork-retention.md)
3. **区分已发、已分派和已执行。** 对照 Gate、Game、Pvp 进程的同次请求及原 Seq 响应。Gate 上行核对 BindActor 与 Context.Next 的目标；内部 RPC 核对原调用方的完成结果。用 Handler 可观察的业务变化确认执行，例如同一房间 Actions 从 0 到 1。遇到关闭，再对齐成员 work→hang→removed、已开始 Handler、Procedure 和最终写回结果。[正式业务用例](../../../../../txgame/server/services/tests/duegame/internal_rpc_business_test.go) · [关闭专项](../../../../../txgame/docs/acceptance/n3-20261128-special.md)

## KCP 接不上、切网后停帧或无法操作

1. **先分安全握手和房间准入。** 正式 battle-resume 场景先看 `control.log` 的失败步骤及已写出的 `control/result.json`，再核对 txbot 的连接错误、目标 Pvp node 地址和本轮 `pvp.log`。握手失败先核对端点与配置的可信公钥；握手成功再按原 Peer、原 Seq 找 Connect/Resume 响应或 System_Error。对照 RoomID、成员资格、房间阶段和 Fightrole 持有的当前凭据。同局切网可复用原票；Leave 或资格失效后应拒绝。成功换代后旧代次输入应被拒绝。该流程直接进入 Pvp node。[接入契约](../../../../../txgame/docs/pvp-kcp.md) · [同局原票分层断言](../../../../../txgame/docs/acceptance/README.md#ticket-resume) · [正式 KCP 准入与排水](../../../../docs/acceptance/t2-g4-formal-20261205.md)
2. **Resume 成功后，先找第一个缺帧。** 按同一房间、时间轴和连接代次比较广播、Catchup 回包与客户端进度。V 是最大连续收帧号，E 是最大连续执行帧号。V 停在 318、已见 320/321 时查 319；单个在途补帧超时后重读 V，广播已补齐就消费，仍缺才在整轮期限内退避补取。查迟到 Seq 是否影响新请求、重复帧是否仅执行一次，以及终局或换代是否结束旧等待。Pvp node 可按 room 查“房间帧广播停止”或“发送确认帧失败”。[319 与超时夹具](../../../../../txbot/modules/battle/weaknet_test.go) · [广播日志位置](../../../../../txgame/server/services/pvp/modules/internal/room/manager.go)
3. **能收帧但不能操作。** V 在增长而 E 停滞时先看客户端执行与确认；E 在增长时核对服务端水位 S、观测年龄与 S−E。旧历史回包不能刷新水位。InputReady 开放后，再核对时间校准和目标帧窗口，最终以目标帧广播出现同一输入序号、指令号和载荷确认执行。入场水位 H 不阻塞实时广播。正式重连记录证明首次确认前已收到广播、操作进入目标帧；319 缺失和超时重查由虚拟弱网用例覆盖。两类结果分开引用。[正式重连与弱网证据](../../../../docs/client-protocol-txbot-plan.md#kcp-live-recovery)
