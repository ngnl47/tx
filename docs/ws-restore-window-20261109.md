# WebSocket 恢复积压：传输窗口修复（2026-11-09）

## 结论与证据边界

原 SLG 失败记录显示恢复接入后 WebSocket 很快关闭、离线通知未追平，但没有保留关闭原因。本轮原配置完整复跑两次均通过，不能从原日志直接还原那一次的原因。

已在真实共享 gRPC 流中确定性复现同类故障：逻辑邮箱有 128 条未确认下行，恢复后 Agent 消费者暂未调度，MsgQ 连续推送，第 65 条填不进 64 条临时队列，触发 ErrMailboxBackpressure 并取消接入。原恢复探针按同样的链路表现为未追平；同时，组合错误中的 context.Canceled 会让日志误判为普通关闭。

这不是逻辑邮箱 1024 条 / 8 MiB 超限，也不是客户端 Ack 提前裁剪的证据。纯 WebSocket 隔离实验 100 次、每次 128 条约 16 KiB、共 12,800 条均成功，未观察到解码错误或非预期关闭；该实验不包含 gRPC 会话队列，不能替代框架回归。

## 最小修改

- 保留每会话 64 条接收窗口；MsgQ 按额度发送，耗尽仅暂停该会话。
- Agent 消费每 32 条后单向归还一次 CREDIT；不增加逐条回执，不提前发送业务 Ack，不改变上行协议。
- 等待窗口受会话取消控制，关闭和顶号不等待新额度；共享流的控制请求及其他会话继续处理。
- 非正常原因不能因同时出现 context.Canceled 被日志吞掉；没有添加自动重投或扩大队列。
- proto 使用固定 protoc v7.36.0 入口重新生成，未手改产物。

协议新增 CREDIT，Agent/MsgQ 须协调升级；本轮不增加旧版本兼容模式。普通应用、客户端业务协议和公共 MailboxStreamSession 方法保持不变。

## 回归

- `TestMailboxRestoreWindowPausesWithoutDisconnecting`：修改前连续 20 次在第 65 条触发背压；修改后核对队列仍为 64、同流健康会话可接收、恢复 128 条按序完整、没有 Ack 时邮箱仍保留 128 条、正常关闭成功。
- `TestMailboxRemoteSlowSessionCanRestoreWithoutLosingUnackedMessages`：窗口暂停后主动关闭并重新恢复，全部未确认下行保留；另一会话取消不影响恢复后的会话。
- 保留违规对端超窗发送的隔离测试，不把错误数据丢弃后继续作为成功。
- `TestConnectionCloseKeepsMailboxFailureVisible`：组合取消与背压修改前误判正常，修改后保留错误；单纯取消仍正常。
- Agent/MsgQ 全包普通与 race 测试通过；两个恢复窗口/关闭专项在 race 下各重复 20 次通过。

## 原始记录

- 原始失败：`tx-artifacts/account-access-20261109/txgameslg/20261109-170758.596745000`。
- 本轮修复前正式包：`tx-artifacts/ws-restore-20261109/reproduce`、`diagnostic`；后者只有临时满队列诊断，诊断代码已删除。
- 纯 WebSocket 隔离脚本与结果：`/private/tmp/tx-ws-burst-reproducer/`。
- 正式包沿用完整会话、容量、退出和清理断言；不跑云测试，不测容量最优值，不声称本轮证明持续流量 99.99%。

## 修复后的正式包结果

SLG 使用原入口完成完整生命周期验收：账号接入、跨实例建角与借号，TCP/WS 原 Session 恢复、离线下行、容量边界、MsgQ 停止后的旧邮箱拒绝、正常排水与 ownership 清理均通过。13 次停止均 exit code 0。TCP 和 WS 恢复的下行序号均由 761 推进至 889（128 条），恢复不重投上行，随后新 Ping 正常。

正式包与 SHA256 见 [机器索引](validation/ws-restore-window-20261109.json)。测试日志：`/private/tmp/ws-window-tests.log`、`/private/tmp/ws-window-race.log`、`/private/tmp/ws-window-repeat.log`。独立实现审查未发现必修项；未新增管理、自动重试或旧版本兼容模式。
