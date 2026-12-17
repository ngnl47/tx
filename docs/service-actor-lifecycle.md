# 子服务、Actor 生命周期与业务模块复用

> 2026-11-27：Role 按需创建并驻留至 Node 关闭，Room 业务结束显式销毁。SID 结束不再依赖 Game；本批证据见[驻留与独立关闭回归](acceptance/due-native-resident-20261127.md)。

## 职责导航

```text
tx/
├── server/cmod_node.go                 # [L3] 每逻辑服务一个 Due Node
├── internal/framework/
│   ├── service_host.go                 # 服务 Init、Start、Drain、Flush、Stop
│   └── shutdown.go                     # 进程级排水、写回与资源释放
└── modules/actor/
    ├── lifecycle/entities.go           # [L2] 按需创建、显式销毁与 Node 关闭
    ├── call/call.go                    # 内部 Call 的完成与等待取消
    └── location/location.go            # Due 绑定与正常退出确认

txgame/server/services/pvp/modules/     # [L4] 业务房间、Tick、截止和 KCP 终局
```

## 服务与 Actor

清单只登记，各服务自行组合 CMod。Game、PVP 同进程也分别拥有 Node，跨 Node 走 Due。Login 单启不创建 Node。全部服务完成 Init 后，Node 发布 Work，服务可在 Start 中使用通信能力。全部 Start 成功并启用会话发号后，宿主开放本地业务准入。启动失败须结束启动并清理。见[服务就绪回归](../server/node_test.go)。

通信 Actor 使用 Due 原生邮箱串行执行。首次请求共享激活，Handler 登记完成后才执行；后续请求复用当前激活。不同 UID/Kind 的邮箱独立。

## 原生分派与显式回收

客户端普通 Route 直接使用 `Context.Next()`，由 Due 的 `BindActor(玩家UID, Kind, ActorID)` 分派；普通帧不承担冷创建或历史绑定恢复。内部调用经 `Entities.Prepare(ctx, UID)` 取得同一激活，不返回释放闭包。

本地 `Entities.Prepare` 在 Work 和 Busy 下都可以复用已有激活。缺少激活时先核对归属，创建前要求节点处于 Work 且未关闭。直接查 Registry 的 `Authority.Resolve` 只接受同服务的 Work 宿主，不能由本地热访问推断权威定位也接受 Busy。

- Role：登录和离线内部调用按需创建，驻留至 Node 关闭。短断、登出、顶号、SID 淘汰或调用取消都不销毁 Role；重复登录复用 Actor，仍执行正常业务校验和 BindGate。
- Gate：自行结束 SID、裁剪邮箱、清理订阅及释放 Due 用户绑定，不向 Game 发送 EndSession。Game 已关闭不妨碍 Gate 本地清理；Gate 重启仍须重新登录，旧 SID 不恢复。
- Room：业务所有者管理创建、成员、Tick 和截止，正常结束在 KCP 终局发送与连接回收完成后请求 `Entities.Destroy`。请求经原生 Invoke 串行执行，不中断已开始 Handler；等待销毁完成不表示客户端已收到通知。过期 Create/Act 由业务拒绝；没有业务实例承接的失败创建或操作通过同一结束入口清理通信 Actor，已有健康实例不受影响。销毁不删除 Locator 或数据缓存。
- PVP 停服：先 Node.Close 等待已开始 Handler 并回收 Actor，再由业务 Flush 停止 Tick、提前结束对局和尝试通知。它不等价于正常对局的“通知后销毁”，不承诺迁移、自然打完或异常恢复。

Actor 数量可能随 Node 生命周期内访问过的实体增加；当前接受这一取舍，不增加 TTL 或通用容量回收。常驻通信 Actor 不要求 GD 永久常驻。Account/Sched 等内部入口同样不保留离线自动回收兼容路径。没有业务显式结束点的 Actor 随 Node 关闭收尾。

不保留通用空闲计时、SID 驻留资格、逐消息 pending 或内部操作引用计数。Call 结果关联仍有自己的等待记录，它不管理 Actor 生命周期；取消不等于已开始 Handler 结束。Room 显式销毁后的旧句柄不自动指向下一代。

## 排水与写回

进程停止外部准入后，先等已领取的可靠任务回调完成，再关闭 Node。普通 Tell 尚未开始时可以丢弃；已开始 Handler、已接纳 Procedure 和待写数据完成排水。完整 Node.Close 结束后才做最终写回及正常退出确认，最后注销并释放依赖。

Container 等待到期不证明原 Hook 已完成；数据所有者在总期限内有限重试，最终失败记录具体错误并非零退出。不能因取消而提前释放仍被使用的存储，也不能把 drained 当作完整 Stop 成功。

实例消失不等于完成写回。旧 UID 绑定仅在正常退出确认成立后按旧 NID 条件清理，不因失联自动迁移。见 [Actor 归属](actor-placement.md)和 [N2 当前能力证据](acceptance/due-n2-capability-evidence.md)。
