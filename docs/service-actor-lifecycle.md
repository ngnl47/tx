# 子服务、Actor 生命周期与业务模块复用

> 2026-12-18 · Due、tx、txgen 和 txgame 已完成 [A4-F 四仓联合验收](acceptance/actor-runtime-a4-f-20261218.md)。Debug 标记只反映消费循环起止。单代退出看 `Done`，进程正常交接看收尾成功及退出确认，持久化另行读回。
>
> 2026-11-27 历史记录 · Role 按需创建并驻留至 Node 关闭，Room 业务结束显式销毁。SID 结束不再依赖 Game；本批证据见[驻留与独立关闭回归](acceptance/due-native-resident-20261127.md)。

## 职责导航

```text
tx/
├── server/cmod_node.go                 # [L3] 每逻辑服务一个 Due Node
├── internal/framework/
│   ├── service_host.go                 # 服务 Init、Start、Drain、Flush、Stop
│   └── shutdown.go                     # 进程级排水、写回与资源释放
└── modules/actor/
    ├── lifecycle/entities.go           # [L2] 宿主核验和本地 Kind 入口
    ├── call/call.go                    # 内部 Call 的完成与等待取消
    └── location/location.go            # Due 绑定与正常退出确认

txgame/server/services/pvp/modules/     # [L4] 业务房间、Tick、截止和 KCP 终局
```

## 服务与 Actor

清单只登记，各服务自行组合 CMod。Game、PVP 同进程也分别拥有 Node，跨 Node 走 Due。Login 单启不创建 Node。全部服务完成 Init 后，Node 发布 Work，服务可在 Start 中使用通信能力。全部 Start 成功并启用会话发号后，宿主开放本地业务准入。启动失败须结束启动并清理。见[服务就绪回归](../server/node_test.go)。

通信 Actor 使用 Due 原生邮箱串行执行。启动前按 Kind 装配共享 Handler。每个 Kind、实体 ID 同时至多一代执行，消息 UID 可与实体 ID 不同。

## 原生分派与显式回收

[Entities](../modules/actor/lifecycle/entities.go) 只持有 Due 的 Kind 和应用注入的宿主核验函数。实例、邮箱、绑定及退出归 Due 所有。

~~~text
普通 Router → 核验来源 → Context.Next → 按实体 ID 或显式玩家绑定查本地实例
定向调用    → Lookup 或 Activate → 本地命中直接复用
                                → Work 未命中 → 锁外核验宿主 → 复查或获准激活
                                → 准入拒绝 → 返回原错误
~~~

Busy 可复用已有实例，未命中直接拒绝。只有 `Entities.Lookup` 核验后复查仍为空才返回 `(nil, nil)`，由应用解释该时点的缺失。`Activate` 返回是否本次新建。两者都不重新选址。直接查 Registry 的 `Authority.Resolve` 只接受同服务的 Work 宿主。

[call.Do](../modules/actor/call/call.go) 一次提交对应一个结果出口。确认未开工时由拒绝方或消费者调用可选的 `NotStarted`。等待取消不触发回收，已开工可继续，panic 不能据此撤销或重投。只有本代句柄可请求 `RequestStop`，需等待的外部所有者在锁外等 `Done`，实例内不等自己。

### 应用编排边界

- Role：登录和离线内部调用按需创建，驻留至 Node 关闭。短断、登出、顶号、SID 淘汰或调用取消都不销毁 Role；重复登录复用 Actor，仍执行正常业务校验和 BindGate。
- Gate：自行结束 SID、裁剪邮箱、清理订阅及释放 Due 用户绑定，不向 Game 发送 EndSession。Game 已关闭不妨碍 Gate 本地清理；Gate 重启仍须重新登录，旧 SID 不恢复。
- Room 由业务管理创建、成员、Tick 和截止。[Pvp](../../txgame/server/services/pvp/binding.go)只允许内部 Create 冷建通信实例，正常结束在 KCP 终局发送与连接回收后请求本代停止。未开工和建房失败的处理见 [ADR 0003](adr/0003-actor-runtime.md)。查询方不负责销毁，停止通信实例不删除 Locator 或业务数据，也不证明客户端已收到通知。
- PVP 停服：先 Node.Close 等待已开始 Handler 并回收 Actor，再由业务 Flush 停止 Tick、提前结束对局和尝试通知。它不等价于正常对局的“通知后销毁”，不承诺迁移、自然打完或异常恢复。

Actor 数量可能随 Node 生命周期内访问过的实体增加；当前接受这一取舍，不增加 TTL 或通用容量回收。常驻通信 Actor 不要求 GD 永久常驻。Account/Sched 等内部入口同样不保留离线自动回收兼容路径。没有业务显式结束点的 Actor 随 Node 关闭收尾。

## 排水与写回

进程停止外部准入后，先等已领取的可靠任务回调完成，再关闭 Node。普通 Tell 尚未开始时可以丢弃；已开始 Handler、已接纳 Procedure 和待写数据完成排水。完整 Node.Close 结束后才做最终写回及正常退出确认，最后注销并释放依赖。

Container 等待到期不证明原 Hook 已完成；数据所有者在总期限内有限重试，最终失败记录具体错误并非零退出。不能因取消而提前释放仍被使用的存储，也不能把 drained 当作完整 Stop 成功。

实例消失不等于完成写回。旧 UID 绑定仅在正常退出确认成立后按旧 NID 条件清理，不因失联自动迁移。见 [Actor 归属](actor-placement.md)和 [N2 当前能力证据](acceptance/due-n2-capability-evidence.md)。
