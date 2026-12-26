# 子服务、Actor 生命周期与业务模块复用

> 本地执行归实例独占的 [ActorRuntime](../server/cmod_actor_runtime.go)，归属交接归 [EntityHost](../server/cmod_entity_host.go)，单向投递和可选的 Actor 接收归 [OneWay](../server/cmod_oneway.go)。单代退出看 `Actor.Done()`，进程业务交接完成看 `Drained`。Debug 标记只反映消费循环起止。
>
> 2026-12-18 历史记录 · Due、tx、txgen 和 txgame 已完成 [A4-F 四仓联合验收](acceptance/actor-runtime-a4-f-20261218.md)。
>
> 2026-11-27 历史记录 · Role 按需创建并驻留至 Node 关闭，Room 业务结束显式销毁。SID 结束不再依赖 Game；本批证据见[驻留与独立关闭回归](acceptance/due-native-resident-20261127.md)。

## 职责导航

```text
tx/
├── server/cmod_actor_runtime.go        # [L3] 实例独占本地执行，协调开放、排水和退出
├── server/cmod_entity_host.go          # [L3] 承载资格、条件绑定和正常退出交接
├── server/cmod_oneway.go               # [L3] 单向收发，按需借用本实例的执行内核
├── internal/actorruntime/              # Kind、Actor、单邮箱和执行退出
├── internal/framework/
│   ├── service_host.go                 # 服务 Init、Start、Drain、Flush、Stop
│   └── shutdown.go                     # 进程级排水、写回与资源释放
└── modules/actor/
    ├── lifecycle/entities.go           # [L2] 宿主核验和本地 Kind 入口
    ├── call/call.go                    # 内部 Call 的完成与等待取消
    └── location/location.go            # 实体归属与正常退出核验

txgame/server/services/pvp/modules/     # [L4] 业务房间、Tick、截止和 KCP 终局
```

## 服务与 Actor

每个服务实例按需声明 [`actor-runtime`](api-reference.md#actor-communication)。Game、Pvp、Sched 即使同进程启动也各自持有一套静态方法、实例表和执行上下文。三个服务显式声明 `entity-host`，但只有 Game 和 Pvp 选择 `server.OneWayOptions{ReceiveActors: true}` 接收 Gate 上行和内部 Tell。[Sched](../../txgame/server/services/sched/registration.go) 使用 Unary，不启动单向监听。Login 和 Gate 无需本地 Actor。

```text
模组准备           创建本地执行内核，选中单向接收时挂接路由表
    ↓
全部服务 Init      登记 Kind 与共享 Handler，按需公开单向路由和 Unary 方法
    ↓
开放本地执行       按装配准备通信资源，服务 Start 可激活本地 Actor
    ↓
启动与输入准备成功  公布实例与端点，实体宿主取得首次分配资格
    ↓
StartInput        允许主动领取任务
```

[本地执行](../server/actor_runtime_test.go)可独立于通信启动。准备期间本地已能执行时，尚未公布的实例仍不能用 `EntityHost.BindLocal` 建立集群归属。启动失败按已完成的阶段[回滚](../server/node_startup_test.go)。在同一 ActorRuntime 内，每个 Kind、实体 ID 同时至多一代执行。每代独占一个有界邮箱，消息 UID 可与实体 ID 不同。

## 原生分派与显式回收

[Entities](../modules/actor/lifecycle/entities.go) 持有 Kind 和应用注入的宿主核验函数。实例、邮箱、玩家本地绑定及退出归 [Actor 内核](../internal/actorruntime/kind.go)管理。单向入口按[实例装配](design.md#oneway-messaging)选择路径。

~~~text
静态直入或有序 Router → 核验来源 → 按实体 ID 或显式玩家绑定查本地实例
定向调用    → Lookup 或 Activate → 本地命中直接复用
                                → Work 未命中 → 锁外核验宿主 → 复查或获准激活
                                → 准入拒绝 → 返回原错误
~~~

Busy 可复用已有实例，未命中直接拒绝。只有 `Entities.Lookup` 核验后复查仍为空才返回 `(nil, nil)`，由应用解释该时点的缺失。`Activate` 返回是否本次新建。两者都不重新选址。[发起方定位](actor-placement.md#按实体-id-调用)由 `Authority.Resolve` 查询 Locator 与 Discovery，核对同服务、实体承载资格及 Work 状态。

[目标实例授权](../internal/framework/runtime_access.go)同时用于冷建核验和邮箱提交。跨实例保留期限、取消及 Trace，替换 Provider 并隔离来源事务与缓存。同一实例内沿用原操作上下文。

[call.Do](../modules/actor/call/call.go) 一次提交对应一个结果出口。确认未开工时由拒绝方或消费者调用可选的 `NotStarted`。等待取消不触发回收，已开工可继续，panic 不能据此撤销或重投。只有本代句柄可请求 `RequestStop`，需等待的外部所有者在锁外等 `Done`，实例内不等自己。

### 应用编排边界

- Role 在登录和离线内部调用时按需创建，驻留至 ActorRuntime 关闭。短断、登出、顶号、SID 淘汰或调用取消都不销毁 Role。重复登录复用 Actor，仍执行正常业务校验和 BindGate。
- Gate 自行结束 SID、裁剪邮箱、清理订阅及释放用户绑定，不向 Game 发送 EndSession。Game 已关闭不妨碍 Gate 本地清理。Gate 重启仍须重新登录，旧 SID 不恢复。
- Room 由业务管理创建、成员、Tick 和截止。[Pvp](../../txgame/server/services/pvp/binding.go)只允许内部 Create 冷建通信实例，正常结束在 KCP 终局发送与连接回收后请求本代停止。未开工和建房失败的处理见 [ADR 0003](adr/0003-actor-runtime.md)。查询方不负责销毁，停止通信实例不删除 Locator 或业务数据，也不证明客户端已收到通知。
- Pvp 停服时先等 ActorRuntime 完成已开始的 Handler 并回收 Actor，再由[业务 Flush](../../txgame/server/services/pvp/service.go)停止 Tick、提前结束对局和尝试通知。正常对局结束时则先通知再请求停止 Actor。停服不承诺迁移、自然打完或异常恢复。

Actor 数量可能随服务实例生命周期内访问过的实体增加。当前没有 TTL 或通用容量回收，常驻 Actor 不要求 GD 永久常驻。没有业务显式结束点的 Actor 随所属 ActorRuntime 关闭收尾。

## 排水与写回

[宿主](../internal/framework/shutdown.go)关闭服务外部准入，先停领并等待已领取的可靠任务回调退出，再封闭各实例的执行准入，通知发现目录停止分配。普通 Tell 尚未开始时可以丢弃。已开始的 Handler 可以收尾。服务后台任务收到退出通知后，宿主等待 [Actor、关闭钩子和追加 Task](../internal/actorruntime/runtime.go) 实际退出，再收尾在途 RPC、已接纳 Procedure、服务 Flush 和必要写回。

等待者超时不能证明原钩子已完成。执行者须等已接纳工作实际退出，不能因取消而提前释放存储。数据所有者在总期限内有限重试。正常交接要求所有实体宿主完成退出确认并撤销业务登记，才可发布 [Drained](adr/0006-service-assembly.md#drained)。物理资源由 Stop 继续释放。

实例消失不等于完成写回。有效目录确认旧实例缺席且正常退出证明成立后，才按旧实例 ID 条件清理 UID 绑定，不因失联自动迁移。见 [Actor 归属](actor-placement.md)和 [N2 历史证据](acceptance/due-n2-capability-evidence.md)。
