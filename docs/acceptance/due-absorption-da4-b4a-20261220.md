# DA4-B4a · Link、成员分派与位置视图

> 本文保留验收当时的结果。文中 `drpc/` 指当时的 `tx/internal/transport/drpc/`，该包已在 [GD4-D5](../IMPLEMENTATION_PLAN.md#gd4-d5) 退役。

2026-12-20，`feature/due-absorption`。按 [DA4](../IMPLEMENTATION_PLAN.md#da4) 和 [B3 交接要求](due-absorption-da4-b3-20261220.md#handoff)迁入 tx 内部。来源为 due-for-tx 的 internal/link 和 internal/dispatcher，基线与 [MIT 许可](../../third_party/due/LICENSE)见 [DA4-A](due-absorption-da4-a-20261220.md)。本批仅改 tx，保留上一批的 Due 工作副本修复。五个正式入口仍使用原内核。

## 1. 职责

~~~text
tx/
├── modules/actor/location/          首次分配权限、退出确认与条件清理
└── internal/
    ├── cluster/
    │   ├── link/peers.go            成员快照、两个观察者和连接池的所有权
    │   ├── link/node_client.go      上行、事件、内部定向投递和绑定等待
    │   ├── link/gate_client.go      下行、确认、订阅和 UID 重定位
    │   ├── registry/                etcd 登记和成员观察
    │   └── locator/                 Redis 权威绑定、条件删除和位置通知
    └── transport/drpc/              建连、写入、请求关联及传输关闭
~~~

- [成员分派](../../internal/cluster/link/peers.go)同步装入首份名单，后续一次发布同一快照的地址、路由和事件订阅。实际工程只使用随机分派，未迁入未装配的轮询和加权轮询。无状态路由优先 Work，其次 Busy。按已有归属寻找路由端点时可命中 Hang，Shut 不接收路由和事件。成员是否登记、能否首次分配、能否投递分别判断。
- [Node 位置视图](../../internal/cluster/link/node_client.go)以 UID 和服务名为键，沿用 256 个分片。旧位置条件删除、绑定计数和释放在同一分片锁内。查不到路由端点时仅 Gate 可以在发送前重查一次，不能写入权威目录。上行未绑定仍按旧语义释放并丢弃。普通投递入队后不重投。
- [实体归属](../../modules/actor/location/location.go)继续使用原来的 Authority 和 Resources。允许创建时才对目标服务的 Work 候选执行 BindNodeIfAbsent，使用 Redis 返回的获胜者。旧宿主摘除且已确认正常退出后，按旧 NID 条件解绑。本地视图仅查询时不清理权威记录。ReleaseNodeBindings 只解除本节点关闭等待。
- [Gate 位置视图](../../internal/cluster/link/gate_client.go)对旧 GID 条件清理。UID 确认推送只有在收到明确会话拒绝且位置已改变时才允许向新 Gate 再提交一次。单播每次实际提交单独封装，间接组播在共享帧上为每个 UID 预留发送份额，未使用的份额单独归还。超时、断开和指定 Gate 的请求不会自动改派。

## 2. 失败取证与修正

| 触发条件 | 修复前观察 | 最终结果 |
| --- | --- | --- |
| 旧 Gate 解绑通知晚于新绑定 | 在 Due 工作副本用临时 overlay 重放，UID 42 的新缓存被删除。未涉及 Redis 权威删除 | tx 按旧 GID 条件清理。迟到回执和通知均保留新位置，旧版通知路径本批未改 |
| 订阅已建立，首次 Next 尚未执行 | 在 [Locator 事件分发入口](../../internal/cluster/locator/namespace_test.go)注入已收到的绑定，原 running 标记导致丢弃 | 移除标记，建立观察者即接收已到达的事件，继续使用原 1024 条有界队列。Pub/Sub 仍为尽力通知 |
| TCP 接通但无握手响应 | 设置 150 ms，首轮超时后再等 250 ms 仍未返回 | 连接池（`drpc/pool.go`）为同一次冷建连共享总期限，覆盖全部位置和重试，失败后可由后续请求重新建立 |
| 重定位读取 Redis 期间成员更新 | 用 Redis 命令回调发布新端点，初版仍使用查询前的名单，返回端点不存在 | [重新定位](../../internal/cluster/link/link_test.go)在查询返回后重读路由，保留原服务与权限，单次重查命中新地址 |
| 十轮乱序 race | 测试端在启动后直接写入解绑钩子，服务端并发读取 | 仅测试夹具改用通道同步，新一轮全部通过 |

## 3. 验收

Go 1.27.0，darwin/amd64，GOMAXPROCS=4。专用 etcd 3.5.15、Redis 8.8，独立命名空间及 Redis DB 13。本批普通和 race 各通过 **87 项**顶层测试，集合相同，无跳过。其中 Link 11、Actor location 10、Locator 6，其余登记、协议和传输 60。两项临时探针不计入该总数。

- [首次绑定集成回归](../../modules/actor/location/link_test.go)使用 16 个并发请求，分别走当前 Authority 和借用新 Link 的 Resources。首次及退出确认后的重新竞争均返回同一个获胜者。只摘除未确认时两入口均拒绝改派。迟到解绑后重新读取 Redis 和本地位置。当前公开契约仍引用 Due，成员类型、错误和 Proxy 变参转换仅在测试文件中，DA4-C 切换时删除转换并保留断言。
- [Node](../../internal/cluster/link/node_test.go)验证路由授权、同 CID 上行和事件交接顺序、Node 定向投递、摘除不解绑、投递前重定位，以及 32 路并发释放和迟到通知。对端采用 DRPC 测试 Provider。
- [Gate](../../internal/cluster/link/gate_test.go)以两个真实 DRPC 端点验证换址、同址拒绝、直达不改派、BON 正文、广播和组播数量、绑定、订阅、共享观察者独立关闭。真实 TCP 对端停读直至调用超时，再校验 6 MiB 正文和下一条回执。
- 临时 overlay 在客户端已取帧、尚未批写时直接阻塞写者。250 ms 调用超时后，帧长 6,291,493 字节，DRPC 头、客户端头和正文引用数均为 1。放开写者后正文逐字节一致，迟到拒绝未干扰下一次确认。普通及 race 均通过，正式实现不含探针。
- [连接](../../internal/cluster/link/link_test.go)验证 12 个并发借用者共用默认 5 条连接，全部握手成功才交出同一客户端，关闭后五条对端均观察到断开。另验证调用者单独取消、并发关闭中断未完成握手、关闭后拒绝借用、共享资源继续可用。
- 定向乱序 race 连续 10 轮通过。go vet 通过。无同级 Due 的独立副本中，新的集群和传输测试依赖无 Due，Link、Locator、DRPC 的 race 通过。Linux amd64、arm64 关闭 CGO 交叉构建通过。对照 DA4-A，三个服务端入口各 83 个 Due 包、两个工具入口各 52 个，集合不变，均未链接新内核。

在 tx 根目录复验。**仅可使用专用 etcd**，Registry 测试会压缩历史。Redis 使用专用测试实例。

~~~sh
export GOWORK=off GOPROXY=off GOTOOLCHAIN=local GOMAXPROCS=4
: "${TX_DUE_REGISTRY_DEDICATED_ETCD:?请设置独占 etcd 地址}"
: "${TX_LOCATOR_TEST_REDIS:?请设置测试 Redis 地址}"
set -- ./internal/cluster/... ./internal/transport/... ./modules/actor/location ./protocol/...
go test -mod=readonly -count=1 -timeout=120s "$@"
go test -mod=readonly -race -count=1 -timeout=120s "$@"
go vet -mod=readonly "$@"
go test -mod=readonly -race -shuffle=on -count=10 -timeout=110s -run '^Test(LinkOwnership|Dispatch|NodeLinkDelivery|ReleaseBindings|SharedConnectionSet|RouteChangeDuringLookup|GateSharedWatch|GateRelocation|GateFanout|PushDeadlineWhilePeerPaused|ColdDialBudget|CloseDuringHandshake|WatchBeforeFirstNext)$' ./modules/actor/location ./internal/cluster/link ./internal/cluster/locator
~~~

<a id="handoff"></a>
## 4. 后续接线

- Gate 传入 [connectionsPerTarget](../../../txgame/server/assets/release/runtime.yml)，Node 沿用默认值 5。当前连接参数为队列 4096、写时限 0、调用和首次建连各 3 秒、拨号重试 3 次，发布模式重连耗尽后冷却 5 秒。旧版到 Gate 的外层持续建连改为有限等待。调用者可单独取消等待，Link 关闭才中止整个共享建连。
- Gate 上行传入已封装的客户端帧，失败释放与成功移交都由 Link 承担。下行 Message 接收编码方交出的只读字节，调用者不得复用在途数组。客户端协议、BON 编解码、SID 回放及物理连接仍归各自接入层。下批接回实际观测与会话委托。
- 宿主先关闭业务准入，按 Node 排水时机释放绑定等待，再关闭 Link，最后由资源所有者关闭 Locator、Registry 和外部客户端。成员摘除使后续查表不再命中旧端点。按地址缓存的连接仍随 Link 统一释放，未引入 [ADR 0004](../adr/0004-cluster-communication.md#remove) 后续的实例换代隔离。
- 未切换生成代码、应用或制品，未进行容量压测、真实进程排水和持久化回归。Authority 测试显式写入退出确认，只验证清理条件。
