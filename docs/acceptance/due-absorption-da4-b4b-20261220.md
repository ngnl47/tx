# DA4-B4b · Gate、Client 与会话委托

2026-12-20，`feature/due-absorption`。按 [DA4](../IMPLEMENTATION_PLAN.md#da4) 和 [B4a 交接要求](due-absorption-da4-b4a-20261220.md#handoff)迁入 tx 内部。来源为 due-for-tx 的 cluster/gate、cluster/client，基线见 [DA4-A](due-absorption-da4-a-20261220.md) 和 [MIT 许可](../../third_party/due/LICENSE)。保留 [B3 工作副本修复](due-absorption-da4-b3-20261220.md)。本批仅改 tx，未切换正式入口、模板或生成物。

## 1. 接入与交付

~~~text
玩家 WS → Gate 登记 CID → 本地接入控制 → 允许的业务帧 → Link → Node
                           └ 拒绝帧入队 → 关闭当前连接

Node 下行 → Gate 委托 ┬ SID 接管或拒绝 → 由邮箱决定接纳、回放和 Ack
                     └ 剩余物理目标 → 原生连接发送

独立 Client → KCP 安全握手 → Pvp 直连
~~~

- [Gate](../../internal/cluster/gate/gate.go)先建立 Node 视图，再启动 DRPC 和玩家监听，登记成功后接纳。玩家使用 WS，TCP 只用于回归。Gate 不创建隐藏 Node。包头在本地解析一次，控制帧和拒绝帧由接入层处理，转发时整帧交给 Link。保留物理连接计数和失败分类回调。
- 同一 CID 先执行接入回调并尝试投递 Connected，再允许首次绑定和业务转发。绑定成功后异步投递 Reconnected，发送前核对当前连接，不能用绑定回执推断远端已执行事件。收发退出后执行断开回调，摘除物理索引，再清理归属并尝试投递 Disconnected。没有登记的连接不触发应用断开回调。
- [Client](../../internal/transport/client/client.go)在拨号前装配回调。配置验签时，验证成功并将完成帧入队后才开放业务消息。[收发](../../internal/transport/client/conn.go)按连接串行交付回调，加密与发送入队共用顺序。接收正文只在回调内有效。关闭中止在途拨号和握手，并等待连接回调退出。
- [物理索引](../../internal/cluster/gate/session.go)只维护 CID、UID 和原生订阅。索引锁内不调用委托、不等待网络。普通上行直接读连接上的 UID。[委托](../../internal/cluster/gate/delivery.go)借用只读帧，持有到回调结束后须复制。单播在物理查找之前交给委托。批量和订阅即使没有物理收件人也交给委托。批量按已处理 CID 排除，订阅按请求身份排除。部分成功返回实际接纳数，整批只报告一次失败分类。
- [短断绑定](../../internal/cluster/gate/binding.go)按 UID 串行访问 Locator，按 CID 串行更换身份。每份资格只扣减一次。释放失败可重试条件清理，无保留资格且无本地连接时才按旧 GID 删除。SID、频道、未确认帧与累计 Ack 继续由 [msgq](../../modules/msgq) 管理。

## 2. 实测证据

Go 1.27.0，darwin/amd64，GOMAXPROCS=4，独占 etcd 3.5.15 和 Redis 8.8。tx 普通与 race 各 **169 项**顶层测试，集合相同，无跳过。包含上批范围 87 项、Gate 10 项、Client 3 项、msgq 69 项。新增的 14 项均通过随机顺序 race 10 轮，go vet 通过。

| 路径 | 实际验证 |
| --- | --- |
| [接入与关闭](../../internal/cluster/gate/gate_test.go) | WS 非法来源拒绝，非法控制请求和坏帧先收到拒绝再断开，无需 Node。通过真实 DRPC 观察连接、绑定事件、四条连续上行及断开。远端事件处理阻塞不拖住 Gate 关闭。另验监听冲突回滚、并发关闭、Hang 期间拒绝恢复 Work、上行等待对端握手时关闭 |
| [客户端](../../internal/transport/client/client_test.go) | WS 接通即下发首帧。KCP 验签、双向加密、96 条并发上行、无效下行不进入回调。错误公钥、对端断开、取消和主动关闭中止握手 |
| [混合委托](../../internal/cluster/gate/delivery_test.go) | 三条真实 TCP 连接混合投递。受管目标接管或拒绝后均无物理补发，其余两条收到频道、组播和广播。核对零接纳、部分接纳和单播各分支的缓冲归还 |
| [绑定交错](../../internal/cluster/gate/binding_test.go) | Redis 写入后暂停回执并注入超时，旧连接失败不能覆盖替换者。解绑等待期间同 UID 重新绑定须等待，不同 UID 即便同分片也能继续。核对重复释放、换 UID 和新 GID 保护 |
| [短断恢复](../../modules/msgq/gate_test.go) | 两条 WS 连接、真实 Link、DRPC、Redis Locator 和本地邮箱，准入存储使用测试实现。断开前一条未确认，短断期间按 UID、旧 CID 和频道追加三条。新 CID 恢复原 SID，旧 CID 的 Ack 返回 ErrSessionChanged，四条按 1～4 回放，原始请求序号始终为 19。新 CID 累计确认后条数和字节归零。Gate 关闭保留资格，邮箱停止后释放才解绑 |

**临时应用互通单列。** 在 txgame/server 副本中使用临时类型适配和专用端点。新 Gate 接旧 Node、原 [登录控制](../../../txgame/server/services/gate/control.go)、[下行委托](../../../txgame/server/services/gate/downlink.go)及 Redis 会话存储，普通与 race 各通过 25 项，覆盖登录、拒绝、恢复、跨 Gate 替换、频道溢出、预算、心跳及关闭。新 Client 接原 [Pvp 网络服务](../../../txgame/server/services/pvp/network)，普通与 race 各通过 7 项，含明文拒绝、旧连接隔离、排水末次通知和静默连接回收。临时适配含缓冲转换，未保留到正式代码。此结果仅证明所测链路互通，未验收正式组合部署或性能。

**依赖与构建。** 无同级 Due 的独立副本中，新集群和传输测试依赖不含 Due，Gate 和 Client 的 race 通过。两个内部目录在 Linux amd64、arm64 关闭 CGO 交叉构建通过。五个模块的测试依赖可解析。对照 [冻结清单](evidence/da4-a-20261220/due-packages.tsv)，三个服务端入口各 83 个 Due 包，两个工具入口各 52 个，集合不变，均未链接新内核。

## 3. 仓库内复验

在 tx 根目录执行。必须使用独占测试实例，Registry 测试会压缩 etcd 历史。Gate 和 Locator 使用 Redis DB 13。以下命令不含临时应用副本。

~~~sh
export GOWORK=off GOPROXY=off GOTOOLCHAIN=local GOMAXPROCS=4
: "${TX_DUE_REGISTRY_DEDICATED_ETCD:?请设置独占 etcd 地址}"
: "${TX_LOCATOR_TEST_REDIS:?请设置独占 Redis 地址}"
export TX_REDIS_ENDPOINT="$TX_LOCATOR_TEST_REDIS"
set -- ./internal/cluster/... ./internal/transport/... ./modules/actor/location ./modules/msgq ./protocol/...
go test -mod=readonly -count=1 -timeout=120s "$@"
go test -mod=readonly -race -count=1 -timeout=120s "$@"
go vet -mod=readonly "$@"
go test -mod=readonly -race -shuffle=on -count=10 -timeout=120s -run '^Test(Gate.*|DelegateOwnership|EarlyMessageAndClose|HandshakeInterrupted|SecureClient)$' ./internal/cluster/gate ./internal/transport/client ./modules/msgq
~~~

<a id="handoff"></a>
## 4. 关闭与后续接线

内部 Gate 按[现行应用关闭路径](../../../txgame/server/services/gate/network.go)合并原 Gate 的 Close 和 Destroy。进入 Hang 后取消上行等待，主动关闭玩家监听和物理连接，等待断开回调。随后进入 Shut，撤销登记，关闭 DRPC，等本地任务退出，再关闭 Link。普通连接事件只等待本地提交尝试。宿主仍须按[服务停止顺序](../../../txgame/server/services/gate/registration.go)结束会话控制和邮箱、释放绑定，最后关闭共享 Locator 和 Registry。Gate 不持有 SID 生命周期。

DA4-B4c 接入 Node 和静态 Actor 分派时区分本地投递、远端准入和执行完成。DA4-B4d 联合核对事件、消息所有权和排水。DA4-C 成套切换公开接线、观测与生成物。本批未做正式进程停服、持久化或容量验收。
