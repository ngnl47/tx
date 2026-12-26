# DA4-B2 · 网络与登记定位迁入

2026-12-20 · **tx 内部接入和登记定位已通过定向验证。** 沿用 [DA4-A 基线](due-absorption-da4-a-20261220.md)的 Due fork `41ca232c095a49214e107c1aacf8054dba285fb0` 和 [MIT 许可](../../third_party/due/LICENSE)。复用 [DA4-B1](due-absorption-da4-b1-20261220.md) 的帧和缓冲，按 [ADR 0005](../adr/0005-due-absorption.md#packages) 保持内部可见性。正式入口仍用原内核，成套切换见[实施计划](../IMPLEMENTATION_PLAN.md#da4)。

## 1. 网络与握手

~~~text
WS 二进制消息 ─┐
KCP 字节流 ────┼→ packet 读帧 → 心跳／握手／数据回调
TCP 回归 ──────┘
接入方 Push → 有界队列 → 单写者 → 完成或失败后归还
           └→ 拒绝、超时 → 仍由调用方归还
~~~

- [连接](../../internal/transport/network/conn.go)共享读写、授权、心跳和关闭流程。每代物理连接使用独立句柄，省去连接对象复用时的身份重置和旧定时器跨代风险。代价是每次建连创建新句柄。帧继续池化。Connect 在首次读取前运行，Disconnect 等待读写和最后一次回调。回调内使用 Shutdown，外部通过 Close 或 Done 等待完成。
- [发送](../../internal/transport/network/socket.go)保持 WS 一帧一个二进制消息，分段正文使用同一个写入器。TCP 和 KCP 只顺带合并已经就绪的帧，每次至多 64 帧。保留 kcp-go 原有 MTU 1400、NoDelay 参数、WriteDelay 和 32/32 窗口。队列默认 1024，最小 128。关闭先停止接纳、唤醒阻塞的 Push，再排水或中断 I/O。写入完成和队列清理各负责自己持有的帧。
- [监听](../../internal/transport/network/server.go)使用项目实际接入范围。Gate 选择 WS 根路径并传入 Origin 策略。KCP 单独管理 UDP 套接字，停止接纳后等已有连接收尾再释放。TCP 服务于原生回归。未开放新的业务传输选项。未迁入未装配的代理、压缩和通用插件配置。
- [握手](../../internal/transport/handshake/handshake.go)保留协议标识、原套件顺序、RSA-PSS 与 SHA256、三次握手帧及[会话认证和重放窗口](../../internal/transport/handshake/session.go)。从项目提供的 PEM 读取密钥。握手完成仅建立安全会话，角色权限和房间准入仍归接入方。
- [内部端点](../../internal/transport/endpoint.go)保留明确的监听主机，通配地址沿用私网 IPv4 选择顺序。用正式 TCP 监听器取得端口，按原 `scheme://host:port?is_secure=...` 格式登记。B3 的 DRPC 与 Mesh 仍须分别核验监听创建时机、发布和关闭。未引入外网 IP 查询。

**后续装配须显式传入有效参数。** Codec 继续使用 4 字节路由、4 字节序号及项目正文上限。心跳和授权时限为 0 表示禁用。按 [Gate](../../../txgame/server/services/gate/network.go)、[Pvp](../../../txgame/server/services/pvp/network/server.go) 和 [txbot](../../../txbot/modules/transport/kcp.go) 传入当前参数。Gate 关闭主动检测并响应心跳，KCP 服务端检测间隔 10 秒，客户端 KCP 3 秒、WS 10 秒。保留原接入超时、[多网卡与 Pod 地址](../../../txgame/README.md#内部通信地址)及回放解包约束。本批没有修改项目配置读取。

## 2. 登记与定位

~~~text
etcd 成员快照 → 从 revision + 1 观察 → 同服务共享更新
                  └→ 历史压缩 → 重新读取完整名单 → 继续观察

Redis 首次绑定 → Lua 返回实际宿主 → 只有获胜写入发布事件
旧成员摘除 + 正常退出确认 → 调用方授权清理 → 按旧 NID 条件解绑
~~~

- [Registry](../../internal/discovery/membership/registry.go)使用独立的 etcd 客户端。保留 15 秒租约、5 秒拨号和 3 秒内部操作时限。[成员观察](../../internal/discovery/membership/watch.go)按服务共享一条 Watch。首次 Next 读当前名单，后续合并未消费的变化，观察者只拿快照副本。断流或压缩时重新获取快照，定期对账从新修订接续。重建期间 Services 直接查 etcd。
- [续租与注销](../../internal/discovery/membership/registrar.go)按成员串行。注销先取消该成员的续租与重建，再等待退出。删除和撤租共用调用方期限，任一路确认即可，均失败时保留两项错误。后续 Gate、Node 仍须保留注销错误至宿主收尾。
- [Locator](../../internal/cluster/locator/locator.go)借用 Redis 客户端，频道的 DB 来自该客户端。保留键空间、事件 JSON、显式覆盖、[首次绑定 Lua](../../internal/cluster/locator/bind_node_if_absent.lua)及按当前宿主比较删除。首次绑定脚本与原仓逐字节一致。广播失败不撤销已完成的写入。正常退出事实仍由 [location](../../modules/actor/location/location.go) 判断。
- 两种 Watch 的调用上下文只约束建立过程。原 [NodeLinker](../../../due-for-tx/internal/link/node.go) 和 [Mesh](../../../due-for-tx/transport/grpc/internal/client/builder.go) 建立后立即取消该上下文。订阅由 Stop 或所属资源关闭结束。[Redis 订阅](../../internal/cluster/locator/watch.go)按种类组合共享，最后一名观察者退出或根上下文取消时关闭当前 PubSub，唤醒阻塞的 Receive。后续宿主须先等 Locator 退出再关闭借出的 Redis 客户端。

## 3. 复跑与结果

本机 darwin/amd64、Go 1.27.0、GOMAXPROCS=4。使用专用回环端口的临时 etcd v3.5.15 和 Redis 8.8。**压缩影响整个 etcd 的历史，必须指向独占测试实例。** Redis 使用 DB 13 和随机前缀，只断开用例独立命名的订阅。未设置对应变量时外部依赖用例会跳过。

~~~sh
# 在 tx 目录执行。两个变量分别传入本轮专用实例的 host:port。
export GOWORK=off GOPROXY=off GOTOOLCHAIN=local GOMAXPROCS=4
: "${TX_DUE_REGISTRY_DEDICATED_ETCD:?需要独占 etcd}"
: "${TX_LOCATOR_TEST_REDIS:?需要测试 Redis}"
go test -mod=readonly -count=1 -timeout=95s ./internal/transport/... ./internal/cluster/... ./protocol/...
go test -mod=readonly -race -count=1 -timeout=95s ./internal/transport/... ./internal/cluster/... ./protocol/...
go vet -mod=readonly ./internal/transport/... ./internal/cluster/... ./protocol/...
~~~

| 本轮检查 | 结果 |
| --- | --- |
| 普通和 race | 各 50 项顶层测试通过，无跳过。端点 1、网络 8、握手 12、Registry 5、Locator 5、B1 和原 protocol 19 |
| [网络回归](../../internal/transport/network/network_test.go) | 真实 TCP、WS、KCP 按序收发与心跳，WS Origin、超限拒绝和未升级 HTTP 关闭，KCP 握手和双向加密，监听失败回滚，授权超时。net.Pipe 与可控时钟验证满队列超时、取消、阻塞写入、排水和断开顺序 |
| [端点](../../internal/transport/endpoint_test.go)与 [etcd](../../internal/discovery/membership/registry_test.go) | 实际端口在关闭前不可抢占，关闭后可重绑。DRPC 地址随快照读回。断线期间 A 注销、B 上线、C 状态改变，恢复首份名单与独立读回一致，保留历史时恢复 Range 为 0 次，压缩时为 1 次。随后继续收到更新 |
| 注销与失租 | 单独阻断删除或撤租仍可确认。双阻断约 501～502 ms 返回超时，原键随后随租约到期消失。迁入初版重建持锁令 500 ms 注销期限耗尽，TestDeregisterDuringRenewal 先失败，改为先取消成员任务后通过。最终两次注销用时约 7.1 和 5.8 ms，限本次注入场景 |
| [首次绑定](../../internal/cluster/locator/bind_node_test.go)与 [订阅关闭](../../internal/cluster/locator/watcher_close_test.go) | 16 个并发调用方得到同一宿主。独立订阅验证首次写入只发布一次，旧宿主迟到解绑不删除新记录且不误发事件。验证命名空间、最大 int64 UID、共享订阅、阻塞 Next、重连后关闭和外部客户端仍可用 |
| 重复回归 | 网络和 Locator 乱序 race 各 10 轮，Registry 共享观察与重建注销竞争乱序 race 各 3 轮 |
| 构建与依赖 | go vet 通过，Linux amd64 和 arm64 关闭 CGO 交叉编译通过。独立目录只有 tx 模块文件、新包及 tx 日志依赖，无同级 Due，测试依赖闭包无 Due，race 通过。五个正式入口的 Due 包集合与 DA4-A 相同，服务端三个入口各 83，客户端两个各 52，均未接入新包 |

**补充隔离验证。** 临时副本用 txgame/server 的模块选择，go-redis v9.22.0、grpc-go v1.83.1。tx 主模块仍为 v9.17.3、v1.82.1。两边沿用 etcd 客户端 v3.7.1。tx 增加与现有制品一致的 Gorilla WebSocket v1.5.3 和 kcp-go v5.6.72，x/crypto v0.51.0 转直接依赖。未修改其他仓库的模块文件。

- 用旧客户端连接新服务端，再反向互换，WS、KCP、TCP 六组都完成安全握手与双向加密收发。临时进程未带旧版 etc 配置目录，显式指定包头与密钥。WS、TCP 加密仅用于协议对照，未改变正式接入策略。
- 在副本中仅转换新旧成员快照类型，让现有 Authority 使用新 Registry、Locator 和真实 Redis 退出记录。新节点加入仍沿用旧归属，旧成员摘除但未确认退出时拒绝改派，确认后绑定新宿主，迟到清理不影响新绑定。该适配仅在临时验证中使用。
- 以上两组均通过普通和 race 检查。未跑正式制品跨进程验收、全链路持久化、压测和 Linux 运行测试。旧 DRPC 满载关闭与确认推送正文提前释放仍按 [DA4-A 已知问题](due-absorption-da4-a-20261220.md#7-已知问题与未验项)单独处理。
