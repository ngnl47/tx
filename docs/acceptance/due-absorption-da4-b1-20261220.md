# DA4-B1 · 基础类型、缓冲与协议迁入

> 本文保留验收当时的结果。文中 `drpc/` 指当时的 `tx/internal/transport/drpc/`，该包已在 [GD4-D5](../IMPLEMENTATION_PLAN.md#gd4-d5) 退役。

2026-12-20 · **tx 内部编解码已独立通过定向验证，正式收发仍用原内核。** [迁移基线](due-absorption-da4-a-20261220.md)固定原始输入。[ADR 0005](../adr/0005-due-absorption.md#packages)限定公开边界，后续按[实施计划](../IMPLEMENTATION_PLAN.md#da4)接入。

## 迁入范围

从 Due fork `41ca232c095a49214e107c1aacf8054dba285fb0` 迁入所用的 core/buffer、packet、集群协议字段、internal/transporter/internal 下的命令和读帧逻辑。保留 [Due MIT 许可和版权声明](../../third_party/due/LICENSE)。本批仅有 Go 标准库和 tx 内部依赖。

~~~text
tx/
└── internal/transport/
    ├── errors.go   共用错误，供读写边界区分原因
    ├── buffer/     分级池、连续视图、分段持有与归还
    ├── packet/     客户端数据、心跳及握手帧
    └── drpc/       集群帧、17 个命令、响应码和参数
~~~

packet 和 drpc 各自使用 buffer 和共用错误，生产代码互不导入。客户端序号、DRPC 序号和 SID 累计 Ack 各有含义。两个编解码包都不解析 BON 正文，不依赖宿主、服务发现或 Actor。集群字段类型限于现行帧格式，不对外开放原生构造器和缓冲池。

实际收发只需在一份正文前逐层加头，保留这个组合即可。[Buffer](../../internal/transport/buffer/buffer.go)统一连续存储与分段视图，外层持有下一层的一份所有权，不向共享正文写入链表指针。固定宽度的数值由 encoding/binary 读写。未迁入通用 Reader、Writer、任意节点挂载、编解码插件登记及全局 SetPacker。原库单测中只服务这些通用接口的用例不按名称重建。

## 接线约束

~~~text
客户端字节 → packet.Read → 保留完整客户端帧及前置空间
                          → DRPC Deliver → 接收端拆除外头 → 按原帧读取业务消息

下行正文 → packet.PackMessage → DRPC Push → 接收端拆除外头 → 原客户端帧
~~~

- [Codec](../../internal/transport/packet/packet.go) 按显式配置构造，可并发读取。后续装配负责提供原有效值，沿用服务端和 txbot 的 4 字节路由、4 字节请求序号，并核对字节序、正文上限、时间戳和回放解包。非法配置返回错误，由启动方处理。未替换旧配置入口。
- 加头成功转交一份所有权，失败时原视图与责任留给调用者。Wrap 借用切片，发送结束前禁止复用。共享前声明使用份数，分发后每份释放一次。只读提取可并发，移动读位置要求独占。读取失败时编解码器释放其临时分配。无时间戳的心跳为只读常量帧。
- [客户端读帧](../../internal/transport/packet/read.go)保留 32 字节前置空间。单向 Deliver 和 Push 可分别回填 30 或 24 字节。共享、已移动或空间不足时另加头段。确认请求和多目标投递保留独立头段。成功加头只表示接管缓冲，不能证明发送或接收完成。
- DRPC（`drpc/frame.go`）保留含长度字段的 16 MiB 上限、心跳优先级、命令号和响应布局。原 Gate 客户端对组播目标数、频道字节数的检查由编码入口（`drpc/delivery.go`）承担，后续调用方应在失败时结算自己的一份正文。响应超时不能代替写者完成。

## 回归证据

本机 darwin/amd64，Go 1.27.0，`GOWORK=off GOPROXY=off GOTOOLCHAIN=local`。在 tx 执行以下命令。

~~~sh
go test -mod=readonly -count=1 ./internal/transport/... ./protocol/...
go test -mod=readonly -race -count=1 ./internal/transport/... ./protocol/...
go test -mod=readonly -race -count=10 -shuffle=on ./internal/transport/...
go vet -mod=readonly ./internal/transport/... ./protocol/...
~~~

| 检查 | 本轮结果 |
| --- | --- |
| 普通与 race | 各 19 项顶层用例通过，其中 buffer 4、packet 5、drpc 7、原 tx/protocol 3。新包另过 10 轮乱序 race。无用例包和子测试不重复计数，go vet 通过 |
| 原仓对照 | 冻结副本的 core/buffer、packet、内部 codes 与 protocol 普通及 race 各 124 项通过。两侧的用例范围不同 |
| 独立性 | 只复制 tx 的 go.mod、go.sum 及 internal/transport 到无同级 due-for-tx 的目录，普通和 race 均通过。新包 Linux amd64、arm64 关闭 CGO 交叉编译通过，未在 Linux 运行 |
| 正式入口 | 本机 go list 核对普通、txbench 标签及合服三种服务端入口、txbot 与 txbench。各自的 Due 包集合与 DA4-A 一致，五个入口均未依赖新包 |

**固定字节对照。** 从旧编码器提取 65 组字节，固化在[客户端测试](../../internal/transport/packet/packet_test.go)和集群测试（`drpc/frame_test.go`）。前者含大小端、三种路由宽度、四种序号宽度、握手和心跳共 28 组。后者含 17 对命令请求与响应、无 UID 事件、IPv6 和心跳共 37 组。新实现逐字节编码并直接解码旧样本。测试同时覆盖了跨段读取、错误码、截断、长度越界与分段正文。

**额外隔离对照。** 两版分别读取 11,520 组输入。覆盖上述 24 组宽度与字节序组合、5 种标志、8 种声明长度、6 种实际长度及直接和缓冲两种读取方式。帧类型、时间戳、错误、消息提取结果及剩余输入完全一致。临时用 `testing.AllocsPerRun(500)` 对照四字节正文加头和释放，路由与序号各四字节，大小端结果相同。预留池化路径均为 0 次分配，原始切片路径旧版为 5 次、迁入版为 1 次。只反映本机该段操作，未测网络吞吐或长期内存。

**复现与修正。** 首版通用加头在确认 Push 时也改写了独占正文，独立头部用例（`drpc/ownership_test.go`）先失败，按原投递路径限制回填后通过。截断带时间戳心跳时，普通读取返回 io.ErrUnexpectedEOF，缓冲 Peek 返回 io.EOF 并留下原字节。已用原库复现并分别锁定两个行为。共享回归验证了[并发分发与最后归还](../../internal/transport/buffer/buffer_test.go)。

**证据边界。** 这里验证到帧与缓冲的交接。尚未接入实际连接队列、超时与关闭、业务接纳或持久化。DA4-A 的[满载关闭、UID 确认推送与异常退出风险](due-absorption-da4-a-20261220.md#7-已知问题与未验项)仍在，单独分配确认头不能消除旧写者提前失去正文的问题。
