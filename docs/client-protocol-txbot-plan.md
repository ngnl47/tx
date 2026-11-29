# 客户端协议输出、txbot 与 PVP 直连分批评审

日期：2026-11-29。状态：P0 已确认，P1 隔离验证完成，P2 正式接线已完成，结果见文末。Due 基座改造已完成，交付提交和包身份见 [基线](acceptance/due-v268-delivery-baseline-20261128.md)。本页是下一阶段批次的唯一维护入口；不重开 N2/N3，不把既有验收视为 txbot/KCP 已通过。

## 已确认边界

- Go 声明继续作为源：Actor interface、scope/mode/route 注解、DTO 和引用的公共 data 类型不改为手写 .proto。
- txgen 生成 .proto 中间产物，再调用锁定版本的 protoc/插件生成目标语言协议。不手写第二套 DTO，不为了启动 txbot 临时维护另一套 Go/BON 客户端生成器。
- txbot 使用 Due Client，负责连接、发消息、校验响应与后续负载；不持有权威房间状态、不实现行为树。首期不作为集群 Node、不连接内部 RPC、不接 NATS。
- txclient 保留协议使用范例及有效验收；替代断言未通过前不删除现有入口。
- Pvp node 提供 KCP 客户端接入，txbot 是 KCP Client；大厅仍经 WebSocket Gate node。现有 client→Gate node→Game/Pvp node 及 Game↔Pvp 路径保留。
- SID 邮箱、累计 Ack 和大厅短断回放保留。战斗直连是否需要另一个恢复机制单独定约，不默认复用大厅 SID 或宣称 KCP 自动支持地址迁移。

## 当前实现核对

| 位置 | 当前事实与影响 |
|---|---|
| txgen/gen/config.go、scan_protocol.go、render_protocol.go | Go/TS 共用 Go 输入；P2 已启用正式 Protobuf 输出 |
| txgen/gen/templates/cmd_registry.go.tmpl、protocol.go.tmpl | 客户端正文为 Protobuf；内部 Call/Tell 保持 BON |
| txgame/gen/cmd/role_bag.go、role_rank.go | DTO 引用 GDItem、GDRankMember 等共享数据；含 map、指针、匿名嵌入，不能仅处理标量 Ping |
| txgame/server/gen/data/gditem.go | GD 类型含追踪/Store 状态，不是 proto.Message；不能直接交给 Due 原生 proto Codec |
| txclient/src/protocol/frame.ts | Due Route/Seq 外层，控制路由使用 JSON，417 封装回放序号与原业务帧；正文切换不应合并这几个序号 |
| Due encoding/proto、cluster/client/{conn,context}.go | 已有 proto Codec；Push 支持已编码 []byte，Context 可读取正文。SID/控制路由解析仍是 txbot 的应用协议职责，不需要因此扩展 Due |
| txgame/server/services/pvp/service.go | 现有 Node/Room actor 和独立业务房间；无公网 KCP 监听、战斗准入或直连响应路径 |
| Due network/kcp、cluster/gate/options.go、cluster/node/options.go | 有 KCP Server/Client；Gate 可装 network.Server，Node 未提供同样的 WithServer。不能把 Node 内部 RPC 当 KCP 端点 |

## 协议方案比较与建议

1. **建议：先做客户端协议投影与同批编码切换。** 仅导出 client 请求、响应、push 及可达的公共数据字段；保持现有业务 DTO/GD，txgen 自动生成 DTO↔Protobuf 的类型化转换。客户端线上正文统一切为 Protobuf，不保留 BON/Protobuf 双栈兼容。内部 remote Call/Tell、GD 存储编码本阶段保持不变，它们是不同协议边界，不是客户端兼容层。
2. 全部 cmd（含内部 RPC）一次迁成 protobuf 类型：可以扩大原生 Codec 覆盖，但会同时影响内部身份信封、共享 GD 类型、任务载荷和所有调用方。当前目标是独立客户端产物，不建议一次扩大。
3. 保留 BON、另造 Go 协议生成器：工程量可能较小，但违反此前已确认的方向，不采用。

方案 1 的代价是会生成转换代码，并不能同时让 GD 原类型直接实现 proto.Message。NodeFactory 使用按目标 Go 类型分派的 BodyCodec：客户端 pb.Message 使用 Protobuf，内部 DTO 使用 BON；不能把 Node 全局 Codec 改成只支持 Protobuf。Due Context.Parse 依赖 Node Codec，应用按目标类型分派的 Codec 已在 P2 接线，不扩大 Due fork。优先利用 Due 已编码字节入口与原生 BindActor/Context.Next，不增加运行时格式猜测或第二套 Actor 分派。业务不手写转换或重复定义字段；如不接受这个边界，应先重新选择方案，不能实现中默默扩大为方案 2。

### 已确认的编号与发布契约

- Go 声明继续作为唯一输入，不要求给 cmd 或嵌套 GD 字段手写 Protobuf 编号。每个投影 message 按输出字段名排序自动编号；相同输入可复现，允许新增、删除字段后重新编号。不维护历史编号清单或跨版本 reserved，不复用持久化 FieldID。
- 协议未变的逻辑更新可以在线滚动；涉及客户端协议布局变化则停服更新：关闭普通玩家接入与恢复、结束旧 SID 并排水、更新相关节点和客户端、白名单验收、开服。既有流程保证旧协议邮箱不跨版本继续使用，不扩展 SID 机制。
- 不增加协议指纹登录拦截。构建摘要只用于产物识别与发布取证；新增未使用的独立消息不等于已有消息不兼容。发布差异应区分新增独立消息与已有布局变化，不把全量摘要不同直接等同于无法通信。
- 上述边界仅适用于本批客户端业务正文；内部 RPC、JetStream 任务和 GD 存储编码不随自动编号改变。
- SID 邮箱、累计 Ack 和同版本短断回放继续保留；Route、请求 Seq、SID 下行序号的职责不合并。HTTP Login、Gate JSON 控制与 SID 信封仍沿用现有格式。

### P0 详细方案入口

[客户端 Protobuf P0 契约](../../txgen/docs/client-protobuf-p0.md) 维护投影规则、真实 Bag/Rank/PVP 示例、目录和版本方案。主线只维护批次与边界，避免两处复制完整规则。

已确认：匿名值嵌入展开；单值指针保留 presence，nil/空集合不区分；集合中的 nil 消息元素拒绝编码；TS 64 位整数使用 bigint；独立 Go 协议 module 不依赖服务端、tx 或 Due；工具版本锁定而不追踪 latest。P0 示例用于释义；实际生成及互通证据见 [P1 记录](../../txgen/docs/acceptance/client-protobuf-p1-20261129.md)。

## 分批实施与验收门槛

P0、P1、P2 已获批准；P3 及后续实施仍需确认。每批单独验收，不默认连做或压测。

| 批次 | 内容与归属 | 通过标准 |
|---|---|---|
| P0 声明及产物契约 | txgen 固化名称排序自动编号；评审类型投影、目录/module、工具版本；给 Bag、Rank、PVP 的真实输入/输出范例 | 用户确认 presence、转换边界、TS bigint、目录和版本方案；暂不改变线上编码 |
| P1 生成器隔离验证 | txgen 生成 .proto 与独立 Go/TS 产物、转换代码；测试在 tests/ | protoc 成功、生成包独立编译、Go↔TS 交叉编解码、相同输入及字段重排生成一致，增删字段按当前名称排序重新编号、GD 私有字段不泄漏；未切正式链路 |
| P2 正式客户端正文切换 | txgame 重新生成、客户端入口和下行采用投影；txclient 切 Protobuf；内部 BON 与存储保持原边界 | WS 登录/选角、Bag/Rank、Gate→PVP、Notify→Pong、SID 回放/Ack、普通包退出通过；同批删除已替代客户端 BON 路径，不手改产物 |
| P3 txbot 大厅有限验收 | Due WS Client＋独立 Go 协议；HTTP Login、控制路由、SID/Ack、相关性校验 | 独立工程不导入服务端模块；少量连接复现现有接入、短断、Gate 重启重登、顺序及清理；无负载功能指标宣称 |
| P4 PVP 直连接入契约 | 先评审下述 KCP 前置条件，再修改 txgame 装配和必要协议 | 确认公网端点、准入凭据、Room 归属/成员/连接绑定、离开/结束/重启语义；若需 Due fork 扩展先报告 |
| P5 KCP 有限联通 | txgame 的 KCP 接入与 txbot 多宿主 KCP Client | 两个 Pvp 宿主定向入房、操作、状态、离开/结束；错误房间/无资格拒绝；不串房，大厅仍可用，旧战斗连接不操作新对局 |
| P6 负载发生与校准 | txbot 单独 feature/授权 | 固定速率、完整计划分母、未发送与未知结果分开、零丢弃和原阈值；先证明发生器预算，再做容量测试 |

P3 与 P4 不合批：先证明协议和 Due Client 在现有正式 WS 链路可用，再引入新传输/准入变量。每批检查对应旧代码删除清单，完成替换的路径不留兼容别名。

## Pvp node KCP 直连前置条件

1. **公开端点和装配**：Pvp 服务自行装配 Due 原生 KCP Server，公网地址与内部 Node RPC 地址分开声明、登记和下发。若复用 Gate Component 作为同进程接入适配，需明确它与 Pvp Node 的唯一目标关系，不能额外选房或建立第二套房间目录；也不把大厅 Gate 重新改成多 Server。
2. **准入与路由**：Role actor 仍校验并通过内部 RPC 在选定 Pvp node 创建 Room actor/业务房间。进入响应下发实际宿主 KCP 端点与有期限的战斗凭据。凭据绑定玩家、Room 和对局/宿主身份；服务端核对成员关系，不能信任客户端自行填的 RoomID/UID。
3. **独立连接身份**：大厅 UID→Gate/Game 绑定不能被战斗接入覆盖。必须先验证 Due 公开接口如何建立战斗连接与 Room actor 的局部映射、如何定向下行，再决定接入组件。此处仍是设计门槛，不宣称只加 KCP listener 即可。
4. **下行所有权**：大厅系统通知继续走 Gate SID 邮箱；战斗实时状态直达 KCP 连接。明确 FightRoom_State 是否改为直连或按入口选择接收对象，防止同一战斗状态双路重复。不得假定 KCP 发送成功等于客户端消费。
5. **恢复与结束**：建议首期战斗重连重新验资格、读取当前房间快照，不另加战斗 SID 回放；房间结束/宿主重启返回明确结束或不可用，不能因通信重连重建旧对局。此契约待确认，大厅回放不变。
6. **网络与协议**：确认 Due KCP 的帧模式、正文上限和加密认证能力；UDP 公网可达后才能验收。5G/Wi-Fi 地址变化不视为自动无感承诺，另作功能验证。无需先建设容量预占系统，有限验收使用现有宿主选择；生产容量策略后置。

目标流程：

```text
HTTP Login → txbot → WS Gate node → Game node / Role actor
                                        │ 校验、选择宿主、内部 RPC
                                        ↓
                                  Pvp node / Room actor
                                        │ 返回直连准入信息
                     txbot ← Gate node ← Role actor
                       │
                       └─ KCP 公网接入 → 验资格/绑定 → 同一 Room actor
                                           ↑            │
                                           └── 状态 ────┘
```

上图是待实现目标，不是当前链路证据。当前客户端经 Gate node 直达 Pvp node 的路径继续可用。

## 当前状态与下一步

相关工程位于 `feature/protobuf-client`。P1 完成 Go/TS 交叉编解码；P2 将 txgame 外部业务正文正式接入 Protobuf，内部 RPC、可靠任务和 GD 持久化保持 BON。客户端使用官方 Protobuf 描述符，删除被替代的 TS/BON 生成器和运行期正文解码器。

P2 的正式包身份、实测项目与适用范围见 [P2 验收](../../txgame/docs/acceptance/client-protobuf-p2-20261129.md)。SID 邮箱、累计 Ack 和原 SID 短断回放保留；没有扩展 Due fork，没有协议指纹登录拦截。字段布局变化仍按停服同步发布处理。

P1 转换成本证据仍有效，不能据 P2 功能通过宣称性能提升。下一步是 P3：txbot 基于独立 Go 协议做大厅有限验收，须另行确认；KCP 与压测后置。
