# Due 官方示例与剩余 fork 对比

2026-11-27，只读源码评审，没有运行官方示例或修改实现。以官方 `due-examples` master 的固定提交 [025f1487625361e184f4776611abb6351afc6b29](https://github.com/dobyte/due-examples/tree/025f1487625361e184f4776611abb6351afc6b29) 为样本；临时源码在 `/private/tmp/tx-due-examples-review-20261127`，永久依据为提交链接。fork 清单与调用证据见[保留清单](due-fork-retention.md)。

## 先区分示例、原生能力和 tx 的附加契约

官方示例展示原生 Gate/Node、Route、Response、频道和 gRPC 调用，当前 tx 已复用这些路径。示例没有出现 SID/Ack/短断回放、原子首次绑定、最终写回后允许接管的完整流程；不能因为示例代码少，就推断这些契约已经由原生组件隐式保证。

README 列出 `cluster/actor`，但本次 master 快照没有该目录；实际代码也未找到 BindActor/UnbindNode 的业务流程。`go.mod` 声明 Due v2.6.0，并包含指向相邻 `../due` 的 replace，不能把它当成严格锁定当前 fork 基线的运行证据。原生 Actor API 的能力仍应以 Due 源码/测试确认，不凭 README 目录宣称“官方推荐 Room 关闭方案”。

## 对照结果

| fork 能力组 | 官方示例实际做法 | 可替代程度与取舍 |
|---|---|---|
| SID 单播/批量/频道委托、RetainUserBinding | [simple/ws/node](https://github.com/dobyte/due-examples/blob/025f1487625361e184f4776611abb6351afc6b29/cluster/simple/ws/node/main.go) 使用 Context.Response；[channel/ws/node](https://github.com/dobyte/due-examples/blob/025f1487625361e184f4776611abb6351afc6b29/cluster/channel/ws/node/main.go) 在 Connect 时 Subscribe，后台 Proxy.Publish | 在线发送可直接复用，当前已如此。示例频道以物理连接建立，没有原 SID 回放；不能等价替代短断订阅、迟到 CID 和 Ack 裁剪。保留委托，不复制频道路由 |
| Gate.Disconnect | 示例没有“准备失败且 Game node 已关闭”的 Gate 本地拒绝流程 | Due 原生 network.Conn.Close/CloseIf 是候选，不需要额外 Node RPC；但持有旧连接指针再异步 Close 可能碰到对象复用，CloseIf 按 CID 安全却为强制关闭，不能直接替换当前优雅关闭。若接受拒绝帧可能未写出就断开，可另行评审删除；当前保留 |
| BindNodeIfAbsent | 示例未覆盖多调用方首次绑定竞争；官方 [lock/redis](https://github.com/dobyte/due-examples/tree/025f1487625361e184f4776611abb6351afc6b29/lock/redis) 是独立锁示例 | 可以用业务独占创建或统一分配入口避免竞争，但改变当前多发起方契约；用分布式锁包住查询和 BindNode 会增加锁生命周期，不能仅凭锁示例判定更简单。Room actor 已通过唯一建房方使用原生 BindNode；Account/Role 多入口的原子 Redis 单操作继续保留 |
| ReleaseNodeBindings | 示例由 Container.Serve 启停，无“保留 UID→NID，最终写回后确认退出”的流程 | 原生逐 UID UnbindNode 会清远端归属，可能在数据写回前放行新宿主；后置 Unbind 又可能让 Close 等绑定。若改成退出时主动迁移/解绑，则需重定关闭契约；不能等价替换当前仅释放本地计数 |
| Registry/Watch/重定位/动态监听与关闭修复 | [registry/etcd](https://github.com/dobyte/due-examples/tree/025f1487625361e184f4776611abb6351afc6b29/registry/etcd) 演示注册和 Watch；[service/grpc/node](https://github.com/dobyte/due-examples/blob/025f1487625361e184f4776611abb6351afc6b29/cluster/service/grpc/node/main.go) 借 Transporter 调用服务 | 示例未覆盖注销双失败、Watch 取消阻塞、漏位置通知、端口分配竞争。接线已经采用原生能力；删除修复须有官方版本修复证据与原回归，不能靠示例避开错误分支 |

## 结论与后续选择

玩家 Gate 使用单个原生 WS Server、packet.Read 和限时 Queue.Write；业务下行统一进入 SID 邮箱。Room actor 由唯一建房方使用原生 BindNode。

剩余取舍不自动成为 N2 阻塞项：

1. 原生解析与客户端正文上限见[验收记录](acceptance/due-native-packet-20261127.md)。
2. Gate.Disconnect：原生 CloseIf 是强制关闭；若要求拒绝响应先尝试排空，当前小入口继续保留，不复制连接管理。
3. SID 委托与绑定保留、Account/Role 原子首次绑定、Node 关闭绑定计数：仍有正式用途。没有找到保持当前契约且更简单的等价替代，不用第二套目录、分配服务或锁规避小接点。
4. 已验证缺陷修复：升级 Due 时按回归清单核对官方实现，不凭示例缺少异常流程就删除修复。

本页使用上述固定源码样本，不代表已追踪官方最新版本。后续实施及验证结果分别见[当前 fork 清单](due-fork-retention.md)；N3 结果按[分类总表](../../txgame/docs/acceptance/n3-entry-map.md)使用，不代表性能验证。
