# 启动绑定与显式执行上下文

CMod 仍由项目显式声明，GD 元数据只选择存储模式，不自动启用 CMod。同一个 `server.Server` 可组合多个服务。每个服务实例独立装配存储、事务、任务、Cluster 与[业务 Unary](design.md#instance-unary)，持有本实例的连接与缓存。进程统一协调启动与关闭，按需协调发现租约与 SessionID 发号。详见[资源归属图](design.md#runtime-ownership)。

## 启动绑定

`Context.Runtime()` 返回已绑定的 `tx/runtime.Provider`。服务 Init、后台任务和收尾共用本实例的直接授权。进程 `Setup` 只能使用进程级能力，不能从各服务依赖的并集借用存储、事务或缓存。

[声明式装配内核](design.md#assembly-delivery)从同一份 `Plan.Direct()` 匹配服务字段并生成 Provider 的授权索引。模组只可借用自己直接依赖的能力。独立 WriteBack 只汇总同时直接依赖事务及相应存储的使用者，不能把两个使用者各自的一项声明拼成授权。当前验证范围见[授权用例](../internal/framework/runtime_access_plan_test.go)。

通用写入、删除和回填在调用时按 `TypeSpec.Storage.Mode` 检查授权。显式 Mongo 读取和回填只访问 Mongo，仍允许对标记为 Fusion 的角色执行建角操作。排水期间保留依赖，最终关闭后，已经借出的框架读写器、Redis 客户端获取入口和事务执行视图拒绝新操作。已交付的原生句柄仍须遵守各自的使用期限。

消息操作上下文在应用 Handler 外从当前消息派生，保留取消和期限；后台任务及加载沿用各自生命周期，不复用已结束请求。正常排水先等待邮箱与模块工作结束，再释放这些资源；超时不代表实际任务已经退出。

`txruntime.Procedure(ctx)` 与 `CModProcedure()` 均返回同一类受限执行视图，只提供 Call/Submit；其动态值不暴露事务运行时的 Drain、配置或提交参与者绑定能力。这些管理操作由框架拥有。

同样，Redis 命令借用值不携带连接 Close 或配置方法，gRPC 协议注册回调只取得注册视图，不能通过类型断言取回实例宿主的 Stop/GracefulStop。原生命令、返回类型和生成协议登记方式不变。Mongo 高级查询的官方句柄仍遵守下文明确的调用方约定。

普通只读使用 `data.SnapshotGD*(ctx, id)`。启用共享缓存时，完整 `data.FindGD*(ctx, id)` 与 `db.Create/Remove` 必须在 Procedure 内执行，修改交由 WriteBack；显式声明 `domain` 的 [Fusion 私有根](api-reference.md#fusion-procedure) 由 Procedure 同步提交。其余未启用缓存或显式排除的独占对象使用 Find 与 `db.Save/Create/Remove` 直接存取。所有入口显式传 ctx，不提供 Access、对象式 db.Find 或可选上下文包装。N2 应用中，需要访问 GD 的 Handler 通过 beginOperation 创建默认十秒操作期限，继承消息取消、较短期限与事务关联，方法返回时释放。Module 沿用 ctx，不重建根范围；纯内存规则不要求 ctx。活跃 Procedure 中 `db.Save/SaveChange` 拒绝直接持久化；`db.Create` 通过唯一缓存占位、事务回滚与 WriteBack 首次写入登记新根对象。标准宿主的首次共享 Create 与查询复用同一 EntityCache 懒初始化入口，不要求业务先查询或预热；缺少 Provider 或受管写回仍报错，低层 txn/writeback SPI 仍由组合者显式装配。结束后的事务 ctx 不得用于存储写入。跨实例调用由[生成的 Actor 引用](api-reference.md#actor-communication)按实体归属或指定的服务实例 ID 定向发送。

模块可以保存资源与自己拥有的配置缓存、查询索引，不保存当前玩家、请求上下文或事务，不增加逐请求 Service 包装。单例获取和测试清理由项目管理，不能推导出跨进程状态唯一性。

## 必须显式保留的执行边界

[服务接收入口](design.md#instance-provider)在执行前绑定目标实例 Provider。生命周期和受管后台任务使用所属实例的授权。[主动输入](api-reference.md#task-cmods)包括 JetStream 消费，不会自动获得服务的授权。需要操作 GD 时，服务在自己的回调中用 `tx/runtime.Bind` 绑定本实例 Provider。Provider 不跨 RPC 传输。跨实例本地调用保留已有期限、取消与 Trace，屏蔽调用方的事务和缓存使用期。同实例继续沿用当前事务。Game 的[操作入口](../../txgame/server/internal/operation/operation.go)不再补充进程默认能力。独立工具仍可使用 `tx/runtime.Bind` 显式绑定。

```go
reader := txruntime.FusionReader(ctx)
writer := txruntime.Writer(ctx)
executor := txruntime.Procedure(ctx)
```

应用在需要访问 GD 的 Handler 中沿用入口授权并派生期限，模块内显式沿用 ctx；纯内存规则不需要无用途的 ctx。生成期启用 EntityCache 时，完整 Find 仅在有效 Procedure 内复用唯一对象并纳入记录锁与写回预留；普通读取使用 Snapshot，在相同记录锁内深复制，返回前释放使用权。

生成的 GD 查询统一显式 ctx。默认 Find/Snapshot 只使用当前 Provider，缺少 Provider 时返回错误，不存在生成包全局 Reader 或注册回退。独立工具和底层存储测试可以使用 `Load*(ctx, reader, ...)` 明确选择资源；它读取存储快照，不替代共享缓存查询。`txruntime.RedisReader/MongoReader/FusionReader(ctx)` 保留按模式取得已声明资源的入口。生成的原生 Actor Client 的显式 ctx 入口继续用于继承当前范围的调用与独立契约测试。

调用取消只结束等待，不能推断远端未执行；普通调用不自动重投。保存完成也不等于 Fusion 已最终落盘，EntityCache、Procedure 与 WriteBack 的职责不变。

### 统一 GD 实体访问

[txgame 生成配置](../../txgame/gen/config.yml)关闭 `data.entityCache`。Role、Legion 和存储探针以 `@transaction` 的 `domain` 声明同步根。事务外 Snapshot 独立读取，在根事务及其子过程内 Find 复用本次 GD，Store 修改由根提交等待数据 Redis 确认。普通读取、同步提交和直接存取边界见[实体访问](entity-access.md)。

以下为显式启用共享缓存的路径。使用 `@noEntityCache` 排除独占根。缓存按描述与完整 `RecordKey` 区分身份，同一实例内复用对象，组合部署的不同服务各有独立缓存。项目须为同一可写记录指定唯一数据所有者。

```text
普通只读操作
  -> data.SnapshotGD*(ctx, 完整主键...)
  -> EntityCache 取得使用权 -> 等待同一记录锁
  -> 深复制当前内存字段 -> 释放锁和使用权 -> 返回独立对象

txruntime.Call(ctx, procedure)
  -> Locks 预声明已知键并排序取得锁 -> Process
  -> data.FindGD*(tx.Context(), id)
  -> 缓存使用权 -> Enlist：记录锁 / 写回预留 / undo
  -> Store 修改，或 db.Create / db.Remove
  -> 成功：发布创建或隐藏删除 -> WriteBack 待刷
  -> 失败：撤销修改、创建占位与删除
  -> 锁释放、提交/回滚回调结束 -> 释放使用权

WriteBack / 缓存回收
  -> 同一记录锁 -> 写入存储或检查干净状态
  -> 失败：保留 pending 与原对象 -> 后续 Flush / 排水重试
```

共享可变 GD 只能在有效 Procedure 中取得；无事务完整 Find 在加载前返回 `entitycache.ErrProcedureRequired`，失效事务返回 `txn.ErrInactive`。启用缓存的持久根必须显式声明 `@transaction`，生成期缺少声明直接报错；不会为 Handler 隐式开启事务。对象和子对象引用只可在当前事务内使用，不得长期保存在 Actor/后台任务中。缓存内部互斥锁只保护元数据，等待记录锁、复制字段或访问存储时不持有它。取消信号不能提前释放仍在执行事务的使用权。

生成描述通过当前 Provider 的 `RequireStorage(mode)` 统一检查存储能力。此断言不创建 Reader 或执行 I/O；冷加载、热命中、管理字段快照及事务创建/删除都不能借用其他服务的存储声明。描述的 `CheckAccess` 将缺少 Provider 的错误传回调用方；已绑定 Provider 但服务未声明能力仍按配置错误尽早失败。独立工具不绑定 Provider 时只使用显式 Load，不回退到其他服务。创建/删除预留中途失败或权限断言异常时，尚未交给事务的写回预留必须释放。

`SnapshotGD*` 读取缓存中的最新值，包含尚未写回的提交；在有效事务内复用 Find 与现有锁，可读到本事务修改。复制不携带 Store、tracker、事务状态，调用方可自行修改副本但不能用它 Save/Remove 原实体。普通快照每条记录一致，不保证多条快照处于同一时刻。创建中身份仅对所属事务可见；其他读取返回 `ErrCreating`；提交删除后不再返回对象，持久化失败也不重新暴露旧对象。

完整批量 Find、FindObjects 与查询别名复用同一受控单条入口。字段投影、FindObject、显式 Reader 的 Load* 是独立的**存储快照**，看不到未落盘缓存修改，不是共享对象的第二个写入口；投影与 FindObject 在 Procedure 内拒绝。Mongo 原生入口同样不参与缓存与事务。底层存储接口用于适配器和明确独占路径，不得旁路修改正在受管的同一记录。

共享根禁止直接 `db.Save/SaveChange`；Create/Remove 必须在有效 Procedure 中，删除还校验原对象身份。创建允许先给临时对象赋初值，接纳后不得改变记录键和锁身份。失败首次写回保留 pending，结果未知不能自动认领已有记录；删除失败由 WriteBack 的 Flush/排水重试。已移除缓存普通 Save/Remove 的同步协调入口。未声明 `domain` 且关闭缓存或被排除的独占 GD 保留直接存取，不增加事务要求。

同步 Fusion 根禁止用快照或对象直接 Remove。仅在已隔离、已备份的维护窗口中，使用[生成的按 ID 删除](api-reference.md#fusion-delete)。

EntityCache 使用 Otter 选择软容量候选；使用中、创建中、删除未完成、dirty 或 pending 的对象不会为满足容量被强制丢弃。缓存回收与 Actor 卸载独立，持久化收尾归现有 WriteBack 排水。框架不提供跨进程唯一对象、跨记录数据库原子提交或崩溃 WAL 保证。

同键冷加载由宿主的 `Tasks` 合并托管，使用独立十秒 I/O 期限；任一调用者取消只结束自己的等待，不取消其他查询。加载上下文保留存储能力，屏蔽原 Procedure、实体使用期与请求取消；Loader 只读取存储，不加入调用者事务。超时后仍保留在途登记与加载占位，直到 Loader 实际退出，宿主才能关闭依赖；发现加载上下文已取消时丢弃迟到结果。创建预留中的存在性检查仍同步使用当前事务上下文，不走共享冷加载。

```text
调用 A / B -> 同键未命中 -> 共享一次宿主加载 -> 发布缓存对象
调用 A 取消 -> A 结束等待                    -> B 取得使用权继续操作
宿主关闭 / I/O 超时 -> 通知加载取消 -> 等待 Loader 实际退出 -> 清理占位与任务
```

正式宿主在发布缓存能力前完成 `Runtime.Start(tasks)`。独立装配者也须先 Start 再查询，并在释放存储资源前取消和等待所属 Tasks；缓存命中不增加后台任务或上下文包装。

## Mongo 原生查询

`txruntime.MongoDatabase(ctx, route, routeValue)` 返回官方 `*mongo.Database`；`txruntime.MongoCollection(ctx, spec, routeValue)` 进一步从 GD 元数据选择集合。两者复用 CModMongoStorage 的连接与路由，不创建第二个客户端。统一服务入口 的 `CModMongoStorage()` 同样提供 `MongoDatabase`，低层 `txmongo.Collection` 可按类型选择集合。

```text
应用 db.MongoCollection(ctx, GD 类型描述, 路由值)
  -> 当前服务声明与运行时生命周期校验
  -> Mongo 健康闸门（取得句柄时）
  -> 既有存储路由 -> 已连接 Database -> Collection
  -> 官方 Find / options / Cursor.Decode
```

高级查询直接使用官方 BSON、排序、投影、聚合与游标 API。取得句柄后，操作和错误由官方驱动处理，不再经过 tx 健康闸门，也不自动加入 Procedure、EntityCache 或 WriteBack。Mongo 原生读取看不到尚未落盘的缓存修改；原生写入不刷新缓存，不能用于旁路修改正在受管的同一实体。

这里的薄封装只负责资源定位、能力检查和集合选择，不代理 Mongo 查询命令。官方句柄可以取得本实例的 Client。连接由实例的 Mongo 模组关闭，业务不得调用 `Client.Disconnect`。这是原生高级入口的调用约定，不是类型系统对管理方法的完全隔离，不为隐藏这些方法增加另一套查询接口。

GD 原生解码使用 BSON 标签，必须为每条文档创建新对象，再按需取得 `Store()`；不要复用已跟踪修改的 GD 作为 Decode 目标。该路径不附加生成 Load 的字段加载标记，也不初始化缺失 map；投影结果宜使用专用查询结构，不得当作完整 GD 保存。`uint64` map 键可以使用完整无符号范围，BSON 数值本身仍受官方驱动与 BSON int64 范围约束。

正常遍历结束检查 `cursor.Err()`；错误/取消路径也要关闭游标，关闭使用独立的有界 ctx，不能依赖已经取消的查询 ctx。原生能力保留这个职责给调用者，不新增查询 DSL 或游标代理。


## 服务持久化收尾

统一服务入口的可选 ServiceFlusher.Flush(ctx) 在全部 Actor 与已登记后台任务排空后、CMod 排水前执行。服务在此完成自己负责的持久化、在途响应或会话退役，不把必要工作留到 Stop。已成功的服务 Flush 不因其他服务/传输失败重复执行。

```text
停止外部准入 → 主动输入停领并等待本地 Handler → 关闭 Actor 准入
  → 公布排水状态 → 等待服务后台任务退出 → ActorRuntime.WaitQuiesced
  → 等业务 RPC 响应 → Procedure 排水 → ServiceFlusher.Flush → CMod 排水
  → 正常退出确认 → 撤销业务登记 → Drained → 正常 Stop 释放资源
```

Actor 卸载回调的错误会记录，但不能单独保证保存完成；需要保证最终写回的服务须保留失败对象，在 Flush 内重试并返回错误。正常 Flush 失败沿用 Stop 可重试边界，保留待写数据及其依赖，不将失败视为完成。致命租约丢失仍按既有强制终止路径处理；内存数据不因此获得宕机恢复保证。

服务后台任务收尾先取消全部服务任务，再等待实际退出。任务等待继承[本轮关闭的剩余预算](design.md#shutdown-progress)。任务未退出时保留依赖并暂停后续 Flush。显式续做复用原完成信号，保持准入关闭。

### 本地性能与使用限制

受管 Find 包含记录锁、使用期和事务登记，不能用底层 Cache 的无锁命中数据代替。Snapshot 在锁内深复制，时间与分配随实体大小增长；若一次业务已处于 Procedure，可在当前事务内提取必要响应字段，避免多次整对象复制，但不能将共享 map、slice 或子指针带出事务。独占 World 继续在网格邮箱内读取和保存，不引入第二份共享快照。

Go 的公开字段无法阻止调用方私自保存裸指针并在事务外修改。当前保证基于所有共享访问都遵循生成入口及 Procedure 契约；快照和误用检查不是对任意业务代码的数据竞争沙箱。

本轮量化数据、命令与跳过范围见 [GD 访问本地验收](entity-access-acceptance.md)。

## EntityCache 管理入口

`txruntime.EntityCache(ctx)` 返回同一应用缓存的能力视图，不暴露 Start、DrainManagement 或 CloseManagement；宿主持有原 Runtime 并负责生命周期。Stats/List 只观察框架元数据；SnapshotCached 只复制当前缓存对象，不回源；TryRelease 复用 WriteBack 安全判定，不刷盘或删除记录。EntryRef 关联驻留代次，旧引用不能操作重新加载的对象。管理快照/回收必须在 Procedure 外调用，并遵守独立的排水/关闭准入；业务查询仍用生成 Find/Snapshot。详见 [管理 API](entity-cache-management.md)。

## CMod 与初始化回滚的关闭边界

```text
正常 Stop
  -> 完成业务交接 -> Service.Stop（存储依赖仍有效）
  -> 等控制响应 -> 取消根任务 -> 按关闭期限等待实际退出
  -> 解除绑定、关闭连接 -> 逆序 CMod.Stop -> Stopped
启动失败
  -> 部分服务：Stop 唤醒资源等待 -> 限时等待服务任务
  -> 部分 CMod：限时等待任务 -> Stop 自身资源 -> 逆序关闭依赖
超时
  -> 保留尚未关闭的对象和依赖 -> 后续 Stop 继续原阶段
```

CMod 回滚与最终关闭、Service Flush、CMod Drain 和 Service Stop 均使用现有 `lifecycle.drainTimeout`，每阶段取配置期限与调用方剩余期限的较小值，不增加独立配置；直接使用 `component.Host` 时由 `Start(ctx)` 和 `Stop(ctx)` 提供期限。回调必须遵守传入期限，框架不通过遗留 goroutine 模拟回调已完成。开始最终释放后不再重新 Drain、Flush 或交接；已释放阶段不会重复执行。

组件实际工作未退出时，宿主自动保留依赖。自定义 CMod.Stop 或 Service.Stop 若尚未完成，应返回包含 `component.ErrStopDeferred` 的错误；宿主保留该对象及其依赖，重试从未结束阶段继续。普通关闭错误（包括已完成关闭时返回的 DeadlineExceeded）作为最终结果记录，并继续释放依赖。这个区分同样适用于初始化失败回滚；此前已关闭对象的最终错误跨重试保留，不能仅按错误文本推断资源是否仍在使用。

CMod 只取得 `lifecycle.Tasks` 受限视图，其 Go 回调同样拿不到 Cancel、Wait 或计数所有权。部分启动失败的组件只执行清理，不再调用要求完整启动的 Drain。

已知启动错误时禁止继续开放准入或报告启动成功。若 `OpenInput` 期间出现错误，服务可能已接收工作，回滚时先关闭外部准入，再等主动输入和在途业务退出，随后才能执行最终写回。失败清理用于释放已经取得的资源；有界等待和有限清理重试不代表恢复启动或继续运行部分子服务。运行期正常关闭仍须排空已接纳工作并完成持久化。

每个启用 Procedure 的实例各有事务执行器、异步额度和提交参与者。现有事务调试开关及进程内记录锁仍由进程协调。全部实例已接纳的事务结束后才能执行首个服务的最终 Flush，写回完成前保留各自的存储依赖。

### 启动错误传播与消费准备

```text
CMod 准备连接、读取 ConsumerInfo、静态校验
  -> Setup / Service.Init -> RPC 与控制面监听 -> Service.Start
  -> 检查启动错误 -> 开放业务准入 -> OpenInput 打开订阅
  -> 进程发现 Running -> 公布 Work -> StartInput 启动领取

公布前发生致命错误或传输入口非预期退出
  -> Server 登记错误并取消启动操作 -> 停止后续阶段
  -> 有界清理已取得资源 -> Start 返回原始错误及清理错误
```

启动取消与根生命周期分离，保留必要依赖用于失败清理；回调须响应取消，框架不强杀 goroutine。RPC Host 的失败回调由 Server 接收，独立使用 Host 时可传 nil；回调不能同步等待 Host 关闭。控制面同理。正常 Stop、根取消与 gRPC 正常停止不报告故障。

项目 Gate 负责 WebSocket 监听与物理连接。每条连接由宿主分配 CID，交给 tx 会话执行器。排水时，Gate 取消连接上下文并等待网络层与会话协程完成，之后才关闭路由器和邮箱。服务遇到不可恢复的运行错误可通过 `Context.ReportFatal(error)` 报告给 Server。

`task-stream` 在 `Start` 期间连接并核对源流。仅发布时无需查询消费者。启用 `task-consumer` 时，其 `Start` 校验消费者、死信和所需补漏资源，暂不领取消息。`OpenInput` 准备订阅，失败时保留诊断并回收已取得的资源。公布成功后，`StartInput` 先启动已配置的补漏循环，再启动普通消费循环。拉取时的运行错误按消费契约处理，框架不自动重建消费者或重启服务。
