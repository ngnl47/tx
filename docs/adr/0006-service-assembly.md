# ADR 0006 · 服务实例装配、能力授权与排水

2026-12-21 采纳，2026-12-22 **[SA1～SA5 已完成](../IMPLEMENTATION_PLAN.md#service-assembly)**。本文修订 [ADR 0005 的装配选择](0005-due-absorption.md#assembly)。[现行接线](../design.md#cmod-lifecycle)与[目标模型](../design.md#instance-assembly)分开说明。直接终止的前提和验收范围见[安全终止的判据](#drained)。

<a id="decision"></a>
## 1. 决策与取舍

以 ServiceInstance 为资源和授权边界。项目声明可用模组定义，每个服务声明直接依赖，宿主用每个实例各自的依赖图完成装配。内置与项目自定义 CMod 使用同一公开契约。业务能力按需借用，资源所有者统一接受宿主调度。

| 备选 | 取舍 |
| --- | --- |
| 显式构造、按顺序登记 | 局部构造关系直观。但每引入一种能力，项目都要在闭包里串接选择、借用和构造。内置能力还另有隐含依赖，项目难以解释实际启动顺序 |
| 包级自动注册、全局能力集合 | 省去项目清单，但可用能力取决于导入副作用。全量字段难以表达哪些能力已初始化，也难以隔离多次启动 |
| 项目显式清单、按实例解析、强类型注入 | 选择此方案。承担启动期解析、类型核对和诊断成本，换取统一的扩展入口、可解释的顺序和可靠的直接授权。消息热路径不查装配图 |

保留 [component.Host](../../component/host.go) 的有序启动、部分失败回滚和按进度逆序释放。装配框架负责生成计划，Host 执行已选资源的生命周期。二者均不作为 CMod 登记。Component 由直接所有者管理，业务 Module 继续承担服务内业务。选择 CMod 的判据是需要宿主独立协调其资源或工作阶段，单一服务使用的模组也可以满足这个条件。

<a id="declaration"></a>
## 2. 从项目声明到实例

项目在自己的模组包内汇集可用定义。定义里保存名称、依赖、工厂和导出声明，禁止捕获已打开的连接或共享可变实例。项目入口只列服务。下例说明目标结构。参见 txgame 的[服务清单](../../../txgame/server/internal/app/registrations.go)和[任务模组接入](../api-reference.md#task-cmods)。

```go
func Build(cfg Config) (*server.Server, error) {
    return projectcmod.Project().New(cfg.Framework).
        Services(
            login.Registration(cfg.Login),
            gate.Registration(cfg.Gate),
            game.Registration(cfg.Game),
            pvp.Registration(cfg.Pvp),
            sched.Registration(cfg.Sched),
        ).
        Build()
}
```

每次 Registration 提前创建本次运行的纯业务对象，直接绑定实例方法。以下仅展示 Game 的任务消费部分。`cfg.Timeout` 是部署提供的时长文本，选中消费模组后才由工厂解析。

```go
func Registration(cfg Config) server.ServiceRegistration {
    s := &Service{config: cfg}
    return server.ServiceRegistration{
        Spec: server.ServiceSpec{
            Name: "game",
            Defaults: []cmod.Requirement{
                cmod.When(cfg.Enabled, taskqueue.StreamOptions{
                    URL: cfg.URL, Stream: cfg.StreamName, Subject: cfg.Subject,
                }),
            },
            Requires: []cmod.Requirement{
                cmod.Require("fusion-storage"),
                cmod.Require("procedure"),
                cmod.When(cfg.Enabled, taskqueue.ConsumerOptions{
                    Consumer: cfg.Consumer, DeadLetter: cfg.DeadLetter,
                    RecoveryStream: cfg.RecoveryStream, RecoveryConsumer: cfg.RecoveryConsumer,
                    Timeout: cfg.Timeout, Handle: s.handleTask,
                }),
            },
        },
        Instance: s,
    }
}
```

- 上例中的消费入口仅需启用。业务通过 `s.handleTask` 处理已领取任务，无需持有消费者。如果还要发布任务，应直接声明发布模组，并在 `s.CMods` 下声明相应的发布接口。两者可以独立选择。
- `Build` 检查定义清单。服务选择可以晚到 `Run`，仅为选中的实例解析依赖、转换配置、构造和预检。所有实例通过预检后才能开始资源操作。单启 Login 不读取 Game 的任务配置。
- [cmod.Define](../../cmod/example_test.go) 关联 Spec、强类型工厂和该模组的导出。Options 实现 `CModName()`，可携带参数与回调。无参数工厂使用 `cmod.Unit`。每次工厂调用产生一个新的纯模组对象，资源操作留给 Start。模组代码无需引入具体项目服务类型。
- 项目可复用定义，实例之间不共享活跃对象。进程协调信号、Control、日志和观测出口。发现租约和发号由进程协调。[GD3-C1](../IMPLEMENTATION_PLAN.md#gd3-c1) 已将业务 Unary 监听与客户端纳入实例独占范围，不能跨服务借权。

<a id="graph"></a>
## 3. 一份图，两种能力访问

服务是图根。先沿 Requires 确定启用集合，再处理排序边和参数，冻结后生成启动顺序、授权和注入计划。每个实例内同名模组只构造一次。

| 声明 | 启用 | 直接授权 | 顺序或参数 |
| --- | --- | --- | --- |
| Requires 中的名称 | 是 | 是 | 依赖先启动 |
| Requires 中的 Options | 是 | 是 | 同时提供显式参数 |
| Before、After | 否 | 否 | 仅约束同时启用的模组 |
| Defaults | 否 | 否 | 仅为已启用的模组提供参数 |

显式 Options 优先，其次是本服务 Defaults，再次是框架缺省。采用的层级必须有唯一参数来源。禁用条件等同省略。对所选图报告未登记引用、缺失参数、类型错误、重复直接声明和混合顺序环，附实例和来源路径。已登记但未启用的排序目标不参与排序。无约束时保持稳定顺序。启动诊断使用同一份图，输出生效关系、顺序、参数来源及能力提供者，省略参数值。

- 静态借用。使用者只在 `CMods` 结构字段列出必需能力。按导出名和类型在直接依赖中唯一匹配，无需标签。预检阶段不调用导出方法。提供者 Start 成功后按需导出，使用者在自身 Start 或 Init 前得到注入。已声明却缺失、歧义、类型不符或导出为空都应失败。仅启用时无需字段。
- 动态借用。生成 GD 操作在运行期才知道存储模式，接收入口绑定目标实例的 Provider，按相同的直接授权核对读写。后台任务、同机和远端入口均不能回退到进程能力并集。删除 Game 的直接 Fusion 依赖时，即使 Procedure 仍启用 Fusion，Game 也不能直接访问它。
- 所有权。私有具名视图只在同包直接依赖模组间按原类型交付。对外提供专门的借用视图，避免通过动态类型断言重新取得管理权。保留明确约定的原生句柄边界。依赖和视图都不转移关闭责任。

同步 Procedure 依赖 Fusion。独立 WriteBack 只使用同一事务使用者直接声明的存储，使用者可以是服务或模组。选用 WriteBack 不强启 Fusion，排序约束也不产生额外授权。SessionID 需要 Discovery。可选 RPC 已启用时，应先取得真实监听地址再公布，端点元数据不授予 RPC 管理权。

<a id="lifecycle"></a>
## 4. 依赖顺序与生命周期

图决定同一阶段内的顺序。宿主确定跨阶段的完成条件。模组按职责选择回调，不为凑齐接口实现空操作。

| 阶段 | 完成条件 |
| --- | --- |
| 构造、Validate | 配置和注入关系有效，无连接、监听或后台工作 |
| CMod.Start、Service.Init | 按依赖顺序取得资源，绑定业务方法。开始取得资源的所有者即纳入回滚 |
| Open、Service.Start | 先准备通信资源和本地执行入口，全部服务启动成功后开放发号与本地准入 |
| OpenInput、公布、StartInput | 先登记收尾责任并准备输入资源。完成可失败的准备后，整批公布实例与通信资格，随后启动主动领取。没有 Node 的服务也遵守同一提交顺序 |
| Quiesce、WaitQuiesced | 同类入口先全部通知，再等真实完成。先停领并等已领取工作，再封闭其依赖的执行入口。服务解除阻塞后等待在途请求、任务及 Actor 回调 |
| Procedure、Service.Flush、CMod.Drain | 先等所有已接纳事务及同步后续，再形成最终业务结果。产生新写入的工作必须在对应下游排水前结束 |
| 交接、Drained | 必要持久化与业务响应收尾完成，正常退出证明、业务身份撤销均得到确认，所有实例满足条件后方可发布 |
| Stop | 正常路径逆序释放物理资源，报告清理失败。已交接的事实不因后续清理失败而撤销 |

宿主显式取得已装配运行时的事务收尾、正常退出证明及撤销登记能力，缺少必要接线应在启动前失败。普通模组不能凭同名方法获得这些权限。启动回滚和致命失效不签发正常退出证明。核验启动部分成功后失败时不会留下无法接管的首次绑定。

[SA4-A](../IMPLEMENTATION_PLAN.md#sa4-a) 将首次分配资格集中到一次 etcd 事务。当时同批记录各持独立租约。[GD2 第 2 项](../IMPLEMENTATION_PLAN.md#gd2-identity)已改为同批实例共用进程租约。提前登记会让其他 Gate 给可能启动失败的 Game 创建持久归属。提前拉取又会让积压任务在本机可分配前消耗投递次数。只在业务回调里等待无法保护有限投递额度，因此打开输入与开始领取分开。

任务队列采用三个模组。TaskStream 持有连接并提供包内读写视图。TaskPublisher 提供发布能力。TaskConsumer 负责消费及补漏，通过主动输入阶段接入。仅发布不启动消费。Worker 需要跟踪超时后仍在运行的 Handler。续期、死信、确认和重交由任务适配器按 [JetStream 契约](../deployment/jetstream-tasks.md)执行，宿主不识别任务类型。

<a id="drained"></a>
## 5. 安全终止的判据

**外部控制客户端明确收到 [Drained](../../modules/control/lifecycle.go#L24) 后，允许直接终止进程，跳过剩余物理释放。** 只发出 Drain、等待超时或连接断开都不能证明交接完成。

[SA4-C](../IMPLEMENTATION_PLAN.md#sa4-c) 覆盖持久化与业务交接。[SA4-D](../IMPLEMENTATION_PLAN.md#sa4-d) 在独立框架宿主上对照收到 Drained 后立即 SIGKILL 与正常 Stop，验证新进程接管、读回数据和继续回写。[SA5 五服务正式制品](../acceptance/service-assembly-sa5-20261222.md)的显式排水走正常 Stop，保留物理清理结果。发布时仍采用这一流程。

进程根保留 Control 的应答能力。退出信号触发宿主创建独立关闭上下文，同一轮工作共用一个绝对期限。观察者超时结束自己的等待，不能替代任务完成。出现未完成工作时保留必要依赖，有限续做保留成功进度。完整要求见 [EC-08](../engineering-conventions.md#ec-08)。

- 持久化按后端契约判断。索引式 Fusion 提交热记录与可恢复的 Dirty Index 后，允许另一进程继续回写 MongoDB。无索引模式仍须完成必要投递。关闭不能丢弃仅驻留本地的待写数据。
- Gate 完成角色资格释放、SID 退役和必要解绑。Game 完成已接纳更新。Pvp 等待房间终局收尾。Sched 停止触发并完成在途记账。Login 等待已接纳请求退出。按各自既有投递语义验收。
- 退出证明与旧成员消失共同决定可接管性。不得以本地等待计数归零、空操作成功或 Watch 缓存代替权威结果。保留按旧 NID 条件清理和迟到解绑隔离。多个实例依次交接，进程级 Drained 等待全部成功，不承诺跨实例原子提交或 Watch 即时收敛。
- 用真实控制面确认后直接终止旧进程，比较独立进程接管、存储回读与正常关闭结果。分别注入最终写入、证明和注销失败，核对未误报成功。正常 Stop 按所有者移交最终结果。中途暂停时只续做未完成项，清理错误可追溯且不重复叠加。不得用隔离宿主通过代替正式五服务验收。
