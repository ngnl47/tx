# 当前基线与后续验收计划

更新：2026-11-14。本页仅维护当前基线、真实待办及最新验收索引；稳定契约见 [设计文档](design.md)与[工程约定](engineering-conventions.md)。历史实施、失败及复验记录保留在对应日期报告和[验收矩阵](local-acceptance-matrix.md)，不在本页重复施工过程。

## 当前里程碑 · 成熟后端选型与 tx 增强层（评审中）

tx 已跑通两类示例所需的主要基础功能。现将自研实现作为行为与迁移对照，优先评估由成熟后端接管整项职责，tx 只增强项目实际缺少的能力。直接依赖须支持个人开发者免费自托管目标拓扑，并允许商业发布；生产必需能力依赖付费授权、订阅或指定托管的方案仅作设计参考。排行榜等独立业务功能排在集群底座和有状态世界评审之后。两组示例沿用 Redis ZSet、Hash 和 Lua；Nakama OSS 留到该阶段按需比较，Enterprise 集群仅作参考。优先复用成熟公开实现，自研聚焦必要缺口。第一份交付先比较 due 与 Pitaya v2 的集群接入和服务发现，GoWorld 单列有状态世界专项，核对各候选授权与部署要求，再按公开 API、商用证据及可删除的 tx 模块给出选型结论。候选和评审顺序见[后端替代对比方案](backend-adoption-review.md)。本阶段尚未选定宿主或迁移实现。

| 遗留事项 | 当前结论 | 重开条件 |
| --- | --- | --- |
| 万连端到端 P99 | 七机真实 TCP 首轮上下行完成率 99.999989% / 99.999988%，三处队满零丢弃、顺序通过；三个客户端 P99 为 73.972 / 73.753 / 73.708 ms，均高于 60 ms。三机内部闭环另有 P99 63.768 / 63.621 ms 的两个窗口。 | 保存完整计划分母、各客户端独立 P99、未发送与退出记录。后续候选进入容量验收时复用同一口径。[七机](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/tencentos-seven-10000-20261114.md) · [三机](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/cloud-game16-10000-20261114.md) |
| CPU 与发生器的长尾占比 | 七机轮换中欠发与长尾随重载客户端移动；本地 2,000 连接同机竞争也影响 P99。现有证据支持 CPU 预算是因素之一，未确定唯一根因。RPC 三项正确性发现均已从正式入口复现并修复。 | 暂停围绕旧链路的调参、归因和云压测。候选取舍依赖该指标时再校准发生器。[本地对照](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/local-tcp-cpu-budget-20261114.md) · [七机轮换](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/tencentos-generator-rotation-20261114.md) · [审计闭环](audits/2026-11-14-rpc.md) |
| 生产可用性与运维责任 | 当前功能、180 秒负载与局部故障回归各自成立；长期稳态、跨宿主可靠任务恢复、生产接入安全、积压预算及高异步负载下的写回排水仍有证据缺口。 | 选定候选和部署版本后，逐项标明由上游、tx 或应用负责。原生产验收条件保留在下文。 |

## 当前基线

此前已批准的实现与本地验收已完成。会话积压功能验收也已完成，结果见下节；不因历史报告中的“下一步”“未提交”或旧清单重新启动工作。

- **工程边界**：tx 提供通用运行时与 SPI；txgen 维护生成契约；应用负责业务身份、策略、状态和部署编排。Bee/Ant 各自保留独立 L4 门面政策，底层资源由所属运行时管理；层级及公开能力见[职责映射](design.md#包结构与依赖方向)。
- **寻址与生命周期**：InstanceID 是每次启动的独立身份；SessionID 使用 etcd revision 发号，不再分配 work slot。Actor 仍使用逻辑槽位与命名分组；正常排水、必要写回及收尾完成后条件释放，显式交接独立处理。通信 Actor 与 Room/World 业务对象生命周期解耦，不因失联自动接管。见[Actor 放置](actor-placement.md)与[生命周期](service-actor-lifecycle.md)。
- **数据与事务**：生成查询显式传 ctx，通过 Provider 取得资源；共享可变 GD 在有效 Procedure 内 Find，普通读取用独立 Snapshot，World 独占路径排除 EntityCache。Procedure 保留 Call、子 Call、同步 CallAfterCommit 和有界 Submit；存储完成语义按具体模式区分。见[数据访问](runtime-access.md)、[同步事务](procedure-calls.md)、[异步事务](procedure-submit.md)。
- **会话与投递**：Login 认证、授权与签票；Agent 接入时定位角色 owner MsgQ，通过 MailboxStream 协调接入、顶号与关闭。上行不重放，结果未知不盲重投；普通断线保留逻辑邮箱，主动退出等待终止确认。应用采用独占借号，决策留在应用侧。见[会话设计](design.md)。
- **发布契约**：Agent 原地址先关闭再启动，原 Session Restore；MsgQ 正常关闭后旧会话恢复明确拒绝，再由客户端新登录。保留完整计划分母，分别报告正常运行 99.99%、发布中断、未发送与在途未知，恢复契约独立核验。见[现行统计契约](session-rollout.md#3-正常运行发布中断与完整分母)。

最新本地正式包六窗的正常阶段及对照组均为 100%，恢复、持久化及清理核验通过。两组 Agent 全窗口分别为 35,881/36,000、35,880/36,000，仍未达到全窗口 99.99%；发布中断及未发送保留，不能称为全过程达标。报告只证明其记录的构建、拓扑和负载，不替代当前版本云端容量或长期稳态结论。

## 当前基线补充：会话积压功能验收

保持示例的单会话 1024 条 / 8 MiB 与现有期限配置，不搜索生产最优值、不增加实例级预算或自动调参，不跑云测试。

- 已完成框架边界测试 `tests/msgq_backlog_limits_test.go`：1 KiB × 1024 条和 16 KiB × 512 条分别触达条数/字节上限；覆盖满额保留、Ack 释放额度、原 Session 恢复、追加超限淘汰、健康邮箱隔离及新 Session 创建。
- 本地普通与 race 定向回归通过；`go test ./modules/msgq ./modules/agent -count=1` 通过。首次沙箱运行受构建缓存和监听权限限制，获准重跑后通过；未用跳过替代通过。
- 已接入两组客户端有限慢消费、离线积压及精确容量探针，复用既有通知协议和 AgentClient；未修改生产协议或会话实现。
- 两组本地正式包通过慢消费追平、原 SID 恢复、满额保留、追加溢出、新登录和带积压正常关闭；Agent 关闭保留邮箱，MsgQ 关闭不迁移邮箱。正常退出及 ownership 清理通过。
- [最新报告](session-backlog-acceptance-20261104.md)保留实际载荷、Stop 耗时、失败夹具修正和原始 artifact 索引。仍不证明物理网络背压、生产容量或全实例内存预算；本轮授权已完成。

## 账号接入与角色会话分离（第三批正式包验收已执行）

启用 `ServerOptions.AccountAccess` 的 Agent 采用以下接入顺序。账号策略、控制帧正文及凭据签验由项目提供；两组示例在正式入口启用该流程。

```text
Handshake → 应用验账号票据 → AccountReady（仅当前物理连接）
  ├─ AccountRequest → 应用处理 → AccountResult（同连接直回，可继续选角）
  └─ AccountRequest → 选角成功 → MsgQ OPEN / OPENED
                              → Downlink 绑定确认
                              → Ready（角色恢复凭据）→ 首次角色进入
Restore / 离线 Logout → IdentityResolver 验角色凭据 → 原会话的 MsgQ
```

框架回归覆盖选角前不取得邮箱、远端接纳前不返回凭据。第三批已用正式包验证同地址新 Agent 恢复原 SID，独立核对下行 Ack、顶号和退出，不重投上行。

2026-11-09 本地回归已通过：框架 Agent/MsgQ 定向与 race 测试、两组 server 全包测试、显式启用 Mongo 的建角恢复、应用接入集成测试，以及两组客户端测试与生产构建。命令和边界见[本轮回归记录](local-acceptance-matrix.md#2026-11-09-账号接入第二批本地回归)；该记录仅覆盖第二批回归。

2026-11-09 第三批：txgame 完整通过，SLG 首次 WebSocket 恢复未追平，随后在真实 gRPC 中稳定复现第 65 条触发本地背压，已补有界传输窗口并通过正式包复验；原日志缺少 cause，不能直接追溯历史那一次。新增跨 Game 建角、一次 RoleLogin 和跨 Agent 借号验收；原 SID 恢复、积压、正常退出与专用数据清理通过。有限探针不证明持续流量完成率或真实 GM 授权 HTTP，不跑云验收。见[正式包报告](account-access-acceptance-20261109.md)。

2026-11-09 的共享流＋CREDIT 恢复窗口修复已完成历史验收，见[修复报告](ws-restore-window-20261109.md)。2026-11-10 按确认方向改为共享控制流＋每 Session 独立下行流，移除 64 条应用接收队列和 CREDIT；Ack、邮箱容量及原 SID 恢复语义不变。当前接线和本地证据见[独立下行流验收](independent-downlink-acceptance-20261110.md)，Agent/MsgQ 需协调升级，不承诺混版本兼容。

## 生产待办与进入条件

以下为尚未覆盖的验收或部署事项，不是已经批准的自动执行清单。开启前确定实际需求、范围与验收标准。

| 事项 | 进入条件与责任边界 | 需要补齐的证据 |
| --- | --- | --- |
| 生产接入与部署 | 应用确定认证、密钥、限流、Agent 稳定地址、备份和升级策略；复用[部署要求](design.md)，不把示例能力等同生产就绪 | 部署契约及恢复步骤在目标环境可执行；控制面认证或 TLS/mTLS 等实现需求另行确认 |
| 当前版本云端容量与长期稳态 | 用户明确提供环境和目标负载；不自动租赁云实例 | 20/50 目标下完成率、P99、CPU/内存、队列及客户端计划发起延迟；[历史七机结果](audits/2026-09-28-seven-host-2050-acceptance.md)不替代新构建 |
| JetStream 生产可靠性 | 使用可靠任务并确定磁盘、副本及物理故障域，按[部署说明](deployment/jetstream-tasks.md)执行 | 跨宿主故障及持久化恢复；同机容器不证明生产容灾 |
| 会话积压容量 | 取得实际慢客户端、离线时长和消息大小；当前继续使用既定有界邮箱 | 容量、内存与裁剪表现，不放开无界缓存 |
| 大量 Submit 下的滚动排水 | 业务实际使用大量异步 Procedure；先确定并发、接纳额度和期限 | 排队、拒绝、结果、写回与实际退出；同步 Role/独占 World 的结果不覆盖该场景 |

配置中心与进程内热更、异常接管、自动扩容、单实体热迁移及新存储/生成器扩展，需新需求另行评估。历史榜单合并、奖励结算、赛季和 World 数据迁移属于应用业务，不列为 tx 框架待实现功能。

## 最新验收索引

各能力引用覆盖自身边界的最近证据，不将最新会话报告当作全部功能重测。历史失败不删除，也不按新统计口径改判。

| 日期 | 范围与结果边界 | 证据 |
| --- | --- | --- |
| 2026-11-11 | 直连普通 Tell 改为本地有界接纳。旧 MsgQ 归属只失效不补投；正常压测对每个发送/接收进程分别核验队满丢弃为零。该日构建只作本地验证，后续双连接构建的云端结果见本页里程碑。 | [链路契约](design.md#msgq-下行邮箱与控制数据分离) |
| 2026-11-11 | 远端接入按 SID/CID 合并待发 Ack。本地回环 gRPC 专项通过 50 轮 race；另以 1024 × 8 KiB 填满邮箱，裁剪后再次填满。覆盖同值保活、原流丢失后的回放、旧 CID 撤销和关闭确认。三机万连 180 秒复验上行/下行完成率 94.80558% / 94.80566%，P99 248.347 ms，未达原阈值。 | [累计 Ack 云复验](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/cumulative-ack-cloud-20261111.md) · [设计](design.md#msgq-下行邮箱与控制数据分离) · [回归用例](../modules/msgq/mailbox_ack_test.go) |
| 2026-11-11 | RPC 总额度三机万连 A/B：1024 条/8 MiB 与 65536 条/256 MiB 上行完成率 91.9667% / 91.7061%，P99 762.058 / 769.488ms，均未达标。大额度无整体收益，保留原额度、FIFO 与单批 16 条/64 KiB | [容量对照与取舍](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/rpc-capacity-ab-20261111.md) |
| 2026-11-11 | 发送容量 FIFO 修复通过本地/race/饱和 ABBA；三机万连完成 180 秒，上下行约 90.8166%、P99 800.588ms，仍未达标；Ack/owner 和三业务进程退出通过 | [FIFO 修复与原阈值验收](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/rpc-capacity-fifo-20261111.md) |
| 2026-11-11 | 同三机万连预热确认上行发送容量准入惊群；未修改正式实现，未通过 180 秒验收；三业务进程正常退出 | [定向诊断与修复建议](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/agent-loop-warmup-20261111.md) |
| 2026-11-10 | MailboxStream 控制请求即时合批 ABBA 无整体收益，已撤回；A1 达标，其余未达；功能与 race 通过，12 服务正常退出，Ack 裁剪和清理通过 | [应用侧对照与取舍](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/mailbox-control-batch-ab-20261110.md) |
| 2026-11-10 | 固定当前上行与下行合写的共享/独立下行 ABBA：吞吐与单位 CPU 倾向独立流，调度和上行等待更长，P99 无一致胜者；四轮未达原阈值，32 服务正常退出，生产不切换 | [正式链路对照](downlink-formal-ab-20261110.md)、[机器记录](validation/downlink-formal-ab-20261110.json) |
| 2026-11-10 | 即时合批 ABBA＋最终修复复验：长尾改善重复，吞吐有波动；保留候选，全包与并发回归通过，40 服务正常退出，原阈值仍未通过 | [实现与取舍](instant-batch-ab-20261110.md) |
| 2026-11-10 | 两组操作范围候选回归通过；txgame ABBA 减少分配且 P99 改善，吞吐一降一升，候选已撤回；32 服务正常退出，保留全部失败结果 | [操作范围对照](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/entity-scope-ab-20261110.md) |
| 2026-11-10 | 逐消息取消成本小范围对照；AfterFunc 和拆锁均不采用，取消/顺序 race 通过，正式两轮未达阈值；16 服务正常退出，生产发送实现不变 | [对照与取舍](send-cancellation-ab-20261110.md) |
| 2026-11-10 | 历史差异回查并修复独立 Downlink 合写回退；同负载 A/B/B/A 有收益，原阈值仍未达标，保留 sendGate | [修复与对照](downlink-batch-regression-20261110.md) |
| 2026-11-10 | 三轮正式链路拆分写额度等待：连接窗口耗尽与反馈接收延迟已定位；内核/netpoll 未完全归因，保留 sendGate；24 服务正常退出，原阈值未达标 | [写额度与反馈时间线](grpc-writequota-diagnosis-20261110.md) |
| 2026-11-10 | 单发送者正式链路 A/B/B/A 四轮：没有稳定收益，暂不采用；取消/顺序及三轮 race 回归通过，32 份服务正常退出码；保留完整分母和失败结果 | [原型对照与取舍](single-sender-ab-20261110.md) |
| 2026-11-10 | 正式 Agent 本地五轮诊断复现长等待；trace 确认发送权交接调度和上行写额度阻塞，无 profile 对照仍慢；完整计划均未达标，未改生产发送模型 | [正式链路诊断](agent-sendgate-diagnosis-20261110.md) |
| 2026-11-10 | 本地排除上行每 Session 流；饱和 gate 排队与均匀计划速率分开验证，取消契约通过，云端根因尚未确认 | [发送路径诊断](sendgate-diagnosis-20261110.md) |
| 2026-11-10 | 七机第三轮完整分母完成率约 87.24%、P99 520～522ms，未达标；第四轮发流前中断，实例退订后完成归档 | [云端报告](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/cloud-2050-20261110.md) |
| 2026-11-10 | 慢消费失败确认来自跨 Write 观察；修正测试后真实 TCP/WS、十轮 race 与 tx 全包通过，负向预读可被检出；无生产变更、未重跑云测试 | [写入阻塞取证补验](independent-downlink-acceptance-20261110.md#慢消费写入阻塞取证补验) |
| 2026-11-10 | idle Closing 原邮箱有界接续；Actor/RPC 并发及两组应用通过，热路径分配不变；tx 全包慢消费观察断言仍失败，未重跑云测试 | [本地修复、性能及未通过项](actor-idle-admission-20261110.md) |
| 2026-11-10 | 不限容量冷分配移除全目录扫描；原子边界与应用回归通过；七机重跑完成万连接入后准备期失败，20/50 未完成验收 | [本地回归](local-acceptance-matrix.md#2026-11-10-不限容量槽位冷分配修复)、[云端执行](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/cloud-2050-20261110.md) |
| 2026-11-10 | 独立下行流接入正式 Agent；双流关闭、反复重连与 TCP/WebSocket 慢端隔离，范围及命令见报告 | [本地验收](independent-downlink-acceptance-20261110.md) |
| 2026-11-09 | 共享＋CREDIT与测试独立流本地A/B；常驻资源、慢Socket、回放及有限流额度通过；7个60秒窗保留3个未达99.99%的结果，当轮未切换正式链路 | [A/B报告](downlink-stream-ab-20261109.md)、[机器记录](validation/downlink-stream-ab-20261109.json) |
| 2026-11-09 | 新账号链路、跨实例建角与借号、原地址恢复和积压；SLG 首轮失败保留，后续已完成窗口缺口复现与修复 | [正式包报告](account-access-acceptance-20261109.md) |
| 2026-11-04 | 两组普通正式包 Login/Agent/MsgQ 各 180 秒；正常阶段、恢复、22 次正常退出及清理通过，Agent 全窗口未达标单列；SLG 120 角色与 World 最终 Mongo 核验通过 | [完整报告](session-rollout-v2-acceptance-20261104.md)、[机器记录](validation/session-rollout-v2-20261104.json) |
| 2026-11-04 | 立即重连与旧接入关闭重叠修复；有限会话、顶号、旧票据、退出及正式包补验 | [重连报告](reconnect-window-acceptance-20261104.md)；此前接入拒绝和持久化失败见[补验报告](session-rejection-acceptance-20261104.md) |
| 2026-11-03 | 运行时边界收敛后的 txgame 在线发布、SLG Role/World 停服 A/B/A 与存档重载；各窗口的构建模式及停服计数分别记录 | [正式包报告](runtime-boundary-rollout-20261103.md) |
| 2026-11-02～04 | L0～L4 权限、共享加载取消、关闭期限、Reader/元数据、RPC 命名及 Agent/MsgQ 封装的定向回归与测量 | [日期化验收矩阵](local-acceptance-matrix.md) |
| 2026-11-02 | Actor 正常释放、重新认领、目录增量更新与缓存路径；World 启动边界 | [槽位验收](actor-placement-acceptance.md)、[边界收敛](actor-boundary-fixes-20261102.md)、[联合发布](actor-routing-rollout-acceptance.md) |
| 2026-11-02 | SessionID 独立发号、运行身份和真实 etcd 压缩恢复；不证明长期存储容量 | [发号与压缩恢复](session-id-allocation-acceptance.md) |
| 2026-10-30 | 两应用合服后的最终 Mongo 回写与重启读取；SLG 合服后两条 World 寻址路径 | [txgame](https://github.com/ngnl47/txgame/blob/master/docs/acceptance/timed-merge-20261030.md)、[txgameslg](https://github.com/ngnl47/txgameslg/blob/main/docs/acceptance/timed-merge-20261030.md)、[World 联合验收](https://github.com/ngnl47/txgameslg/blob/main/docs/acceptance/merge-world-20261030.md) |

EntityCache、GD 与 Procedure 的专项证据继续见[实体访问](entity-access-acceptance.md)、[缓存管理](entity-cache-management-acceptance.md)及[SLG Submit 业务验收](https://github.com/ngnl47/txgameslg/blob/main/docs/procedure-submit-acceptance.md)。应用各自维护接入边界：[txgame 计划](https://github.com/ngnl47/txgame/blob/master/docs/IMPLEMENTATION_PLAN.md)、[txgameslg 计划](https://github.com/ngnl47/txgameslg/blob/main/docs/IMPLEMENTATION_PLAN.md)；生成器待办以 [txgen 计划](https://github.com/ngnl47/txgen/blob/main/docs/IMPLEMENTATION_PLAN.md)为准。
