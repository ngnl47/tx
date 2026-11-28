# Actor 归属与 Due 定位

N2 已删除旧 Slot、Generation、MainServerID 分组放置及其控制面。当前正式链路复用 Due Registry、Locator 和原生 Actor，不保留旧宿主或兼容入口。

```text
tx/
├── modules/actor/                  # [L2] Due 增强，不维护第二套邮箱或成员目录
│   ├── location/location.go        # 首次绑定、正常退出确认、旧绑定条件清理
│   ├── lifecycle/entities.go       # 原生 Actor 按需创建、显式销毁与关闭排水
│   └── call/call.go                # 内部 Call 的完成关联
├── server/cmod_node.go             # [L3] 服务级 Node 装配、完整关闭与退出登记
└── modules/discovery/              # [L2] 进程成员、公开端点与发号依赖

Due Registry                       # Node 的 NID、地址、状态
Due Locator                        # UID + 服务名 → NID；绑定与成员租约分离
Due Node / Actor                   # Route 分派、串行执行与原生生命周期
```

## 首次绑定与后续调用

全局实体 UID 不重复；同一 UID 的不同 Actor Kind 可共享同一服务 Node，邮箱仍各自独立。取消 MainServerID 共节点规则，同机与跨机采用相同业务流程，不通过同机检测直接修改其他实体的 GD。

发起方先确定实际宿主，再定向发送准备请求。首次缺失时在相应服务的 work 候选中选择，通过 Locator 的 `BindNodeIfAbsent` 原子返回获胜 NID；并发请求使用同一获胜归属。已有绑定沿用 Due 的位置与成员能力，不按成员数量重新散列。

Role 负责建房意图校验、选择 PVP 宿主并内部 RPC 建房；房间业务存在性由应用判断。玩家进入绑定与房间实体归属分开，不强制迁移业务入口。

## 退出与旧绑定清理

进程关闭先关准入、排空已领取可靠任务，再等完整 Node.Close、Procedure、最终写回及服务收尾。全部成功后由 `NodeSpec.ConfirmExit` 登记正常退出，再 Destroy/注销。`ReleaseNodeBindings` 只释放本地关闭等待，不批量删除远端 UID 绑定。

后续请求发现旧 NID 已摘除时，须读取正常退出确认；已确认才按旧 NID 条件解绑，再竞争首次绑定。缺席、暂时不可达、确认查询失败均不能解释为允许接管；异常节点接管后置。条件解绑不得删掉其他请求已建立的新归属。

Gate 的旧端点缓存修正沿用 Due：发送前找不到旧 NID 端点时，条件清缓存并重定位一次；有效则完成当前请求的首次发送。消息已经发送后不重投，不根据成员缺席自动改派。

## 保留与删除

保留 JetStream 可靠任务、SID/CID/Ack、原 SID 短断回放、Procedure、EntityCache 与 WriteBack。通信 Actor 卸载不删除 Locator 绑定，也不销毁房间业务实例。

旧 `CModActor`、`NewType`、Slot SPI、PlacementQuery、激活 Probe/Ensure/Retry、NATS 归属失效通知及 `txctl create-slot/promote-slot/prepare-handoff` 已删除。当前容量调度后置，不恢复 assignment 配额或另一套目录。

当前能力与验收边界见 [N2 证据](acceptance/due-n2-capability-evidence.md)和 [N3 总表](../../txgame/docs/acceptance/n3-entry-map.md)。
