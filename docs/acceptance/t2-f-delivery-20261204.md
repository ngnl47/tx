# T2-F 六工程交付与收口

本文记录 F1～F6 六工程原构建及当批收尾结果。后续构建的证据分别见 [G3 来源与分派记录](t2-g3-invocation-20261205.md)、[G4 正式入口记录](t2-g4-formal-20261205.md)和[同局原票恢复专项](../../../txgame/docs/acceptance/README.md#ticket-resume)。

日期：2026-12-04。F1～F6 已完成配置、开放房间、整局历史、txbot 恢复及正式有限本地验收。本次追加 Create 预检失败的空 Room actor 回收和针对性回归，修正活动导航。没有重复整套 F6、扩大 Due fork、压测、提交或推送。

## 当前职责与流程

```text
Excel 配置 → Luban 配置产物 + 单一枚举 Go 声明
  → txgen 扫描 cmd/data → server、TS、txbot 的同源协议

txbot 玩家 API / stdin / 有限场景
  → Login → Gate node → Game node / Role actor
      → Create / List / Join / Current / StartFight
      → 选择实际宿主 → 内部 RPC → Pvp node / Room actor
          → 预检 → Fightroom 队列 → 地图快照、成员、阶段与帧历史
  → 凭据 + Due KCP Client 直连 Pvp node
      → 同一 Room actor → Fightroom 队列
      ← 原连接响应、实时帧、分批追帧 → 显式消费与确认
```

- 配置和协议是顺序执行的独立导出入口，Excel 为枚举唯一来源；生成类型使用 `EnumItemQuality`、`EnumPvpTeam`。不手工维护平行枚举。
- 房主默认红方，加入可指定红/蓝；地图与房间覆盖参数决定准备期、战斗期、人数不足是否开战及房主能否提前开战。房间规则保存创建时快照。
- Room actor 是通信入口，Fightroom 队列串行执行业务；SModFrame 每50ms封帧并按对局时长保留整局历史，ModFrame 保存玩家输入和恢复进度。客户端缓存与分批消费仍有界。
- 当前对局关联与公开列表复用 Redis；列表及终局关联清理是低频发布，调用方有限只读等待，不重投创建或加入。不可达不当作无对局。
- KCP 响应回原连接，连接代次隔离；不绑定 UID→Gate，不套用 SID。大厅继续保留 SID 邮箱、累计 Ack 和短断回放。Leave/结算由房间 Tick 宽限回收连接。

## 六工程交付清单

下列内容覆盖当前 T2 feature 的交付职责；较早 A～E 的实际结果见[原构建索引](t2-delivery-20261203.md)，不把原构建的单玩家和历史长度约束当作当前规则。HEAD 仅标识基线，未提交实现不包含在这些提交中。

| 工程 / 分支 / HEAD | 待交付内容 | 当前入口 |
| --- | --- | --- |
| tx / feature/pvp-kcp / `eebb3383595d035f63e5a716222891b8b66b07e2` | T2声明、分批计划、当前职责和验收证据；无运行时代码改动 | [主线](../IMPLEMENTATION_PLAN.md)、[开放房间契约](../../../txgame/docs/pvp-kcp.md#开放房间与当前对局) |
| txgen / feature/pvp-kcp / `b8ecc2a01650d7d231da8d9acf659b7d9f9b903d` | Actor唯一Handler声明源、纯客户端协议、显式路由、无参local tell；配置导出附带统一枚举输入，Go/TS可达类型投影 | [工程说明](../../../txgen/README.md)、[枚举证据](t2-f1e-enums-20261204.md) |
| txgame / feature/pvp-kcp / `8f9e1ec0e6c3c8f63ac984951d76e63dfad9ae86` | 配置/同源协议、Role actor建房编排、目录关联、Pvp node安全KCP、房间队列/阶段/阵营/封帧/恢复；补齐预检失败Actor回收及 G1 房间接入状态归属，G2 正式定向补验 | [接入说明](../../../txgame/docs/pvp-kcp.md)、[回归入口](../../../txgame/server/services/pvp/create_cleanup_integration_test.go) |
| txbot / feature/pvp-kcp / `2968b1d346c400dc01193a30ae2f81954d64ab8f` | 常驻Runtime、共享玩家API、stdio、Due KCP、选帧/消费/恢复；开放房间、冷恢复、双玩家有限场景与正式编排 | [用法](../../../txbot/README.md)、[玩家核心](../../../txbot/modules/player) |
| txclient / feature/pvp-kcp / `942ea482523f88c79902969561f903d3b3c8a985` | 同源TS协议/schema及枚举、纯请求描述调用；保持BON/WS/SID，不新增TS KCP实现 | [用法](../../../txclient/README.md) |
| txconfig / main / `2f4773f83945da24d32a1342b2053c35f67f93d3` | `__enums__.xlsx`、`__tables__.xlsx`、`battle.xlsx`、`pvp.xlsx`及说明；pvp.map和红蓝枚举的唯一配置源 | [配置源说明](../../../txconfig/README.md)、[F1证据](t2-f1-config-20261204.md) |

txconfig 的这5项待提交内容应纳入交付，不能因仍在 main 而遗漏；本轮不调整分支。Due fork 不是第六个待交付工程：`due-for-tx` 保持 `feature/tx-integration`，HEAD `a55dceb08c5be921b43f598bfcd02172e8217da8`，本轮核对工作区干净。

## F1～F6 有效断言与证据

| 批次 | 当前能力与有效断言 | 证据适用边界 |
| --- | --- | --- |
| F1 | pvp.map地图、人数、资源、准备/战斗时间与开关；Luban导出/加载校验 | [F1结果](t2-f1-config-20261204.md)，仅配置当批构建 |
| F1-E | 所有枚举统一导出、数值稳定、无双写、删除残留清理、独立Go/TS协议投影 | [枚举结果](t2-f1e-enums-20261204.md)，配置先于协议导出 |
| F2 | 地图规则快照、显式覆盖、指定阵营、房主开战/到期不足额、Create/Connect命名 | [F2结果](t2-f2-room-20261204.md)，当批内部准入与生命周期 |
| F3 | 公开列表、当前对局关联、占位/确认/取消、成员隔离、双宿主及真实Redis | [F3结果](t2-f3-directory-20261204.md)，核心与正式链路分列 |
| F4 | 整局帧上限、分批追帧、超原256帧恢复、实时交接及结束竞争 | [F4结果](t2-f4-history-20261204.md)，核心/协议回归 |
| F5 | 玩家API/stdio/场景共用；当前对局、冷恢复、双玩家、单方退出 | [F5结果](t2-f5-pair-20261204.md)，协议脚本不冒充多进程 |
| F6 | 正式List/Join/Current/StartFight路由、两地图和指定阵营、长断追帧、新SID冷恢复、自动开战、SID回放、双宿主排水和退出 | [正式结果](t2-f6-formal-20261204.md)、[机器摘要](t2-f6-formal-20261204.json)，同一对普通源码二进制的有限本地实测 |
| 本次收尾 | 建房预检拒绝后空Actor消失；成功建房和迟到失败不销毁原Actor、业务实例及confirmed关联 | 下方新定向回归，不能归入原F6二进制结果 |

旧 CID/Ack、连接代次、取消和队列排水的核心断言继续保留；具体归属按上述报告，不扩大为完整正式网络故障注入证明。

## 本轮针对性回归

生产改动仅为 [Create Handler](../../../txgame/server/services/pvp/handler/fightroom.go) 的 `defer modules.Room().ReleaseAbsent(id)`。沿用 Manager 对房间是否存在的判断和既有 OnEnd 接线，不新增计数器或关闭状态机。

```text
Create Handler → 预检/创建 → 返回前 ReleaseAbsent
  ├─ 无业务房间：OnEnd → 请求销毁空 Room actor（没有业务实例及成员连接）
  └─ 已有业务房间：不回收，保留原实例及成员关联
```

新增 [TestFormalCreatePreflightReclaimsOnlyAbsentActor](../../../txgame/server/services/pvp/create_cleanup_integration_test.go) 复用正式 Service、生成RPC、Due Actor及真实本机Redis/etcd；未启用KCP、未替换Handler。随机应用命名空间隔离，清理仅匹配本用例前缀，不清空共享数据库。

- 修复前实际失败：`建房预检失败留下空 Room actor`；该失败由目录预检返回 `pending operation required`，不是连接失败或跳过。
- 加入单行收尾后，新用例普通/race均通过。随后同ID建房成功；已确认操作再次Create被拒绝，原Actor指针、CreatedAt、OwnerRoleID及confirmed关联均保留。
- Handler与业务room包普通/race通过；真实Redis下双宿主发布/清理及取消预检用例race通过。
- 本用例只证明Actor/业务实例边界；关闭日志中的未发送终局通知不作为通知交付证据，终局交付仍引用原F6及既有专项。

工作目录 `txgame/server`，实际命令（Go缓存及临时目录定向到 `/private/tmp`）：

```sh
TX_ETCD_ENDPOINT=127.0.0.1:2379 TXGAME_ROOM_REDIS_URI=redis://127.0.0.1:6379/13 go test ./services/pvp -run '^TestFormalCreatePreflightReclaimsOnlyAbsentActor$' -count=1 -timeout=45s -v
TX_ETCD_ENDPOINT=127.0.0.1:2379 TXGAME_ROOM_REDIS_URI=redis://127.0.0.1:6379/13 go test -race ./services/pvp -run '^TestFormalCreatePreflightReclaimsOnlyAbsentActor$' -count=1 -timeout=45s -v
go test ./services/pvp/handler ./services/pvp/modules/internal/room -count=1
go test -race ./services/pvp/handler ./services/pvp/modules/internal/room -count=1
TXGAME_ROOM_REDIS_URI=redis://127.0.0.1:6379/13 go test -race ./services/pvp/modules -run 'Test(CanceledPreflightReleasesOnlyPendingOperation|TwoRoomHostsPublishAndClearAssociations)$' -count=1 -timeout=45s -v
```

本次源码 SHA-256：

| 文件 | SHA-256 |
| --- | --- |
| `txgame/server/services/pvp/handler/fightroom.go` | `105eef52cae43556d01d310c6ddeb40569345e46544521cb6f54400c5f0ebb02` |
| `txgame/server/services/pvp/create_cleanup_integration_test.go` | `77f08d57583dbce91de91e142fbc9070537de1f9fdd669cfbcacdb26afafa4d0` |

本机日志在 `/private/tmp/tx-f6-closeout-20261204/`，摘要记录在本节；临时日志不纳入仓库。初次受限沙箱连接等待被中止，未算作有效RED；随后获准使用本机依赖的执行才复现上述断言失败。

交付核对：一次独立只读审查核对本次差异、原生销毁边界与保存日志，未发现阻塞问题；审查没有独立重跑测试。本批文档331个本地文件链接、34个锚点有效，tx/txgen/txgame/txbot/txclient/Due的 `git diff --check` 通过。txconfig 的完整差异检查受本机缺少 git-lfs 限制，仅 README 定向检查通过；本批未修改或重新验收 Excel。原F6报告及机器证据未改写。

## G1/G2 后续收口（当批工作区）

当前接入凭据、连接代次和退出状态归 Fightroom/Fightrole；独立 Battle 成员表已删除。六工程的配置/协议职责不变；本轮 G2 只改 txgame 正式测试与文档、tx 计划与证据，txgen/txbot/txclient/txconfig 既有变更保留。G1 核心迁移见 [G1 记录](t2-g1-ownership-20261204.md)，G2 真实本机 Redis/etcd/KCP 与 txbot 核心普通/race 结果见 [G2 记录](t2-g2-formal-20261204.md)。上方 Create 修复的命令与源码摘要仍对应当时构建，未回填为 G2 结果。

## 剩余边界与下一步

- KCP 手工准入白名单与生成路由集合的收敛后置；本次不调整接入权限。
- 本次修改未重新制包或运行完整F6。F6的原server/txbot摘要、配置和驱动证据保持不变；它证明修复前工作区的正式流程，当前回收补丁只由本节定向回归覆盖。
- 未新增弱网、跨机、容量/长稳、真实战斗执行/快照或异常宿主战斗状态重建能力；不以有限联通验收推断这些能力。
- 当前交付由用户提交和推送；六工程共同保留配置→协议的生成顺序与原构建证据，不自动进入后续功能、云测或压测。
