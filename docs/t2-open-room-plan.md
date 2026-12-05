# T2-F 开放房间、地图配置与整局恢复实施计划

更新：2026-12-04。F1/F1-E 配置和枚举接线、F2 房间生命周期、F3 公开列表与当前对局关联已完成本地实现与针对性回归。F3 结果及未验证边界见[F3 证据](acceptance/t2-f3-directory-20261204.md)。F4 已完成整局历史、分批追帧与长断线恢复的本地接线及针对性回归，见[F4 证据](acceptance/t2-f4-history-20261204.md)；F5 已完成玩家操作、冷恢复与双玩家场景接线及本地回归，见[F5 证据](acceptance/t2-f5-pair-20261204.md)；F6 已完成正式有限本地验收，见[F6 证据](acceptance/t2-f6-formal-20261204.md)；未压测、未提交推送。主入口为[统一计划](client-protocol-txbot-plan.md#当前下一步)，既有结果仅对应各自适用构建。

## 目标与固定边界

这是开放房间 debug 工具：玩家创建、浏览、指定红蓝加入；准备期到点允许不足人数开战，房主可提前开战。保持 Role actor 校验和内部 RPC 建房，KCP 只接入 Pvp node，同一 Room actor Handler 投递 Fightroom 有界队列。新增当前对局查询，支持重新登录后的业务定位。服务端保留整局确认帧，客户端分批执行和确认。

不建设 Match node、邀请流程、容量预占、行为树、自动发流、真实战斗模拟、快照服务或异常宿主迁移；不扩大 Due fork，不修改 tx 运行时。txbot 的玩家核心、stdio 和有限场景共用 API，压测继续独立。客户端只生成协议，不生成服务调用流程。

F2 已接入地图快照、准备/开战、阵营与 Create/Connect 协议。F3 已接入公开加入、列表/当前对局查询，F4 已改为按 BattleSeconds×20 保留整局历史，客户端仍按批消费并维持256帧/1MiB上限；既有证据按原构建保留；新规则完整入口以 F6 本轮证据为准。

## 简要流程

```mermaid
flowchart TD
    A[Create MapID 与可选房间参数] --> B[Role actor 校验并选择宿主]
    B --> C[内部 Create 初始化 Fightroom
房主默认红方、进入准备期]
    C --> D[开放列表：准备中且未满]
    D --> E[Join 指定红蓝
房间队列检查席位与业务身份]
    E --> F[领取凭据 → 安全 KCP → PVP_Connect]
    C --> G[准备截止 或 房主 StartFight]
    G --> H[锁定成员与阵营
记录战斗起止时间]
    F --> H
    H --> I[50ms封帧 → 整局历史 → 成员下行]
    J[重新登录后查询当前对局] --> K[定位原房间、重新签发凭据]
    K --> L[Resume：分批追帧、执行、确认
追到实时并重新校准]
    I --> L
    I --> M[结束 → 原连接宽限 → 释放历史与索引]
```

图中连接与开战是独立事件；没有 KCP 接入也不阻止配置允许的到时/房主开战。战斗开始后不再加入新成员，原成员仍可连接或恢复。

## 业务状态与所有权

| 数据/能力 | 权威及生命周期 |
| --- | --- |
| 地图规则 | txconfig Excel，经现有 Luban 导出；创建时固定有效配置，已有房间不热变更 |
| 房间成员、阵营、房主、阶段和帧 | Pvp node 的 Fightroom 队列；通信 Actor 不拥有或重建业务实例 |
| 当前对局关联 | Game node 业务模块经现有 Redis Access 管理，按已认证 RoleID 保存操作代次、待确认/已加入状态及 RoomID；不写入 tx 通用定位器 |
| 开放房间索引 | Redis 中可重建的发现索引，由 Pvp node 发布/移除；不是成员准入权威 |
| 宿主定位 | RoomID→NID 复用 Due Locator，NID→节点/端点复用 Registry；不新建第二套节点路由目录 |
| 接入 | 既有成员领取限时凭据；PVP_Connect/Resume 验证并替换原连接代次；不改 UID→Gate |
| 帧消费 | txbot battle/player 持有 V/E/恢复边界及有界缓冲；SID/Ack 仍属于大厅 session |

账号 UID 与角色 RoleID 不混用；当前对局查询从已认证 Role actor 取得 RoleID，不接受客户端任意查询他人的资格。首期约束一名角色最多一个未结束的对局加入操作；不禁止同一客户端进程控制多个不同角色。

### 列表、加入与当前对局查询

- 列表按地图筛选、分页并限制单页扫描数量（1～100），响应 `NextRoomID` 为最后扫描项；过期摘要造成的空页也继续使用游标，0 表示结束。返回 RoomID、地图、房主、人数/上限、准备截止等公开字段，不返回凭据。列表可短暂陈旧，最终席位检查由房间队列原子完成。
- 新建/加入先取得该角色操作代次；房间准入成功后条件确认当前关联。取消或超时后结果可能未知，保留待确认供后续查询，不立即放行另一房间，不重投未知结果。
- 对待确认操作，向原宿主查询成员/创建结果；无法确认时明确返回待确认或不可用。只有明确失败且旧操作不会再提交，才条件释放关联。不能仅因查询暂时无成员、Registry 缺席或 TTL 到期就允许再次加入。
- 查询“当前对局”不要求调用者知道 RoomID；取得业务关联后，经现有定位到宿主复核当前成员和阶段。领取新凭据继续使用 Access，不在列表或 Redis 缓存里长期保存 Ticket。
- 退出、结束和迟到清理均按 RoomID＋操作代次条件执行，不能删掉新的对局关联。Redis 索引 TTL 是兜底清理，不是房间存活或资格的最终依据。异常进程恢复不在本批承诺范围内，错误必须可见，不能制造新对局覆盖未知旧状态。

### 准备、开战与退出

- Create 只初始化准备期；保留 CreatedAt，PrepareEndsAt 从创建时间与有效配置确定。战斗帧 epoch 和 BattleEndsAt 在实际开战时确定，不能继续从创建起封帧。
- PlayerCount 为人数上限。红蓝由 Join 指定；房主创建时红方。不自动平衡，不增加每队人数约束，允许同方搭配进行调试。
- 准备期间可加入；同一角色重复加入返回既有身份，不能顺便换边。短断不释放席位。新加入与开始战斗在同一房间队列中排序，开战后拒绝新增成员。
- AllowOwnerStart 开启时允许房主提前开始；AllowUnderfilledStart 开启时不要求满员。不会额外要求全员 Ready 或 KCP 已连接。
- 自动开始和房主手动开始共用单一 StartFight 业务转换。并发/重复开始只产生一个时间轴及固定截止，返回同一次开始结果，不重新计时。
- 工程规则：若关闭 AllowUnderfilledStart，自动开始时不足人数则结束准备房间；手动开始时不足人数明确拒绝。若关闭 AllowOwnerStart，房主请求也拒绝。默认两项开启，符合本轮 debug 用途。
- 工程规则：准备期普通成员主动离开可释放席位；房主主动离开结束准备房间，不实现房主转移。仅断连不等于离开。战斗中离开只结束该玩家接收/输入资格，保留初始名单及已接纳输入，其他玩家继续到原截止；无输入沿用补零规则。结束仍走最终通知尝试、原连接宽限和排水。
- 成员名单中的历史槽位不等于仍有进入资格：战斗中已主动离开的玩家不能通过新Access/Connect清掉退出状态重返；准备期释放后需重新走业务Join。准备期签票返回预计对局结束时间，开战后按真实战斗截止和成员资格校验；准备期原票可跨开战使用。

以上工程规则是为可执行计划明确的默认行为，实施前若需求变化先修订对应契约，不默默扩展玩法。

## pvp.map 配置

新增 `txconfig/excel/pvp.xlsx` 的 `map` Sheet，登记 `pvp.TbMap / pvp.Map`（沿用现有命名公式），并在 `__enums__.xlsx` 登记红蓝枚举。复用现有 Go/TS 配置生成，不新增 YAML 镜像配置或第二个配置读取器。

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| Id | int | 地图配置主键 |
| Name | string | 地图名称 |
| PlayerCount | int | 房间人数上限 |
| PrepareSeconds | int | 自动开始前等待秒数，0表示立即到期 |
| BattleSeconds | int | 开战后的正数战斗秒数 |
| ClientMapResource | string | 客户端地图资源名 |
| AllowUnderfilledStart | bool | 不足人数仍可开始，debug 示例为 true |
| AllowOwnerStart | bool | 房主可提前开始，debug 示例为 true |

提供至少两条不同地图/人数/时间的样例。创建可覆盖 PrepareSeconds、BattleSeconds 及两个开关，缺省使用地图表；不新增任意字段 map 或配置表达式。服务端验证有效参数，保存本房间固定规则。MapID、人数、资源名不通过覆盖选项伪造；改变这些参数选择另一条配置。配置导出由 Luban 原生范围校验人数、时间及总帧数运算边界；生成加载器沿用版本与摘要校验，不重复实现范围校验。F2 在房间创建时校验合并覆盖参数后的有效规则，不因可配置而解除每玩家每帧指令上限。

现有 `battle.xlsx/rule.Duration` 的调用方迁完后移除被替代字段/表及对应登记和产物，不保留两处决定战斗时长的配置。只删除无其他使用者的内容。三个既有 edition 同步导出，保留工作簿样式与公式结果，Excel 变更必须通过真实导出验证。

## 声明示例与命名调整

以下是当前声明摘录，源定义位于 gen/cmd；省略返回 DTO 的完整字段及既有方法。运行期上下文仍由 txgen 生成，不加到输入接口。红蓝类型为 data.EnumPvpTeam，由配置枚举投影生成，不手写平行枚举。

```go
type RoleFightroom interface {
    // @invokeFrom client
    Create(*FightRoom_Create) (*FightRoom_CreateResp, error)
    // @invokeFrom client
    ListRooms(*FightRoom_List) (*FightRoom_ListResp, error)
    // @invokeFrom client
    JoinRoom(*FightRoom_Join) (*FightRoom_JoinResp, error)
    // @invokeFrom client
    CurrentRoom(*FightRoom_Current) (*FightRoom_CurrentResp, error)
    // @invokeFrom client
    StartFight(*FightRoom_StartFight) (*FightRoom_StartFightResp, error)
}

type FightRoom_Options struct {
    PrepareSeconds *int32
    BattleSeconds *int32
    AllowUnderfilledStart *bool
    AllowOwnerStart *bool
}
type FightRoom_Create struct { MapID int32; Options *FightRoom_Options }
type FightRoom_List struct { MapID int32; AfterRoomID int64; Limit int32 }
type FightRoom_Join struct { RoomId int64; Team data.EnumPvpTeam }
type FightRoom_Current struct{}
type FightRoom_StartFight struct { RoomId int64 }

// @actor type:"fightroom" id:"int64"
// @route service:"pvp" stateful:"true"
type Fightroom interface {
    // @invokeFrom cluster
    // @mode call
    Create(*FightRoom_CreateInstance) (*FightRoom_CreateInstanceResp, error)
    // @invokeFrom cluster
    // @mode call
    StartFight(*FightRoom_StartFightPlayer) (*FightRoom_StartFightResp, error)
    // @invokeFrom client
    Connect(*PVP_Connect) (*PVP_ConnectResp, error)
}
type FightRoom_StartFightPlayer struct { RoleID int64 }
type PVP_Connect struct { RoomId int64; Ticket string }
```

CreateInstance 携带已认证房主、MapID、创建时间、有效参数和操作代次；不能直接透传未经验证的客户端名单。内部加入/状态查询仍走同一 Actor 接口，传 RoleID 和操作代次；房间返回实际成员、阵营和阶段。客户端 Current 响应区分无对局、待确认、准备中、战斗中和不可恢复，不把不可达伪装成无对局。

房间状态/初始描述增加 MapID、有效地图规则或其稳定身份、OwnerRoleID、成员/阵营、准备及战斗起止时间。准备期尚未有战斗起止时间时显式为零，不能填入预计值伪装已开战。当前无随机玩法，不提前增加随机数服务；将来有随机战斗逻辑必须把初始化种子纳入可重放描述。

| 当前名称/用途 | 目标 | 删除与保留边界 |
| --- | --- | --- |
| 内部 Fightroom.Start、FightRoom_Start/StartResp | Create、FightRoom_CreateInstance/CreateInstanceResp | 同批迁移调用及有效断言，不保留别名 |
| 客户端 FightRoom_Create/CreateResp | 保留名字并增加地图/参数，返回准备状态 | 不与内部创建 DTO 共用权限字段 |
| Fightroom.Join、PVP_Join/JoinResp | Connect、PVP_Connect/ConnectResp | 物理 KCP/握手先完成，再认证关联成员；更新生成的路由映射和所有客户端 |
| 新增业务 FightRoom_Join | Role actor 编排成员加入与阵营 | 不替代 KCP 认证；不隐式执行 Gate BindNode/BindActor |
| 房主提前开战 | FightRoom_StartFight，内部 StartFight | 计时 Tick 复用业务转换，不伪装房主 RPC |
| 原 Gate 场景 Enter/Leave、PVP_Act | 保留仍有正式调用的绑定路径 | 与新业务成员加入分开，不因为名字类似直接删除；需明确成员先存在再绑定 |
| PVP_Resume、Catchup、Progress | 保留并适配整局历史/准备阶段 | 连接代次、显式确认、取消及不重投不变 |

## 整局帧历史与恢复

以下为 F4 原构建契约。下一批对固定恢复帧、客户端操作准入与超时补缺的调整见[追帧实施计划](client-protocol-txbot-plan.md#kcp-live-recovery)。

1. SModFrame 从实际开战起按50ms封帧，保存1至最终帧的不可变记录，战斗秒数×20给出最大帧数；人数及每玩家每帧最多8条指令共同约束载荷。校验配置运算溢出并记录上界，不宣称未经测量的内存成本。
2. 用有界总帧数的追加存储替代256帧环形覆盖；实时通知保留独立发送游标，Catchup 每次仍最多32帧。所有权保持返回独立副本，不暴露可变历史。
3. 结束/排水不能将整局历史复制进 final Snapshot 或一次性发出。最终状态与有限通知批次分开；房间原回收流程结束后释放历史。本批不保留销毁后的回放仓库，不承诺结束后任意时间恢复。
4. 准备期连接只同步当前房间状态，不从创建起产生战斗帧。开战向已接入成员发布初始描述与时间轴；晚连接的既有成员从第0帧恢复。
5. 长断后从客户端实际执行E续接；新客户端对象重新登录后先查询当前对局，取得初始描述并从E=0重放。不能把服务端保存的旧客户端E当作新客户端已执行，不能伪造 established 本地状态绕过检查。
6. 追帧期间不向客户端灌入远超其消费窗口的实时帧。客户端按批拉取、Read/Confirm并释放；房间在队列内协调历史与实时发送游标/边界，不复制第二套历史，不在网络回调执行模拟。当前实现未确认 H 时暂停该玩家实时帧，确认后只推送 E 后256帧内的载荷；发送快照固定原物理 Binding，不按 UID 重查新连接。Read 依据已知 H、已封帧或较晚帧报告缺口，调用方显式 Catchup。保留256帧/1MiB客户端缓冲目标；若具体衔接发现契约冲突，先明确再调整，不能通过无限增大缓存掩盖。
7. 接管新连接后，恢复该玩家整局一次性指令编号上界（包括旧连接已接纳而尚未封帧的指令），不重复使用 CommandID；InputSeq 继续按接入代次。冷恢复确认追赶完成后重新校准目标帧，再允许输入。
8. 验证从0重建的是本示例的连续帧消费与载荷一致性，不冒充真实战斗模拟、预测回滚或宿主进程故障恢复。房间结束会终止恢复；整局历史不延长原战斗寿命。

## 实施批次与验收范围

每批先补关键失败断言，再改源声明/实现并生成，迁移有效旧断言，运行相关本地回归后更新实际结果。下列命令是计划入口，不表示已运行；需要真实依赖时使用既有本地隔离编排，不连接旧云实例。

### F1 配置源与声明准备

- [x] 新增 `txconfig/excel/pvp.xlsx`，更新 `__tables__.xlsx`、`__enums__.xlsx` 和 README；两条地图、红蓝枚举共用 Excel 来源，保留原登记行样式与公式缓存。
- [x] 通过 `txgame/gen/run.sh config` 生成 Go/TS 配置与 utc/pacific/beijing 三组 JSON。范围标签由 Luban `--strict` 校验，txgen 仅映射校验后的基础类型；非法导出不发布新产物。
- [x] `txgame/gen/main/txgen/config_test.go` 覆盖真实导出、生成 Go 编译/加载、两地图字段、枚举、缺失地图、非法人数/时长/帧数、显式零值与 Excel 空值；TS 覆盖三组加载，现有 Room 回归通过。
- [x] Excel 空准备值为0、空布尔为false，沿用现有零值语义。Create 覆盖参数的缺省与显式 false/0 是 F2 的协议契约，不由 Excel 空格表达。F1 当批保留旧 Duration；F2 已由 pvp.map.BattleSeconds 替代并删除该字段。
- 枚举协议投影：F1 原交付仅完成配置；后续确认统一导出全部配置枚举为一个输入声明文件，独立按 [F1-E](#f1e) 实施，不回填 F1 原验收结果。
- 实际本地结果、适用源码摘要及命令见[F1 证据](acceptance/t2-f1-config-20261204.md)。配置可用不表示开放列表、阵营、准备期或整局历史已接线。

<a id="f1e"></a>
### F1-E 统一枚举声明接线（已实施，本地回归通过）

结果见 [F1-E 本地证据](acceptance/t2-f1e-enums-20261204.md)。配置导出增加一个枚举声明文件输出，GD/协议导出继续扫描 Go 声明；提交、推送由用户操作。

#### 固定契约与流程

- Excel `txconfig/excel/__enums__.xlsx` 是唯一来源。全量输出，不配置枚举名单，不手写成员或数值。
- 复用固定 Luban 5.1.0、.NET8 和已有 `schema-json --strict` 导出；不改 Luban DLL、模板，不新增 Excel 解析器或专门的 Luban 执行。
- `txgame/gen/config.yml` 新增可选 `enumDeclarationsOutput: data/config_enums.gen.go`，路径相对 YAML。未配置的其他工程保持现有配置导出行为。
- 文件固定声明 `package data`，带 `txgen_fixture` 构建标签及生成所有权标记；内容只使用已有 `@genEnum` 和 `int32` 成员标签。采用 `Enum` 前缀加驼峰全名：`item.Quality → EnumItemQuality`、`pvp.Team → EnumPvpTeam`，类型与服务端文件名一致，投影重名拒绝，保留明确数值，不用 iota、不按排序重新编号。
- config 阶段从 Luban 临时 schema 中提取枚举；generate 阶段只读取 Go 声明，不调用 Luban、不读取运行时 config 包。最终客户端类型沿用协议引用可达规则，不额外添加 `@customExport` 强制导出全部枚举。
- 不新增正式 Join 协议或 Handler，不切换房间行为，不改 tx/Due/BON/txbot 玩家核心，不进入 F2、不压测。

```text
__enums__.xlsx → Luban 校验后的 schema.Enums
  run.sh config → 既有 Go/TS 配置及 JSON + data/config_enums.gen.go
  run.sh generate → 现有 GD/cmd 扫描 → 服务端 Go / 客户端 TS / txbot Go
```

修改 Excel 后先运行 config，再运行两个协议 export 脚本；仅修改普通 GD/cmd 可直接 generate。中间声明随生成产物维护。遗漏 config 阶段会留下旧声明，发布前用完整再生成和差异检查发现，不增加运行时指纹拦截或隐式跨阶段调用。

#### 步骤1：枚举集合与声明渲染

文件：`txgen/configgen/schema.go`、新增 `txgen/configgen/render_enum_declarations.go`，私有函数单测放在同包 `enum_declarations_test.go`。

接口：`renderEnumDeclarations(enums []enum) ([]byte, error)`，输入现有 schema 的枚举集合，输出完整 Go 输入声明。只在渲染中排序副本，不改变现有配置输出的成员顺序。

- [x] 先补 `TestRenderEnumDeclarations`：两种枚举全部输出、非连续值1/6保持、重排行结果稳定、删成员无残留、空集合生成有效空包；无效成员名明确失败，不静默更名。
- [x] 运行 `go test ./configgen -run TestRenderEnumDeclarations -count=1`，确认缺少实现导致失败，再实现渲染并复跑通过。
- [x] 复用现有名称规则，检查类型与成员满足 Go 导出声明要求；生成标记与手写文件区分。范围是整数枚举声明，不增加位标志辅助方法或新注解。

#### 步骤2：接入配置导出与单文件发布

文件：`txgen/configgen/generate.go`、`generate_test.go`、`enum_declarations_test.go`。扩展现有私有发布函数接收可选枚举文件目标；保留配置目录发布规则，不抽通用产物发布框架。

接口：options 增加 `EnumDeclarationsOutput string`；Generate 收集每个 target/edition 的枚举集合，经规范化比较一致后只渲染一次。继续先准备全部输出，再发布。

- [x] 先补 `TestEnumDeclarationsConsistentAcrossExports`：仅顺序不同允许，名称/数值不同拒绝；不能取最后一次 schema 覆盖先前定义。
- [x] 先补 `TestPublishEnumDeclarations`：更新目标文件保留同目录手写 GD；拒绝覆盖无本生成器标记的文件；单文件与配置目录发布中途失败，先前替换项回滚；无枚举时覆盖为空声明而不保留旧成员。
- [x] 运行上述定向测试确认失败，再实现 YAML 解析、路径边界、集合核对和单文件暂存/备份/替换/回滚。输出文件不得落入被整体替换的配置目录或 Excel 输入目录；不得把 gen/data 整目录作为配置产物接管。
- [x] 运行 `go test ./configgen -count=1`，预期全部通过。保留未配置枚举输出时的既有断言；回滚只承诺正常错误路径，不承诺跨目录进程崩溃原子性。

#### 步骤3：三端生成与 BON 隔离验证

文件：新增 `txgen/tests/config_enum_projection_test.go`，复用 `tests/config_export_integration_test.go`、`go_client_generation_test.go`、`typescript_generation_test.go` 的生成和编译辅助。真实业务声明本步不改。

- [x] 新增 `TestConfigEnumProjection`：从现有 Luban 配置夹具真实生成声明；在临时 cmd/GD 中引用其枚举，覆盖直接字段、嵌套 DTO/GD，以及未引用枚举不进入客户端产物。
- [x] 运行 `go test ./tests -run '^TestConfigEnumProjection$' -count=1`；修正夹具的 TS 导入/命名后通过，现有 gen 扫描及 Go/TS 输出无需修改，未引入外部包加载。
- [x] 生成并编译完整服务端包、独立 Go 客户端包，执行 Go↔TS BON 互通；断言类型/数值与 Luban 一致，不额外生成存储或标脏能力，独立客户端不引用服务端或 config 加载器。
- [x] 覆盖输入与已有手写类型同名时生成明确失败；保留基础整数解码语义，类型投影不自动提供阵营准入校验。
- [x] 回归既有 ClientProjection、GenerateGoClient、GenerateTypeScript 及 Luban 导出用例；测试缺失 .NET/TS 运行环境时明确报告，不把跳过当通过。

#### 步骤4：应用接线、再生成与交付

文件：`txgame/gen/config.yml`、生成的 `gen/data/config_enums.gen.go`、`gen/main/txgen/config_test.go`；同步实际变化的 server/gen、txclient/src/gen、txbot/gen 产物。文档更新 `txconfig/README.md`、`txgen/docs/reference.md`、`txgame/docs/configuration.md` 和主线计划。

- [x] 在真实应用导出测试中先补全量枚举断言，既含现有道具枚举又含 EnumPvpTeam；验证 config 输出后再扫描 data 的顺序，生成失败不覆盖旧声明。
- [x] 添加 YAML 输出位置并执行：`cd txgame/gen` 后依次 `./run.sh config`、`./export-txgame.sh`、`./export-txbot.sh`。重复同序列确认稳定，不手改生成产物。
- [x] F1-E 当批使用隔离夹具验证可达枚举；当前 F2/F3 正式协议已引用 EnumPvpTeam，Go/TS/txbot 均生成对应声明。
- [x] 本地回归：txgame/gen `go test ./main/txgen -count=1`；server `go test ./gen/data ./gen/cmd ./gen/config`；txbot `go test ./gen/...`；txclient 配置测试及 `npm run build`。若发生 BON/协议输出行为变化，追加对应完整协议互通测试，不自动扩展为正式房间验收。
- [x] 核对生成差异仅涉及枚举声明及其合法派生产物，保留原房间协议/生命周期、SID/Ack 和原 F1 证据边界。交付前完成本轮差异审查，记录实际命令和结果；展示输入声明、生成代码与简要流程，不提交推送。

#### 审查重点与完成标准

五项重点分别由上述测试承接：重排行不改数值（步骤1）、删除后无残留（步骤1/2）、多端枚举不一致不静默覆盖（步骤2）、混放手写文件不被替换且失败可回滚（步骤2）、三端可达类型及独立依赖正确（步骤3）。本轮步骤已通过，实际命令与边界见 F1-E 证据；本计划本身不作为运行证据，也不构成 F2 实施授权。

### F2 房间生命周期、阵营与协议迁移

- [x] 修改 `txgame/gen/cmd/{role_fightroom,fightroom}.go`，同批完成 Create/Connect/StartFight 命名和实际调用迁移；同步 txbot 的 battle/player、control/scenarios、Go产物及txclient TS产物，不保留兼容名。
- [x] 修改 `txgame/server/services/pvp/modules/internal/room/{module,state,manager,connections,executor,frame}.go`、Handler及Game编排：配置快照、准备计时、房主、成员阵营、统一开战；使用现有队列，保留关闭排水。
- [x] 验收：房主默认红；指定红蓝/重复加入/满员；StartFight与超时竞争只开战一次；开关false生效；准备超过原60秒不提前结束；实际开战后计时，重连不重置；准备离开与战斗离开不同边界。
- [x] 验证准备期凭据可接入但战斗输入被拒绝；主动离开后不能靠连接认证恢复成员资格。房间状态携带地图、房主、成员/阵营和真实时间字段，客户端不会把准备期当作正在封帧。
- [x] 迁完删除旧Duration及专属配置产物；保留原Gate绑定、SID和Handler/Procedure排水有效断言。更名修改同包协议，不宣称跨版本兼容。
- [x] 本地入口：txgame/gen 两个 export 脚本；server `go test ./services/pvp/... ./services/game/modules ./services/game/handler` 与核心定向race、全包测试编译；txbot相关包回归及Go/TS互通。

实际结果与适用边界见 [F2 本地回归](acceptance/t2-f2-room-20261204.md)。该证据只覆盖 F2 当批内部准入与生命周期；公开加入的当前实现与结果见下方 F3，完整多进程验收已由 F6 另行完成，保留 F2 原构建边界。

### F3 开放列表与当前对局关联

- [x] Game 业务编排位于 `services/game/modules/internal/fightroom`，公开入口沿用 `modules/fightroom.go`；Game/Pvp 共用 `services/internal/fightroom` 的应用 Redis 数据契约。正式装配借用 `main` Redis，Pvp 声明现有 CModRedisStorage。
- [x] List/Join/Current 为正式 Role actor 入口，内部成员操作携带代次；txbot `player.call` 使用生成结构和白名单。
- [x] Redis 真实回归覆盖原子竞争、分页、过期与条件清理；两个独立业务宿主覆盖合并发现、容量准入、结果确认和结束清理。发送后未知结果在编排替身中验证不重投，Current 可查询并确认。
- [x] 目录错误显式返回；摘要 30 秒过期不释放角色资格；清理条件包含 RoomID/代次及成员变更版本。运行期低频重试最终清理；关闭失败保留清理信息，后续 Flush 可继续。
- [x] 核心/真实 Redis/既有正式链路证据分列，完整重新登录与 KCP 恢复由 F6 另行验证，不把跳过当成通过。实际结果见 [F3 证据](acceptance/t2-f3-directory-20261204.md)。

### F4 整局历史与长恢复

- [x] 修改 Pvp room frame/recovery/executor 和 txbot battle session/frames/recovery，按上述历史契约替换256帧覆盖策略；更新初始描述与恢复协议产物，复用同一房间历史。
- [x] 验收：封帧超过256后仍能取首帧；最大终局帧不越界；准备期不封帧；复制所有权、每批上限、结束无整局复制；旧“覆盖后失败”断言迁为整局完整性，保留非法帧/时间轴/代次/取消断言。
- [x] 测试客户端E落后超过256帧且实时推进时，分批消费仍有界、无缺口；新对象E=0重放；旧已接纳未来命令不导致CommandID复用；追帧取消/超时不重投，结束会释放等待。
- [x] 本地入口：server room/battle包、txbot modules/battle和player普通/race；协议互通。优先可控时钟，不以长时间sleep代替确定性状态检查，不做性能压测。

### F5 txbot 操作与双玩家场景

- [x] `modules/player`组合房间列表、加入/开战、当前对局查询与冷恢复；`internal/control`只转换命令，`scenarios/battle`编排同房间双玩家；沿用现有Runtime和Due Client。
- [x] 验收：人工/脚本/场景共用API；两方同RoomID/TimelineID看到同一确认帧与各自载荷；指定同方也可调试；A断连追帧/新登录时B继续；A退出不关闭B；长准备期房主提前开战；一人到期自动开战。
- [x] 旧各自房间、双宿主、SID回放等仍有价值的断言保留或映射，不删除已验证能力；不让“单玩家测试通过”代表双玩家通过。
- [x] 本地入口：txbot control/player/battle/scenarios普通/race与Go/TS互通、txclient构建；完整正式进程运行已由F6另行完成。

F5 实际结果见 [本地回归](acceptance/t2-f5-pair-20261204.md)。新增 `battle-pair`，保留原单玩家 `battle`；Runtime 负责原角色重新登录，场景仅通过 player API 操作。人工/脚本新增 `battle.recover`；Current 不可恢复时明确失败，不创建、加入或自动重投。双玩家使用可控时钟协议脚本和真实客户端核心；房间状态由正式 room 测试独立验证，非多进程联调。地图与阵营由场景参数选择，创建时600秒准备期并允许房主提前开战；整局时长继续来自地图。

### F6 正式有限入口及交付收口

- [x] 扩展现有 `txbot/tests/lobby-local.py` 和 `control-process.py`，使用同一普通源码构建，生成临时安全密钥并隔离本地依赖；保留失败记录、二进制/配置/源码摘要、退出码和资源回收。
- [x] 实跑两种地图、列表加入、指定阵营、手动/到期开战、同房间双玩家、超过256帧的恢复、新客户端登录后当前对局查询与从0追帧、终局和正常排水。
- [x] 保留大厅SID/累计Ack/短断回放与旧连接隔离证据；配置/权限/取消等专项和正式流程分开记录，不将旧E构建当作本批结果。不运行云测或txbench。
- [x] 核对各工程文档、代码/产物、旧名删除与有效断言映射。每次交付展示相关实际代码、简要流程图、实测/未验证边界及各工程中文commit message；提交推送由用户操作。

## 进入条件与交付判定

F1～F6 已完成本地功能接线与正式有限入口验收。F6 复用同一对普通源码二进制，补齐 Game node 四个漏登记路由；发现索引和退出关联按既有低频发布契约做有限只读等待。关闭验收允许准入拒绝先于最终状态，但仍要求最终通知、退出0与注销。实际成功、失败及专项边界见[F6 证据](acceptance/t2-f6-formal-20261204.md)。F 阶段六工程原构建交付、Create 预检失败回收补验及剩余边界见[收口清单](acceptance/t2-f-delivery-20261204.md)。F6 原结果不覆盖收尾代码修改；当前 [T2-G 状态归属与恢复契约](t2-room-ownership-plan.md) 已移除重复白名单并完成 G1～G4，不回填本计划 F1～F6 结果。本轮不自动开始实现或压测，提交由用户操作。F2必须同时迁移名字及调用方，F3必须先闭合成员/当前对局一致性才能宣称重新登录可发现，F4必须完成有界实时交接才能进入长追帧验收，F6才提供完整普通进程证据。若出现runtime/fork缺口、真实战斗快照或容量调度需求，先说明范围，不自动扩展。
