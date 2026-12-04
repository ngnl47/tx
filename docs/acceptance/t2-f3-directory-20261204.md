# T2-F3 开放房间与当前对局关联

日期：2026-12-04。范围是 F3 本地接线和针对性回归；不包含 F4 整局历史、F5 双玩家完整场景、F6 普通进程验收或压测。未提交推送，tx runtime 与 Due fork 未修改。

## 当前接线

```mermaid
sequenceDiagram
 participant C as txbot 玩家 API
 participant G as Game node / Role actor
 participant D as Redis 业务目录
 participant P as Pvp node / Fightroom 队列
 C->>G: List(MapID, AfterRoomID, Limit)
 G->>D: 读取公开发现快照
 C->>G: Create 或 Join(RoomID, Team)
 G->>D: 条件占位 RoleID + RoomID + 操作代次
 G->>P: 复用 Due 归属，内部 RPC 只发送一次
 P->>P: 队列内创建 / 容量与阵营校验
 P->>D: 条件确认已接纳；明确拒绝则释放 pending
 P-->>C: 经原请求链路返回
 C->>G: 新登录后 Current()，无需 RoomID
 G->>D: 查询 pending / confirmed 关联
 G->>P: Membership 查询原代次，不重投 Join
 G-->>C: none / pending / preparing / fighting / unavailable
 C->>G: Access(RoomID) 领取新凭据
 C->>P: 原有 KCP Connect / Resume
```

- `services/internal/fightroom` 是应用共享 Redis 数据契约；Game 的 `modules/internal/fightroom` 管理角色操作编排，Pvp 发布房间结果和发现索引。没有第二份 RoomID→NID 目录；继续使用 Due Locator/Registry。
- 正式 Game/Pvp 都借用已有 `main` Redis。Pvp 声明 CModRedisStorage 依赖；不新增连接管理器、节点或 YAML 镜像配置。孤立房间单元夹具可以不装配目录，正式 Service 必须装配。
- 一个角色只有一个 pending/confirmed 关联。占位失败、发出 RPC 前的失败与发送后未知结果分开；发送后超时保留关联，Current 查询原宿主。成员查询暂时为空、成员缺席或发现摘要过期均不能释放 pending。确定尚未投递或明确拒绝时条件释放 pending；迟到拒绝不能清除 confirmed。重复加入原房间只查询既有身份，不再次投递 Join，也不换队。
- Pvp 创建/加入任务接纳后取得实际执行结果再确认关联；取消排队任务仍沿用 executor 的执行前取消检查。外部 RPC 等待超时不触发重投。
- Fightroom 保存成员操作代次和成员变更版本。队列外的低频独立快照按版本清理已经离场的 confirmed 关联；旧快照不能删除随后才确认的成员。最终清理晚于房间队列排水，短暂失败由原房间工作协程低频重试；关闭时保留最终清理快照并使失败可见，后续 Flush 可继续完成。
- 公开摘要只有房间状态，没有 Ticket、签名密钥、NID 或连接缓存。摘要存活 30 秒，由房间低频调度更新；角色关联没有自动租约。查询惰性移除过期摘要索引，单页扫描 1～100 项，按 `NextRoomID` 继续，包括摘要过期造成的空页。游标为 0 才结束。
- 发现可短暂陈旧，真正加入仍由房间队列决定。对战中不新增成员，红蓝可指定；准备期同角色的既有代次不会换边，新代次不能覆盖旧资格。
- Redis 故障返回错误，不能伪装为成功空列表。宿主不可达返回 unavailable，不能当作无对局。主机异常后内存玩法恢复及未知操作的人工处置不在本批承诺范围。

## 使用示例

已登录的 txbot 玩家复用 `player.call`，请求使用生成结构：

```json
{"id":"list","op":"player.call","player":"b","command":"FightRoom_List","args":{"mapID":1001,"afterRoomID":0,"limit":20}}
{"id":"join","op":"player.call","player":"b","command":"FightRoom_Join","args":{"roomId":470001,"team":2}}
{"id":"current","op":"player.call","player":"b","command":"FightRoom_Current","args":{}}
```

`team=2` 来自生成的 `EnumPvpTeam_Blue`。Current 返回 RoomID 后，既有 `battle.enter` / `battle.resume` 继续经 Access 领取凭据，再连接 KCP；Current 本身不签发或存储 Ticket。

## 有效断言与实测边界

| 入口 | 本批结果与边界 |
| --- | --- |
| 真实隔离 Redis：`services/internal/fightroom` | 原子占位竞争、RoomID/代次条件清理、较早快照不删后来成员、pending 不因缺席释放、摘要过期与空页游标、后端故障显式失败 |
| 真实 Redis + 两个独立业务宿主：`services/pvp/modules.TestTwoRoomHostsPublishAndClearAssociations` | 两个宿主列表合并、加入确认、陈旧列表不能超员、明确拒绝释放、排水清理不影响另一宿主；不是两个完整进程 |
| Game 编排：`TestJoinCompetitionAndCurrentRecoversUnknownResult` | 同角色并发两房只发出一次准入 RPC；替身模拟已执行但响应丢失，Current 按原代次查询并确认，不重投；不是实际网络丢包或重新登录验收 |
| Room 核心及关闭 | 代次隔离、复制所有权、最终目录失败后可继续清理；保留已有帧、连接宽限及排水断言 |
| 安全整数与重复加入 | Redis 往返保留 `9007199254740991`；重复加入返回原阵营；取消于 Pvp 准入前释放 pending；运行中的临时目录故障可自行收敛 |
| Go/TS/txbot 协议 | 两个正式导出脚本；BON 互通覆盖 List/分页/Join/Current、新嵌套状态；txbot 控制指令复用既有玩家 API |

没有配置 `TX_ETCD_ENDPOINT` 的既有正式 Actor/KCP 专项跳过，不计通过。新登录→Current→Access→KCP 的完整进程证据留给 F6；F3 只验证构成该流程的关联查询、生成接口与现有接入核心。

## 本地实际结果

所有命令在对应工程运行；Go 为本机 1.27.0，GOCACHE 使用临时目录。Redis 使用本机独立 `redis:8.8` 容器，端口 `127.0.0.1:19383`，各测试随机应用前缀并精确清理，不使用共享云实例。完成后移除容器。

| 命令/检查 | 实际结果 |
| --- | --- |
| txgame/gen `./export-txgame.sh`、`./export-txbot.sh` | 两个出口均成功；未修改生成器实现 |
| server `go test ./services/pvp/... ./services/game/modules/... ./services/game/handler ./services/internal/fightroom ./tests -count=1` | 通过；设置 TXGAME_ROOM_REDIS_URI，真实目录及两个业务宿主用例实际执行；未设置 etcd 的专项跳过 |
| server `go test -race ./services/internal/fightroom ./services/game/modules ./services/pvp/modules ./services/pvp/modules/internal/room ./services/pvp/modules/internal/battle -count=1` | 五个包通过，包含真实 Redis 接线 |
| server `go test ./... -run '^$'` | 全包测试编译通过，不表示全包功能实跑 |
| txbot `go test ./internal/control ./modules/player ./scenarios/battle ./tests -count=1` | 通过；最终另跑 tests 确认新内部命令不导出到客户端 |
| txbot `go test -race ./internal/control ./modules/player ./scenarios/battle -count=1`；全包 `-run '^$'` | 三包 race 与全包编译通过 |
| txclient `tsx ../txbot/tests/protocol-cross.ts` | Go↔TS BON 互通及全命令映射通过 |
| txclient `npm test`、`npm run build` | 110 通过，1 项 BON 基线测量主动跳过；构建通过 |
| 后置审查 | 发现五项边界问题，均以先失败后通过的反例修复；随后上述核心普通/race 回归通过 |

五项修正：重复加入原房间保留阵营；安全整数原文传输；运行期间重试已排水房间的最终清理；Pvp 已开始但尚未提交任务的取消清理；明确拒绝后允许直接发起下一次加入。没有新增兼容层、通用调度器或 Due fork 改动。

## 适用源码

摘要按本轮相对基线变化的 `.go/.ts/.json` 文件，排序后以 `路径 + NUL + 内容 + NUL` 计算 SHA-256。HEAD 只是定位原提交，**不代表本轮已提交**；文档和未变文件不计入这个增量摘要。

| 工程 | 源码位置 | 增量 SHA-256 |
| --- | --- | --- |
| txgame | `8f9e1ec` + 本轮未提交增量 | `c05b11ba65bd23081ccbad7d5d196b026d03dae7cb5c89e6347eab0f42cd100f` |
| txbot | `2968b1d` + 本轮未提交增量 | `873cd489f257a0d541b6f304600b476650e107ed36ae012757edb7417c7c1328` |
| txclient | `942ea48` + 本轮未提交增量 | `52d4a75b79350bbd8a63e09491f28e97e1f10dd41073aefeb3172907c1fdc13e` |
