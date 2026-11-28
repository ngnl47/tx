# N2 原生 WS 解析与统一正文上限

日期：2026-11-27。本批不扩大 fork、不进入 N3、不压测、不提交。

## 当前契约与修改

唯一服务端 YAML 配置为 `packet.bufferBytes`，默认示例值 1048576，沿用 Due 正文上限语义。AppConfig 将值传入 DueCluster，CModCluster 打开时在任何 Gate/Node 启动前固定进程 Packer；不热更新，Route/Seq 各 4 字节。普通数据帧完整大小为正文加 13 字节。删除 Gate 的 maxFrameBytes 配置、字段与校验，以及 wire 中固定 8 MiB 的值，不保留兼容别名。

Due WS 删除 WithServerBinaryMessages、binaryMessageLimit 与 readServerFrame，直接使用原生 packet.Read；长度头超过上限时不等待正文、不按该超限长度分配正文缓冲。文本消息忽略，一条 WS 消息只分派首个 Due 帧，尾随字节不再次投递。玩家客户端始终每消息发送一个完整数据帧。

Gate 显式设置 TickHeartbeat 和间隔 0，不发主动心跳或响应式心跳；不把 Due 心跳当作登录、Ack 或 SID 续期。登录仍是控制 Route，未转换为 Due 握手协议。Origin、账号验票、SID 恢复与旧 CID 隔离不变。

SID 回放正文为 8 字节序号加原业务完整帧。入邮箱前使用同一个正文上限检查，避免缓存无法封装的数据；没有恢复独立 Gate 大小政策。单 SID 1024 条／1 MiB 累计邮箱容量、实例预算与淘汰独立保留；单包符合上限不保证邮箱一定还有容量。

客户端传输选项统一为 bufferBytes，正文校验不包含帧头，回放内外帧分别校验。同步 UI、CLI、测试、配置模板和工具中的内嵌客户端，不改 txgen 或业务协议。

## 验证

- 新增 wire TestNativeBodyLimit：初次因 Configure 尚不接收参数编译失败；实现后验证正文恰好 128 字节成功、129 字节发送拒绝，以及只发送超限长度头即返回 ErrMessageTooLarge。
- TestLoadPacketBodyLimit：非默认 YAML 值 4096 传到 DueCluster.BufferBytes，避免只凭夹具固定 1 MiB 证明配置接通。
- Due WS TestNativePacketAdmission 替代扩展专属用例：原生帧恰好上限、压缩传输、超限长度头、文本、心跳与尾随字节。与原生队满等待及关闭回滚定向 race 合跑通过（1.091 秒）。
- txgame internal/wire、internal/config、services/gate 定向模块 race 全部通过，Gate 完整测试 14.342 秒，保留 SID 登录、回放、旧 CID、频道和容量断言。
- 本机 etcd/Redis 下 PVP 生命周期及 duegame 原生调用定向 race 通过，分别为 2.299 秒和 6.568 秒；未跳过。
- txclient 167 项测试全部通过，无跳过；vue-tsc 类型检查通过。新增正文恰好上限、加一拒绝和回放包装计入正文的断言。
- Due WS go vet 通过；应用全包仅做测试编译，不等于全包执行或 N3 同包验收。

测试初始编译暴露扩展删除后的两个无用 import，已随原生 WS 用例迁移消除；客户端测试运行器首次被沙箱阻止建立本地 IPC，允许本地 IPC 后正常执行。没有调整功能断言规避失败。

独立只读复核确认配置装配、原生读取、SID 包装和心跳策略衔接；建议的非默认配置传递断言已补齐。历史未提交工作区保留，未整文件回退。后续核对 N2 当前保留项，N3 仍需单独授权。
