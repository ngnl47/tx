# Due 基座改造交付基线（2026-11-28）

N2/N3 已收口，用户提交依赖升级与验收文档后记录本基线。本次只核对提交、源码输入摘要及包摘要，没有重新测试、构建或压测。记录前四个工程工作区均干净；以下提交不包含随后新增的本基线文档和下一阶段评审计划。

## 四个工程

| 工程 | 分支 | 已提交 HEAD |
|---|---|---|
| due-for-tx | `feature/tx-integration` | `a55dceb08c5be921b43f598bfcd02172e8217da8` |
| tx | `feature/backend-adoption` | `8e0d2ca38a539f4a831ff5ad54dd99ed5088eee7` |
| txgen | `feature/backend-adoption` | `dc3d98db2075d9815d87823dca9c390bda80048d` |
| txgame | `feature/backend-adoption` | `e99331130d0f9c2270c18425004163e2828362ee` |

Due 官方 v2.6.8 基线为 `75fb214d63bee63cde8e6363124c6fae2f32d37f`；main 保留官方版本，运行依赖使用 `feature/tx-integration`，不得用官方 main 替代集成分支。

## 同包与源码对应

- 普通归档：`txgame/dist/due-v268-20261128-192529/program.tar.gz`，test/beijing，diagnostics=false。
- 归档 SHA256：`f7193ea25a83beedffe42dc6e5755583ce18898530aa2677706a8657e2559453`；本次重新计算与记录一致。
- 二进制 SHA256：`7007cd9f18e582704222c8432b5895ddf3459a93e474023b752c6d5a7d554143`，来自已归档构建身份和两轮进程取证。
- 包在应用提交前构建。本次逐文件核对四个工程与原源码清单：全部已记录输入摘要一致；文档不在该源码摘要范围。不是在新提交上重新打包的结果。
- 辅助客户端 txclient 提交：`1e1e47bfbc8a07fcbd611c600d383e3074b18f6b`；实际客户端输入摘要以两轮 evidence.json 为准，不计入上述四个工程。
- 二进制归档仍是本机忽略产物，不承诺从 Git 克隆即可取到，不作为远端已发布版本。

## 验收索引与适用边界

| 证据 | 结果与适用范围 |
|---|---|
| [v2.6.8 两项普通包补验](../../../txgame/docs/acceptance/due-v268-package-20261128.md) | 拆分 18.25 秒、合启受管数据 618.83 秒均通过；保留 600 秒 Fusion 延迟，两角色 Mongo 读回；19 条退出均为 0 |
| [机器汇总](../../../txgame/docs/acceptance/due-v268-package-20261128.json) | 原始结果及 SHA256 索引 |
| [构建源码身份](../../../txgame/docs/acceptance/evidence/due-v268-20261128/source-identity.json) | 构建时各工程 HEAD 与实际输入文件摘要；不能只用当时未提交工作区的 HEAD 表示构建 |
| [v2.6.8 升级专项](../due-fork-retention.md) | Due、tx、txgen、txgame 的针对性普通/race 结果；独立测试构建，不冒充普通包注入 |
| [N3 分类总表](../../../txgame/docs/acceptance/n3-entry-map.md) | 原九项、独立专项、继承 N2 按各自适用构建记录；不是 v2.6.8 全量复验 |

保留 SID 邮箱、累计 Ack、短断回放。未证明新架构的生产容量、长期稳定性、云部署或 KCP 直连。下一阶段见 [客户端协议与 txbot 分批评审](../client-protocol-txbot-plan.md)。
