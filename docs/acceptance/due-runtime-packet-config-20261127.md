# N2 包大小配置归属收敛

日期：2026-11-27。本批不修改 Due fork、不进入 N3、不压测、不提交。

## 当前配置

```yaml
runtime:
  packet:
    bufferBytes: 1048576
```

表示进程级 Due 正文上限，不含数据帧头。所有同进程 Gate node、Game node、Pvp node 共用，不属于 Gate 专属能力；独立进程通过各自部署配置设置，不在运行中热更新。SID 回放包装与累计邮箱容量边界保持不变。

DueCluster 从 Runtime.Packet 取值；debug/test/release 使用 runtime.yml，验收模板使用内嵌 runtime.packet。正式 YAML 使用 KnownFields 严格解码，不提供其他配置路径别名。

## 验证

- 修改前，TestLoadPacketBodyLimit 在新路径加载失败，TestLoadRejectsTopLevelPacket 发现旧路径仍被接受；两项按预期失败后修改实现。
- internal/config 全包通过（0.113 秒），覆盖非默认正文上限 4096 到 DueCluster 的传递及旧顶层拒绝。
- cmd/server 全包通过（0.035 秒），配置加载与启动参数回归无变化。
- cmd/internal/clusterkit 全包通过（2.823 秒）。首次运行端口占用测试被沙箱限制，允许 localhost 监听后重跑通过。渲染配置的各变体另增加正文值断言并定向复验。
- 本轮按 ponytail-review 自查读取路径、配置包含关系、严格解码与文档，无新增运行时或兼容层。未重复 WS/SID 和性能测试，配置归属变化没有修改其实现。

本页仅记录 2026-11-27 的配置专项；N3 结果见[分类总表](../../../txgame/docs/acceptance/n3-entry-map.md)。
