# BON B0 基线（2026-11-29）

本批只新增测试与测量入口，未修改生产编码器、生成器或协议。B1 尚未开始；未运行集群或压力验收。

## 适用源码与环境

四工程均为 feature/bon-optimization：tx c8c16a6、txgen 0685ede、txgame e993311、txclient 1e1e47b，加本批测试及文档工作区。Due 为 a55dceb（v2.6.8 集成分支），工作区干净；Go module 继续使用相邻 tx / due-for-tx 的 replace。

macOS darwin/amd64，Intel i9-9880H 2.30GHz；Go 1.27.0，Node v26.0.0。Go 默认报告 -16；未固定 CPU 频率，耗时仅是本机基线，不推导集群吞吐或 P99。

本机缺 git-lfs；本批所需测试、协议源文件没有 LFS 指针，不依赖 LFS 资产。txgen/tools/protobuf 中旧本地工具未使用、未删除、不纳入本批提交。

## 样本与验证边界

Go 与 TS 独立声明六组代表性形状：PVP 单 roomId；Bag1/100 数字键 map 与嵌套道具；Rank1/100 列表与重复名称；Edge 包含零值、JS 最大安全整数、bytes、nil、空数组与重复中文。它们不是完整业务 GD 或生成协议，业务生成接线沿用生成器既有测试，正式包验证留在 B5。

Go 编码→TS 解码与 TS 编码→Go 解码均比较完整语义；map 不要求字节顺序一致。非法长度、深度、整数范围等复用既有 Go/TS 测试。首次交叉用例因 Buffer 子类与 Uint8Array 预期不同失败；夹具改用客户端的 Uint8Array 输入后通过，未改变生产解码器。

## Go 微基准

每项 200 ms，连续 3 轮；Decode 包含新目标分配及 reflect.New，不能解释为纯解析时间。正文大小不含 Due 帧、SID 信封和网络开销。

| 样本/操作 | 正文 B | ns/op 范围 | B/op 范围 | allocs/op |
|---|---:|---:|---:|---:|
| PVP/Encode | 19 | 459.1–482.1 | 536–536 | 4 |
| PVP/Decode | 19 | 794.4–818.4 | 632–632 | 7 |
| Bag1/Encode | 79 | 1322–1329 | 624–624 | 7 |
| Bag1/Decode | 79 | 3437–3497 | 2008–2008 | 30 |
| Bag100/Encode | 2653 | 54848–55265 | 21320–21320 | 219 |
| Bag100/Decode | 2653 | 119137–120004 | 54368–54371 | 1027 |
| Rank1/Encode | 119 | 1407–1440 | 640–640 | 4 |
| Rank1/Decode | 119 | 3709–3789 | 1752–1752 | 37 |
| Rank100/Encode | 3584 | 36337–37825 | 16640–16640 | 10 |
| Rank100/Decode | 3584 | 111435–112137 | 51936–51936 | 1027 |
| Edge/Encode | 93 | 1834–2016 | 1064–1064 | 7 |
| Edge/Decode | 93 | 2448–2459 | 1032–1032 | 28 |

源文件身份见 [SHA256](evidence/bon-baseline-20261129/source-sha256.txt)。TS 测量后只整理了测试文件排版，全量测试使用最终文件。

原始结果：[Go](evidence/bon-baseline-20261129/go-benchmark.txt)、[TS](evidence/bon-baseline-20261129/ts-benchmark.txt)。Go 测试包初始化输出缺少 ./etc 的配置警告，命令返回成功；不为微基准修改正式装配。

TS 每项预热 1000 次、测量 10000 次。记录正文大小、ns/op 与 heapUsed 差；堆差受 GC 影响可为负，**不是 B/op 或 allocs/op**。此轮没有 TS 分配归因，不能以堆差证明优化收益，也不横比 Go 与 TS 耗时。

## 复现入口与结果

```sh
# tx
 go test ./tests -run '^TestBON' -count=1
 go test ./tests -run '^$' -bench '^BenchmarkBONBaseline$' -benchmem -benchtime=200ms -count=3
# txgen
 go test ./tests -run '^TestGenerateTypeScript' -count=1
# txclient（与 tx 相邻，使用本机 Go；交换文件自动清理）
 node --import tsx --test tests/bon-baseline.test.ts tests/codec.test.ts
 TX_BON_BENCH=1 node --import tsx --test --test-name-pattern='BON TS 编解码基线测量' tests/bon-baseline.test.ts
 npm test
 npm run build
```

Go BON、TS 生成测试、跨语言与 codec 定向测试通过（13 通过，1 个可选测量跳过）；单独 TS 测量通过。Go 单独运行时跨语言入口明确跳过，由 TS 入口真正执行两个方向。客户端 `npm test`：172 项，171 通过、1 个可选测量跳过、0 失败；`npm run build`（vue-tsc + Vite）成功。

## 下一步

B0 证明现有独立双端语义可复核，并提供后续同输入比较基线。100 项列表/Map 解码存在较多分配，但尚未进行归因，不能宣称已找到性能瓶颈。B1 先验证输出字节所有权，再评估 writer 结果复制、bytes 和 map 迭代；B2 直接解码仍须单独评审。SID、Ack、Procedure、持久化与 Due fork 均不改变。

交付前按 ponytail-review 检查测试、双端编码入口和文档：未发现阻塞项。未验证正式包、race 或集群性能；本批不改变生产逻辑。
