# due etcd 成员发现契约验证

原独立模块基于 Due v2.6.8（75fb214d）。[回归用例](../../internal/cluster/registry/registry_test.go)已进入 tx 主模块，旧模块已移除。复跑时仅启动一个临时 etcd。注册端、观察端通过独立 TCP 连接访问它。测试按客户端断开现有连接并禁止重拨，其他客户端仍可提交或读回数据。

## 如何复跑

本地记录使用 Go 1.27.0、etcd 服务端 v3.5.15、客户端 v3.7.1。压缩影响整个 etcd 实例的历史，环境变量只指向为本次测试创建的专用实例。示例命令在本目录执行。

```sh
docker run --rm -d --name tx-due-registry-test -p 127.0.0.1::2379 \
  quay.io/coreos/etcd:v3.5.15 etcd --data-dir=/tmp/contract-etcd \
  --listen-client-urls=http://0.0.0.0:2379 --advertise-client-urls=http://127.0.0.1:2379
export TX_DUE_REGISTRY_DEDICATED_ETCD="$(docker port tx-due-registry-test 2379/tcp)"
go test -mod=readonly -count=1 -timeout=90s -v ../../internal/cluster/registry
docker stop tx-due-registry-test
```

## 2026-11-14 原版基线

观察端先消费一次 C 的状态变更，确认增量 Watch 已工作，再断开其 TCP。断线期间 A 注销、B 以 running 上线、C 从 running 更新为 draining。写入端通过原始 etcd Range 读回准确名单，然后才允许观察端重拨。用同一个 Watcher 的第一个 Next 返回值作断言；接着将 B 改为 draining，验证仍能收到后续更新。

| 场景 | 首轮加三次复验 |
| --- | --- |
| 断线期间保留历史 | 4/4 首份名单均只有 B running、C draining。观察方恢复期间成功的 Range 都为 0。 |
| 断线期间压缩到最后一次变更的 revision | 4/4 首份名单相同。四轮均出现 Watch 历史已压缩，观察方各完成一次 Range；恢复后继续收到 B 的更新。 |
| 注销方断网，调用期限 500 ms，Registry 兜底超时为 1 s | 4/4 删除和撤租均超时，Deregister 约 1.50 s 后返回 nil。另一个客户端立即读到 A 仍为 running。用例按目标契约断言应返回错误，原版持续失败。 |

本结果覆盖三个变更在恢复前均已提交的短历史及强制快照恢复。普通续传可以消费历史事件；单次 Next 在任意长度历史中均能跳过所有中间状态，这一保证未得到验证。注销后的独立读回发生在租约 TTL 到期前。

## fork 注销回归

同一批用例切换到 fork 后在独占 etcd 上连续运行三轮。单独对注销用例运行了一轮 race。

| 注入条件 | 调用结果与独立读回 |
| --- | --- |
| 阻断 DeleteRange，允许 LeaseRevoke | 注销成功，成员键已移除。 |
| 允许 DeleteRange，阻断 LeaseRevoke | 注销成功，成员键已移除。 |
| 注销方 TCP 断开，两个操作均未确认 | 三次均在约 501 ms 返回可匹配的 DeadlineExceeded，错误包含删除与撤租两项。独立读回仍有 A。恢复注册方网络后，旧键随 5 秒租约自然到期；同一 Registry 可以重新登记 A 并正常注销。 |
| 观察方 TCP 断开，分别保留或压缩历史 | 两个 Watch 用例各三轮通过，首份名单和后续状态更新与原版基线一致。 |

显式注销停止续租、等待续租协程退出并关闭租约客户端。兜底撤租的超时取 Registry 配置与调用方剩余期限的较短者。注销失败后本地登记仍释放，成员键可能保留到租约自然到期。对没有本地登记的实例重复调用 Deregister 沿用原有空操作，远端成员状态以目录为准。
