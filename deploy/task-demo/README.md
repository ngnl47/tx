# 本地可靠任务依赖

这里只维护独立 Compose 依赖和通用 JetStream 资源命令，不读取或构建示例工程。应用配置准备、真实任务投递与业务断言见 [txgame 入口](https://github.com/ngnl47/txgame/blob/master/server/examples/task-demo/README.md)。

## 1. 启动依赖并预创建资源

```sh
docker compose -f deploy/task-demo/compose.yml up -d --wait --wait-timeout 90
go run ./cmd/task-resources
```

健康检查失败或端口冲突必须先处理，不跳过。端口固定为 NATS 14222、监控 18222、Redis 16379、Mongo 17017、etcd 12379，全部只绑定本机。不要用这套无认证演示配置暴露公网。

`tasks.json` 为 Game 演示定义三条文件流和两个 pull durable。先创建全部源流、死信流、耗尽通知流，再创建恢复消费者和任务消费者。任务最多投递 5 次，重试等待序列为 30s/1m/5m/15m/30m；恢复消费者无限重试。`workers` 是 demo durable 名称，与部署说明中的命名示例可以不同。

资源命令直接使用已有 NATS Go SDK，不依赖额外 NATS CLI。相同配置可重复执行；已有配置不同则报错，不调用 Update，不自动删除或回滚已创建资源。修正输入后可以重新执行。它是独立部署命令，不由 应用服务 启动调用，不是生产业务 API。

## 6. 日志与清理

失败时先保留现场，以下只读命令在 tx 根目录执行：

```sh
docker compose -f deploy/task-demo/compose.yml ps
docker compose -f deploy/task-demo/compose.yml logs --no-color > /tmp/tx-task-demo.log
```

停止依赖但保留数据：

```sh
docker compose -f deploy/task-demo/compose.yml stop
```

确认本次 demo 数据可以丢弃后，再清理该专用项目（不要在业务服务仍运行时执行）：

```sh
docker compose -f deploy/task-demo/compose.yml down --volumes
```

测试不跨工程统一清理：命令重投用例成功后校验 owner 再清理自身范围；GD 用例保留数据供检查。统一的 Compose 生命周期避免散落临时容器管理代码，成功后可整体回收此专用环境；失败不自动销毁。此前其他名称的测试容器和共享服务不属于本项目。
