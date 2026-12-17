// Package taskqueue 将 JetStream 任务交给应用处理函数，负责续期、确认和消费排水。
package taskqueue

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/ngnl47/tx/internal/workstats"
	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/modules/tasks"
)

// Processor 复用已建立的流与业务处理入口，不负责部署资源或业务补偿。
type Processor struct {
	Handle     tasks.Handler
	JetStream  jetstream.JetStream
	DeadLetter string
	Timeout    time.Duration
}

// Process 在调用期间续期；失败不确认，业务永久拒绝先转存死信再确认。
// interval 来自消费者 AckWait；续期不能提供幂等或故障下的唯一执行保证。
func (p Processor) Process(parent context.Context, msg jetstream.Msg, interval time.Duration) error {
	ctx, cancel := context.WithTimeout(parent, p.Timeout)
	defer cancel()
	var task tasks.Message
	if err := json.Unmarshal(msg.Data(), &task); err != nil {
		return err
	}
	result := make(chan error, 1)
	go func() {
		err := p.Handle(ctx, task)
		result <- err
	}()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := msg.InProgress(); err != nil {
				workstats.TaskRenewalErrors.Add(1)
			}
		case err := <-result:
			if err != nil {
				if !errors.Is(err, tasks.ErrRejected) {
					return err
				}
				dead := &nats.Msg{Subject: p.DeadLetter, Data: msg.Data(), Header: nats.Header{}}
				dead.Header.Set("Task-Failure", tasks.ErrRejected.Error())
				dead.Header.Set("Task-Source", msg.Subject())
				if _, err = p.JetStream.PublishMsg(ctx, dead); err != nil {
					return err
				}
			}
			return msg.DoubleAck(ctx)
		}
	}
}

// Worker 不持有连接关闭权限。消费排水完成后，宿主再关闭 Actor 和连接。
type Worker struct{ consumption jetstream.ConsumeContext }

// PreparedConsumer 保存已校验的消费计划；准备阶段不订阅、不领取消息。
// 配置来自启动时读取的 ConsumerInfo，运行期配置变更不在本次启动快照内。
type PreparedConsumer struct {
	consumer jetstream.Consumer
	process  func(jetstream.Msg) error
}

// Prepare 校验普通任务策略并计算续期周期，不重复向 JetStream 查询配置。
func Prepare(consumer jetstream.Consumer, info *jetstream.ConsumerInfo, processor Processor) (*PreparedConsumer, error) {
	if processor.Timeout <= 0 {
		return nil, errors.New("taskqueue: timeout must be positive")
	}
	ackWait := info.Config.AckWait
	if len(info.Config.BackOff) != 0 {
		ackWait = info.Config.BackOff[0]
	}
	if info.Config.Durable == "" || info.Config.AckPolicy != jetstream.AckExplicitPolicy || ackWait <= 0 {
		return nil, errors.New("taskqueue: durable consumer, explicit ack and positive ack wait required")
	}
	return &PreparedConsumer{consumer: consumer, process: func(msg jetstream.Msg) error {
		// 启动请求结束不取消已经领取的业务，关闭由 Drain 协调。
		return processor.Process(context.Background(), msg, max(time.Nanosecond, ackWait/3))
	}}, nil
}

// Start 在业务准入开放后开始领取任务，不再执行静态校验或查询 ConsumerInfo。
// 每个 Worker 同步处理一条任务，SDK 不额外预取批量业务。
func (prepared *PreparedConsumer) Start() (*Worker, error) {
	return consume(prepared.consumer, prepared.process)
}

func consume(consumer jetstream.Consumer, process func(jetstream.Msg) error) (*Worker, error) {
	consumption, err := consumer.Consume(func(msg jetstream.Msg) {
		if err := process(msg); err != nil {
			workstats.TaskProcessErrors.Add(1)
		}
	}, jetstream.PullMaxMessages(1), jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
		// SDK 也在停止消费者前报告拉取错误，保留具体原因。
		txlog.Error("task pull failed", "err", err)
	}))
	if err != nil {
		return nil, err
	}
	return &Worker{consumption: consumption}, nil
}

// Drain 停止拉取并等待回调结束；等待超时保留资源，可以再次等待。
// 成功只表示回调已结束，失败任务仍由 JetStream 保留，不代表每条业务都成功。
func (w *Worker) Drain(ctx context.Context) error {
	w.consumption.Drain()
	select {
	case <-w.consumption.Closed():
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
