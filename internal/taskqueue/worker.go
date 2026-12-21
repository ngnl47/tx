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
	"github.com/ngnl47/tx/lifecycle"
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
	return p.process(parent, msg, interval, nil)
}

func (p Processor) process(parent context.Context, msg jetstream.Msg, interval time.Duration, handlers *lifecycle.WaitGroupContext) error {
	ctx, cancel := context.WithTimeout(parent, p.Timeout)
	defer cancel()
	var task tasks.Message
	if err := json.Unmarshal(msg.Data(), &task); err != nil {
		return err
	}
	result := make(chan error, 1)
	// 工作登记必须先于 goroutine 启动。回调超时后不再续期或确认，Handler 仍由 Worker 等待。
	run := func(context.Context) { result <- p.Handle(ctx, task) }
	if handlers == nil {
		go run(ctx)
	} else if err := handlers.Go(run); err != nil {
		return err
	}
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
			// 期限和结果可能同时就绪。处理期限已过时，不因选中迟到结果而继续确认。
			if expired := ctx.Err(); expired != nil {
				return expired
			}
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
type Worker struct {
	messages jetstream.MessagesContext
	process  func(*Worker, jetstream.Msg) error
	handlers *lifecycle.WaitGroupContext
	done     chan struct{}
}

// PreparedConsumer 保存已校验的消费计划；准备阶段不订阅、不领取消息。
// 配置来自启动时读取的 ConsumerInfo，运行期配置变更不在本次启动快照内。
type PreparedConsumer struct {
	consumer jetstream.Consumer
	process  func(*Worker, jetstream.Msg) error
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
	interval := max(time.Nanosecond, ackWait/3)
	return &PreparedConsumer{consumer: consumer, process: func(w *Worker, msg jetstream.Msg) error {
		// 启动请求结束不取消已经领取的业务，关闭由 Drain 协调。
		return processor.process(context.Background(), msg, interval, w.handlers)
	}}, nil
}

// Open 只创建本地订阅。Messages 在首次 Next 时才会发出拉取，
// 即使启动回滚也不占用共享 durable 的投递次数。
func (prepared *PreparedConsumer) Open() (*Worker, error) {
	messages, err := prepared.consumer.Messages(jetstream.PullMaxMessages(1))
	if err != nil {
		return nil, err
	}
	return &Worker{messages: messages, process: prepared.process, handlers: lifecycle.NewWaitGroupContext(nil)}, nil
}

// Start 在宿主公布就绪后调用一次。启动和停领由宿主串行协调。
func (w *Worker) Start() {
	w.done = make(chan struct{})
	go w.run()
}

// 每轮只领取一条，处理结束后再继续。超时回调背后的 Handler 仍由 handlers 跟踪。
func (w *Worker) run() {
	defer close(w.done)
	defer w.messages.Stop()
	for {
		msg, err := w.messages.Next()
		if err != nil {
			if !errors.Is(err, jetstream.ErrMsgIteratorClosed) || errors.Is(err, jetstream.ErrConnectionClosed) {
				txlog.Error("task pull failed", "err", err)
			}
			if errors.Is(err, jetstream.ErrNoHeartbeat) {
				continue
			}
			return
		}
		if err := w.process(w, msg); err != nil {
			workstats.TaskProcessErrors.Add(1)
		}
	}
}

// Quiesce 在启动回滚时直接取消尚未拉取的订阅，运行中则继续处理已领取的消息。
func (w *Worker) Quiesce() {
	if w.done == nil {
		w.messages.Stop()
		return
	}
	w.messages.Drain()
}

// WaitQuiesced 先等消费循环退出，再封闭 Handler 登记并等待实际结束。
// 等待超时保留未完成工作，可再次等待。
func (w *Worker) WaitQuiesced(ctx context.Context) error {
	if w.done != nil {
		select {
		case <-w.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return w.handlers.CancelAndWait(ctx)
}

// Drain 停止拉取并等待本地工作结束。失败任务仍由 JetStream 保留。
func (w *Worker) Drain(ctx context.Context) error {
	w.Quiesce()
	return w.WaitQuiesced(ctx)
}
