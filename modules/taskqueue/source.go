package taskqueue

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/ngnl47/tx/cmod"
	queue "github.com/ngnl47/tx/internal/taskqueue"
	"github.com/ngnl47/tx/modules/tasks"
)

// stream 独占连接。即使 Start 中途失败，宿主也会调用 Stop。部署侧资源不随实例删除。
type stream struct {
	options StreamOptions
	conn    *nats.Conn
	view    source
}

func newStream(o StreamOptions) (*stream, error) { return &stream{options: o}, nil }
func (s *stream) source() source                 { return s.view }
func (s *stream) Validate() error {
	c := s.options
	if c.URL == "" || c.Stream == "" || c.Subject == "" {
		return errors.New("tasks: URL, stream and subject required")
	}
	return nil
}

// source 供同一实例内的发布和消费借用，不交付连接的关闭权。
type source struct {
	js                  jetstream.JetStream
	stream              jetstream.Stream
	streamName, subject string
}

func (s *stream) Start(ctx cmod.Context) error {
	config := s.options
	conn, err := nats.Connect(config.URL)
	if err != nil {
		return err
	}
	s.conn = conn
	s.view.js, err = jetstream.New(conn)
	if err != nil {
		return err
	}

	stream, err := s.view.js.Stream(ctx, config.Stream)
	if err != nil {
		return err
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return err
	}
	if info.Config.Storage != jetstream.FileStorage || info.Config.Retention != jetstream.WorkQueuePolicy {
		return errors.New("tasks: file-backed work queue stream required")
	}

	s.view.stream, s.view.streamName, s.view.subject = stream, config.Stream, config.Subject
	return nil
}

func (s *stream) Stop(context.Context) error {
	if s.conn != nil {
		s.conn.Close()
	}
	return nil
}

func (s source) Publish(ctx context.Context, message tasks.Message) error {
	data, err := json.Marshal(message)
	if err != nil {
		return err
	}
	_, err = s.js.Publish(ctx, s.subject, data, jetstream.WithExpectStream(s.streamName))
	return err
}

// consumer 只借用任务流，主消费和耗尽补漏共用输入阶段。
type consumer struct {
	CMods struct{ Source source }

	durable, recoveryStream, recoveryDurable string
	processor                                queue.Processor

	primary, recovery      *queue.PreparedConsumer
	worker, recoveryWorker *queue.Worker
}

// 只转换已选消费者的参数。普通消费和补漏共用同一份运行期时长。
func newConsumer(o ConsumerOptions) (*consumer, error) {
	timeout, err := time.ParseDuration(strings.TrimSpace(o.Timeout))
	if err != nil || timeout <= 0 {
		return nil, errors.New("tasks: timeout 需要正时长，例如 30s")
	}
	if o.Consumer == "" || o.DeadLetter == "" || o.Handle == nil {
		return nil, errors.New("tasks: 需提供消费 durable、死信主题和处理器")
	}
	return &consumer{
		durable: o.Consumer, recoveryStream: o.RecoveryStream, recoveryDurable: o.RecoveryConsumer,
		processor: queue.Processor{Handle: o.Handle, DeadLetter: o.DeadLetter, Timeout: timeout},
	}, nil
}

// Start 只核验已有资源并准备消费者，宿主提交启动后由 StartInput 开始拉取。
func (r *consumer) Start(ctx cmod.Context) error {
	source := r.CMods.Source
	stream := source.stream
	consumer, err := stream.Consumer(ctx, r.durable)
	if err != nil {
		return err
	}
	// 按主题定位，避免转存时误发到非持久流。
	deadName, err := source.js.StreamNameBySubject(ctx, r.processor.DeadLetter)
	if err != nil {
		return err
	}
	if deadName == source.streamName {
		return errors.New("tasks: dead letter stream must differ from source")
	}
	dead, err := source.js.Stream(ctx, deadName)
	if err != nil {
		return err
	}
	deadInfo, err := dead.Info(ctx)
	if err != nil {
		return err
	}
	if deadInfo.Config.Storage != jetstream.FileStorage || deadInfo.Config.Retention != jetstream.LimitsPolicy {
		return errors.New("tasks: file-backed limits retention dead letter stream required")
	}
	infoConsumer, err := consumer.Info(ctx)
	if err != nil {
		return err
	}
	r.processor.JetStream = source.js
	r.primary, err = queue.Prepare(consumer, infoConsumer, r.processor)
	if err != nil {
		return err
	}
	if r.recoveryStream == "" && r.recoveryDurable == "" && infoConsumer.Config.MaxDeliver <= 0 {
		return nil
	}
	if r.recoveryStream == "" || r.recoveryDurable == "" {
		return errors.New("tasks: finite max deliver requires recovery stream and consumer")
	}
	events, err := source.js.Stream(ctx, r.recoveryStream)
	if err != nil {
		return err
	}
	eventInfo, err := events.Info(ctx)
	if err != nil {
		return err
	}
	eventSubject := queue.MaxDeliverySubject(source.streamName, r.durable)
	if eventInfo.Config.Storage != jetstream.FileStorage || eventInfo.Config.Retention != jetstream.WorkQueuePolicy || len(eventInfo.Config.Subjects) != 1 || eventInfo.Config.Subjects[0] != eventSubject {
		return errors.New("tasks: dedicated file work queue for max delivery advisories required")
	}
	recoveryConsumer, err := events.Consumer(ctx, r.recoveryDurable)
	if err != nil {
		return err
	}
	recoveryInfo, err := recoveryConsumer.Info(ctx)
	if err != nil {
		return err
	}
	r.recovery, err = queue.PrepareRecovery(recoveryConsumer, recoveryInfo, queue.Recovery{
		JetStream: source.js, Source: stream, Consumer: consumer, DeadLetter: r.processor.DeadLetter,
	}, r.processor.Timeout)
	return err
}

// OpenInput 只打开订阅。普通消费打开失败时，已打开的补漏订阅仍交给 Quiesce 回收。
func (r *consumer) OpenInput(ctx context.Context) error {
	var err error
	if r.recovery != nil {
		r.recoveryWorker, err = r.recovery.Open()
		if err != nil {
			return err
		}
	}
	if err = context.Cause(ctx); err != nil {
		return err
	}
	r.worker, err = r.primary.Open()
	return err
}

// StartInput 在宿主公布就绪后才启用补漏与消费。
func (r *consumer) StartInput() {
	if r.recoveryWorker != nil {
		r.recoveryWorker.Start()
	}
	r.worker.Start()
}

func (r *consumer) Quiesce(context.Context) error {
	if r.worker != nil {
		r.worker.Quiesce()
	}
	if r.recoveryWorker != nil {
		r.recoveryWorker.Quiesce()
	}
	return nil
}

func (r *consumer) WaitQuiesced(ctx context.Context) error {
	if r.worker != nil {
		if err := r.worker.WaitQuiesced(ctx); err != nil {
			return err
		}
	}
	if r.recoveryWorker != nil {
		return r.recoveryWorker.WaitQuiesced(ctx)
	}
	return nil
}
