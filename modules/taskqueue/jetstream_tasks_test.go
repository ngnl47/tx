package taskqueue_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/ngnl47/tx/cmod"
	queue "github.com/ngnl47/tx/internal/taskqueue"
	"github.com/ngnl47/tx/modules/taskqueue"
	"github.com/ngnl47/tx/modules/tasks"
	txprotocol "github.com/ngnl47/tx/protocol"
	txruntime "github.com/ngnl47/tx/runtime"
	"github.com/ngnl47/tx/server"
)

// 发布实例只声明发布能力。处理实例同时声明发布，便于从公开接口检查两份资源的独立收尾。
type trialService struct {
	CMods    struct{ Publisher tasks.Publisher }
	provider txruntime.Provider
}

func (s *trialService) Init(ctx context.Context) error {
	s.provider = server.ServiceContext(ctx).Runtime()
	return nil
}

func (s *trialService) registration(name string, stream taskqueue.StreamOptions, extra ...cmod.Requirement) server.ServiceRegistration {
	return server.ServiceRegistration{
		Spec: server.ServiceSpec{
			Name: name, Defaults: []cmod.Requirement{stream},
			Requires: append([]cmod.Requirement{cmod.Require("task-publisher")}, extra...),
		},
		Instance: s,
	}
}

func trialServer(t *testing.T, services ...server.ServiceRegistration) *server.Server {
	t.Helper()
	project := server.Project{CMods: taskqueue.Catalog()}
	app, err := project.New(server.Config{AppID: "txgame"}).Services(services...).Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := app.Stop(ctx); err != nil {
			t.Error(err)
		}
	})
	return app
}

func executeTrialTask(ctx context.Context, handle tasks.Handler, msg jetstream.Msg) error {
	return (queue.Processor{Handle: handle, Timeout: 10 * time.Second}).Process(ctx, msg, 400*time.Millisecond)
}

// 子进程领取后直接退出，不执行业务、不 ACK；同一 durable 应允许替代进程续领。
func TestJetStreamConsumerProcess(t *testing.T) {
	stream := os.Getenv("TX_JS_CHILD_STREAM")
	if stream == "" {
		t.Skip("仅由闭环测试启动")
	}
	nc, err := nats.Connect(os.Getenv("TX_ACTORTRIAL_NATS_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := js.Consumer(t.Context(), stream, "worker")
	if err != nil {
		t.Fatal(err)
	}
	msg, err := consumer.Next(jetstream.FetchMaxWait(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	meta, err := msg.Metadata()
	if err != nil || meta.NumDelivered != 1 {
		t.Fatalf("首次领取: %+v %v", meta, err)
	}
}

// 仅清理本轮创建且归属未变化的流，失败时保留现场。
func trialStream(t *testing.T, ctx context.Context, js jetstream.JetStream, owner, name, subject string, retention jetstream.RetentionPolicy) jetstream.Stream {
	t.Helper()
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: name, Subjects: []string{subject}, Metadata: map[string]string{"owner": owner},
		Storage: jetstream.FileStorage, Retention: retention, Replicas: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Log("保留失败流", name)
			return
		}
		c, end := context.WithTimeout(context.Background(), time.Second)
		defer end()
		info, err := stream.Info(c)
		if err != nil || info.Config.Metadata["owner"] != owner {
			t.Errorf("流归属校验失败，保留 %s: %v", name, err)
			return
		}
		if err := js.DeleteStream(c, name); err != nil {
			t.Error(err)
		}
	})
	return stream
}

func TestJetStreamFormalTaskLoop(t *testing.T) {
	url := os.Getenv("TX_ACTORTRIAL_NATS_URL")
	if url == "" {
		t.Skip("设置 TX_ACTORTRIAL_NATS_URL 验证持久任务闭环")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	owner := rand.Text()
	streamName := "tx_task_" + owner
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	stream := trialStream(t, ctx, js, owner, streamName, streamName, jetstream.WorkQueuePolicy)
	entered, release := make(chan struct{}, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var completed atomic.Int32
	var recoverBusiness atomic.Bool
	drainEntered, drainRelease := make(chan struct{}), make(chan struct{})
	finishDrain := sync.OnceFunc(func() { close(drainRelease) })
	frameworkEntered, frameworkRelease := make(chan context.Context, 1), make(chan struct{})
	finishFramework := sync.OnceFunc(func() { close(frameworkRelease) })
	// 操作身份是业务输入快照，不要求任务执行时原连接仍在线。
	wantDelivery := trialPayload{
		MessageType: "reward", CommandHash: 47,
		RouteKey: txprotocol.StringRouteKey("season.世界.490001"), Payload: []byte{0, 1, 255},
		Identity: &txprotocol.SessionIdentity{SessionPrincipal: txprotocol.SessionPrincipal{
			RoleID: 14, SessionID: 15, Claims: "任务身份",
		}, ConnectionID: 16},
	}
	access := tasks.Handler(func(ctx context.Context, m tasks.Message) error {
		if m.Name == "expired" {
			return tasks.ErrRejected
		}
		var delivery trialPayload
		if err := json.Unmarshal(m.Payload, &delivery); err != nil {
			return err
		}
		if m.UID != 14 || delivery.MessageType != wantDelivery.MessageType ||
			delivery.CommandHash != wantDelivery.CommandHash || delivery.RouteKey != wantDelivery.RouteKey ||
			!bytes.Equal(delivery.Payload, wantDelivery.Payload) || delivery.Identity == nil || *delivery.Identity != *wantDelivery.Identity {
			return errors.New("持久任务丢失业务输入或操作身份")
		}
		switch m.Name {
		case "framework-drain":
			frameworkEntered <- ctx
			<-frameworkRelease
		case "drain":
			close(drainEntered)
			<-drainRelease
		case "finished":
			return nil
		case "temporary":
			if !recoverBusiness.Load() {
				return errors.New("temporary business failure")
			}
		default:
			entered <- struct{}{}
		}
		<-release
		completed.Add(1)
		return nil
	})
	defer unblock()
	defer finishDrain()
	defer finishFramework()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	options := taskqueue.StreamOptions{URL: url, Stream: streamName, Subject: streamName}
	producer := new(trialService)
	publishOnly := trialServer(t, producer.registration("publisher", options))
	if err := publishOnly.Start(ctx, server.RunOptions{Services: []string{"publisher"}}); err != nil {
		t.Fatal(err)
	}
	publish := func(key string) {
		// 发布请求结束不能撤销已经持久化的任务，后续执行使用消费上下文。
		request, end := context.WithCancel(ctx)
		defer end()
		if err := producer.CMods.Publisher.Publish(request, trialMessage(key, wantDelivery)); err != nil {
			t.Fatal(err)
		}
	}
	publish("reward")
	info, err := stream.Info(ctx)
	if err != nil || info.State.Msgs != 1 {
		t.Fatalf("无消费者持久投递: %+v %v", info, err)
	}
	consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 2 * time.Second, MaxAckPending: 1})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := consumer.Next(jetstream.FetchMaxWait(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- executeTrialTask(ctx, access, msg) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("任务在进入业务前结束: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	ci, err := consumer.Info(ctx)
	if err != nil || ci.NumAckPending != 1 || completed.Load() != 0 {
		t.Fatalf("业务完成前提前确认: %+v %v", ci, err)
	}
	unblock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	assertEmpty := func(want int32) {
		ci, err := consumer.Info(ctx)
		if err != nil || ci.NumAckPending != 0 || completed.Load() != want {
			t.Fatalf("消费确认: %+v %v completed=%d", ci, err, completed.Load())
		}
		info, err := stream.Info(ctx)
		if err != nil || info.State.Msgs != 0 {
			t.Fatalf("确认后任务未移除: %+v %v", info, err)
		}
	}
	assertEmpty(1)
	publish("reward")
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestJetStreamConsumerProcess$", "-test.v")
	child.Env = append(os.Environ(), "TX_JS_CHILD_STREAM="+streamName)
	if output, err := child.CombinedOutput(); err != nil {
		t.Fatalf("消费进程: %v\n%s", err, output)
	}
	// 新连接重新绑定同一 durable；不创建另一份消费进度。
	replacement, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	nextJS, err := jetstream.New(replacement)
	if err != nil {
		t.Fatal(err)
	}
	next, err := nextJS.Consumer(ctx, streamName, "worker")
	if err != nil {
		t.Fatal(err)
	}
	msg, err = next.Next(jetstream.FetchMaxWait(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	meta, err := msg.Metadata()
	if err != nil || meta.NumDelivered < 2 {
		t.Fatalf("未续领原任务: %+v %v", meta, err)
	}
	if err := executeTrialTask(ctx, access, msg); err != nil {
		t.Fatal(err)
	}
	assertEmpty(2)

	// 业务明确结束也是成功消费，区别于框架加载拒绝。
	publish("finished")
	msg, err = next.Next(jetstream.FetchMaxWait(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err := executeTrialTask(ctx, access, msg); err != nil {
		t.Fatal(err)
	}
	assertEmpty(2)

	// 普通错误不 ACK；恢复后由 durable 重新投递，不自行循环重试 RPC。
	publish("temporary")
	msg, err = next.Next(jetstream.FetchMaxWait(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err := executeTrialTask(ctx, access, msg); err == nil {
		t.Fatal("业务失败被确认为成功")
	}
	ci, err = next.Info(ctx)
	if err != nil || ci.NumAckPending != 1 {
		t.Fatalf("临时失败未保留: %+v %v", ci, err)
	}
	recoverBusiness.Store(true)
	msg, err = next.Next(jetstream.FetchMaxWait(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	meta, err = msg.Metadata()
	if err != nil || meta.NumDelivered < 2 {
		t.Fatalf("临时失败未重投: %+v %v", meta, err)
	}
	if err := executeTrialTask(ctx, access, msg); err != nil {
		t.Fatal(err)
	}
	assertEmpty(3)

	// 死信流未创建时转存必须失败，并保留源任务。创建后重新领取并转存。
	publish("expired")
	msg, err = next.Next(jetstream.FetchMaxWait(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	deadName := streamName + "_dead"
	attemptCtx, endAttempt := context.WithTimeout(ctx, 200*time.Millisecond)
	err = (queue.Processor{Handle: access, JetStream: js, DeadLetter: deadName, Timeout: 10 * time.Second}).Process(attemptCtx, msg, 400*time.Millisecond)
	endAttempt()
	if err == nil {
		t.Fatal("死信转存失败却确认源任务")
	}
	ci, err = next.Info(ctx)
	if err != nil || ci.NumAckPending != 1 {
		t.Fatalf("死信转存失败未保留: %+v %v", ci, err)
	}
	dead := trialStream(t, ctx, js, owner, deadName, deadName, jetstream.LimitsPolicy)
	msg, err = next.Next(jetstream.FetchMaxWait(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err := (queue.Processor{Handle: access, JetStream: js, DeadLetter: deadName, Timeout: 10 * time.Second}).Process(ctx, msg, 400*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	assertEmpty(3)
	deadInfo, err := dead.Info(ctx)
	if err != nil || deadInfo.State.Msgs != 1 {
		t.Fatalf("死信未持久保留: %+v %v", deadInfo, err)
	}
	stored, err := dead.GetMsg(ctx, deadInfo.State.FirstSeq)
	if err != nil {
		t.Fatal(err)
	}
	if string(stored.Data) != string(msg.Data()) || stored.Header.Get("Task-Failure") != tasks.ErrRejected.Error() {
		t.Fatalf("死信丢失原任务或拒绝原因: %+v", stored)
	}

	// 正式消费适配复用 SDK Drain，自动续期不暴露给业务。
	drainingConn, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer drainingConn.Close()
	drainingJS, err := jetstream.New(drainingConn)
	if err != nil {
		t.Fatal(err)
	}
	drainingConsumer, err := drainingJS.Consumer(ctx, streamName, "worker")
	if err != nil {
		t.Fatal(err)
	}
	publish("drain")
	drainingInfo, err := drainingConsumer.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := queue.Prepare(drainingConsumer, drainingInfo, queue.Processor{Handle: access, JetStream: js, DeadLetter: deadName, Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	consuming, err := prepared.Open()
	if err != nil {
		t.Fatal(err)
	}
	consuming.Start()
	defer func() {
		finishDrain()
		if err := consuming.Drain(ctx); err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-drainEntered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// 等待超时不撤销业务，自动续期必须在消费排水期间继续运行。
	waitCtx, stopWait := context.WithTimeout(ctx, 20*time.Millisecond)
	err = consuming.Drain(waitCtx)
	stopWait()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("排水应等待未结束业务: %v", err)
	}
	publish("temporary")
	// 续期由正式 Worker 自动执行，测试仅发起竞争领取。
	// 跨过 AckWait 后仍不能领取原任务或下一条任务，验证续期与共享在途上限。
	renewal := time.NewTicker(400 * time.Millisecond)
	defer renewal.Stop()
	holdUntil := time.Now().Add(3 * time.Second)
	for time.Now().Before(holdUntil) {
		select {
		case <-renewal.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		unexpected, err := next.Next(jetstream.FetchMaxWait(100 * time.Millisecond))
		if !errors.Is(err, nats.ErrTimeout) {
			t.Fatalf("续期或在途背压失效: msg=%v err=%v", unexpected, err)
		}
	}
	renewal.Stop()
	ci, err = next.Info(ctx)
	if err != nil || ci.NumAckPending != 1 || ci.NumPending != 1 || completed.Load() != 3 {
		t.Fatalf("慢任务期间消费状态: %+v %v completed=%d", ci, err, completed.Load())
	}
	finishDrain()
	if err := consuming.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	ci, err = next.Info(ctx)
	if err != nil || ci.NumAckPending != 0 || ci.NumPending != 1 || completed.Load() != 4 {
		t.Fatalf("慢任务完成后的消费状态: %+v %v completed=%d", ci, err, completed.Load())
	}
	drainingConn.Close()
	// 慢任务释放在途名额后，排水期间积压的任务由替代消费者首次领取。
	info, err = stream.Info(ctx)
	if err != nil || info.State.Msgs != 1 {
		t.Fatalf("排水后新任务丢失: %+v %v", info, err)
	}
	msg, err = next.Next(jetstream.FetchMaxWait(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	meta, err = msg.Metadata()
	if err != nil || meta.NumDelivered != 1 {
		t.Fatalf("排水后新任务被旧消费者领取: %+v %v", meta, err)
	}
	if err := executeTrialTask(ctx, access, msg); err != nil {
		t.Fatal(err)
	}
	assertEmpty(5)

	// 有限投递必须先部署通知捕获。失败启动不能悄悄开启缺少恢复能力的消费。
	ci, err = consumer.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	limited := ci.Config
	limited.MaxDeliver = 1
	if _, err := stream.UpdateConsumer(ctx, limited); err != nil {
		t.Fatal(err)
	}
	eventName := streamName + "_events"
	eventSubject := queue.MaxDeliverySubject(streamName, "worker")
	events := trialStream(t, ctx, js, owner, eventName, eventSubject, jetstream.WorkQueuePolicy)
	if _, err := events.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "recovery", AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Second}); err != nil {
		t.Fatal(err)
	}
	publish("exhausted-before-start")
	if _, err := next.Next(jetstream.FetchMaxWait(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := next.Next(jetstream.FetchMaxWait(3 * time.Second)); !errors.Is(err, nats.ErrTimeout) {
		t.Fatalf("耗尽后继续投递: %v", err)
	}
	eventInfo, err := events.Info(ctx)
	if err != nil || eventInfo.State.Msgs != 1 {
		t.Fatalf("恢复服务离线通知未捕获: %+v %v", eventInfo, err)
	}
	if err := publishOnly.Stop(ctx); err != nil {
		t.Fatal(err)
	}

	// 只部署通知流仍不够，实例自身必须配置恢复入口。
	policy := taskqueue.ConsumerOptions{
		Consumer: "worker", DeadLetter: deadName, Timeout: "10s", Handle: access,
	}
	unprepared := new(trialService)
	missingRecovery := trialServer(t, unprepared.registration("taskworker", options, policy))
	if err := missingRecovery.Start(ctx, server.RunOptions{Services: []string{"taskworker"}}); err == nil || !strings.Contains(err.Error(), "finite max deliver requires recovery") || unprepared.provider != nil {
		t.Fatalf("有限 MaxDeliver 应在业务初始化前拒绝缺少恢复配置的实例: %v", err)
	}

	// 两个实例绑定同一持久流。只有处理实例启用消费和补漏，由其业务入口提供授权。
	out, in := new(trialService), new(trialService)
	policy.RecoveryStream, policy.RecoveryConsumer = eventName, "recovery"
	policy.Handle = func(ctx context.Context, msg tasks.Message) error {
		return access(txruntime.Bind(ctx, in.provider), msg)
	}
	app := trialServer(t,
		out.registration("publisher", options),
		in.registration("taskworker", options, policy),
	)
	if err := app.Start(ctx, server.RunOptions{Services: []string{"publisher", "taskworker"}}); err != nil {
		t.Fatal(err)
	}
	if out.provider == in.provider || out.CMods.Publisher == in.CMods.Publisher {
		t.Fatal("任务实例共用了运行授权或发布资源")
	}
	// 恢复消费者处理启动前积压的通知，不执行该任务业务。
	for {
		info, err := events.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if info.State.Msgs == 0 {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	id := "framework-drain"
	publishCtx := txruntime.Bind(ctx, out.provider)
	if err := out.CMods.Publisher.Publish(publishCtx, trialMessage(id, wantDelivery)); err != nil {
		t.Fatal(err)
	}
	var taskCtx context.Context
	select {
	case taskCtx = <-frameworkEntered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if txruntime.ProviderFrom(taskCtx) != in.provider {
		t.Fatal("任务处理器未绑定消费方的服务实例")
	}
	if deadline, ok := taskCtx.Deadline(); !ok || time.Until(deadline) > 10*time.Second || taskCtx.Err() != nil {
		t.Fatal("任务处理器未保留消费期限")
	}
	stopCtx, cancelStop := context.WithTimeout(ctx, 20*time.Millisecond)
	err = app.Stop(stopCtx)
	cancelStop()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("未结束任务应保留关闭资源: %v", err)
	}
	if taskCtx.Err() != nil {
		t.Fatal("排水超时提前取消处理")
	}
	// 已接纳工作在未排空时仍可发布，两个实例的连接都必须保留。
	for _, service := range []*trialService{out, in} {
		if err := service.CMods.Publisher.Publish(ctx, trialMessage("finished", wantDelivery)); err != nil {
			t.Fatalf("排水超时后提前关闭任务连接: %v", err)
		}
	}
	finishFramework()
	if err := app.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	for _, service := range []*trialService{out, in} {
		if err := service.CMods.Publisher.Publish(ctx, trialMessage("finished", wantDelivery)); !errors.Is(err, nats.ErrConnectionClosed) {
			t.Fatalf("工作结束后任务连接未关闭: %v", err)
		}
	}
	// 确认排水期间停止了拉取。新增任务只能由替代消费者处理。
	for range 2 {
		msg, err := next.Next(jetstream.FetchMaxWait(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if err := executeTrialTask(ctx, access, msg); err != nil {
			t.Fatal(err)
		}
	}
	assertEmpty(6)
	deadInfo, err = dead.Info(ctx)
	if err != nil || deadInfo.State.Msgs != 2 {
		t.Fatalf("框架恢复未转存耗尽任务: %+v %v", deadInfo, err)
	}
	t.Log("CMod 启动校验和离线积压通知恢复通过")
	t.Log("CMod 持久发布、消费回调、Stop 超时保留及再次 Stop 收尾均通过")
	t.Log("InProgress 跨 AckWait 续期、共享在途背压及排水后替代消费者续领均通过")
	t.Log("业务明确结束、临时失败重投、永久加载拒绝先转存再确认均通过")
	t.Log("FileStorage 无消费者保留、业务完成后 ACK、消费进程退出后 durable 重投均通过")
}

// 任务正文由业务定义；原生 Actor 调用链由应用任务回归验证。
type trialPayload struct {
	MessageType string
	CommandHash int32
	RouteKey    txprotocol.RouteKey
	Payload     []byte
	Identity    *txprotocol.SessionIdentity
}

func trialMessage(name string, delivery trialPayload) tasks.Message {
	body, err := json.Marshal(delivery)
	if err != nil {
		panic(err)
	}
	return tasks.Message{UID: 14, Name: name, Payload: body}
}
