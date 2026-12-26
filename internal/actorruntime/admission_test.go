package actorruntime

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/internal/transport/packet"
)

func startAdmission(t *testing.T, n *Engine) {
	t.Helper()
	n.router.Start()
	t.Cleanup(n.router.Stop)
	startLocal(t, n)
}

func newRecipient(t *testing.T) *Engine {
	n := newLocal(t)
	n.Attach(nil, nil)
	return n
}

func deliver(n *Engine, f oneway.Frame) error {
	return n.router.Deliver(n.router.Routes[f.Route], "gate", true, f.CID, f.UID, f.Route, f.Seq, f.Body)
}
func acceptSource(Context) error { return nil }

// 多个读者向同一个邮箱提交，各自保持连接内顺序，不共享 Router 的当前请求。
func TestStaticAdmissionReaders(t *testing.T) {
	const readers, count = 4, 64
	type source struct{}
	n := newRecipient(t)
	var seen [readers]int32
	var completed int
	done := make(chan struct{})
	k := localKind(t, n, "role", readers*count, func(c Context, _ any) ([]byte, error) {
		i := c.CID() - 1
		seen[i]++
		if c.Seq() != seen[i] || c.Context().Value(source{}) != c.CID() || c.Actor().ID() != 7 {
			t.Errorf("读者 %d 收到序号 %d，预期 %d，或来源串用", i, c.Seq(), seen[i])
		}
		completed++
		if completed == readers*count {
			close(done)
		}
		return nil, nil
	})
	check(t, ExposeStatic(k, 1, RouteOptions{Stateful: true}, true, Admission{
		Enter:  func(c Context) error { c.SetValue(source{}, c.CID()); return nil },
		Reject: func(_ Context, err error) { t.Error(err) },
	}))
	// Expose 已解析该方法。传输路径不应再按路由查询用于本地调用的方法表。
	delete(k.methods, 1)
	startAdmission(t, n)
	if n.router.queue != nil || n.router.triggers != nil {
		t.Fatal("纯静态且无事件的运行时仍分配了分派队列")
	}
	a := activate(t, k, 7)
	check(t, a.Bind(42))
	var writers sync.WaitGroup
	for i := range readers {
		writers.Go(func() {
			for seq := int32(1); seq <= count; seq++ {
				f := uplink(1, seq, 42)
				f.CID = int64(i + 1)
				if err := deliver(n, f); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	writers.Wait()
	wait(t, done)
	for i, total := range seen {
		if total != count {
			t.Errorf("读者 %d 执行了 %d 条", i, total)
		}
	}
}

func TestStaticAdmissionWithEvent(t *testing.T) {
	n := newRecipient(t)
	entered, resume, handled := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer close(resume)
	check(t, n.router.AddEventHandler(oneway.Connected, func(Context) {
		close(entered)
		<-resume
	}))
	k := localKind(t, n, "role", 1, func(Context, any) ([]byte, error) {
		close(handled)
		return nil, nil
	})
	check(t, ExposeStatic(k, 1, RouteOptions{}, false, Admission{Enter: acceptSource}))
	startAdmission(t, n)
	if n.router.queue != nil || n.router.triggers == nil {
		t.Fatal("应只为订阅的事件分配队列")
	}
	activate(t, k, 42)
	n.router.Trigger("gate", 9, 42, oneway.Connected)
	wait(t, entered)
	check(t, deliver(n, uplink(1, 1, 42)))
	wait(t, handled)
}

// 第一条在分派中暂停。只要第二条能绕过统一队列，同一 CID 的请求就会反序入箱。
func TestMixedAdmissionOrder(t *testing.T) {
	for _, first := range []string{"手写入口", "普通路由", "静态带后置"} {
		t.Run(first+"/先登记第一条", func(t *testing.T) { checkAdmissionOrder(t, first, 1, 2) })
		t.Run(first+"/先登记第二条", func(t *testing.T) { checkAdmissionOrder(t, first, 2, 1) })
	}
}

func checkAdmissionOrder(t *testing.T, first string, routes ...int32) {
	n := newRecipient(t)
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	block := func() {
		close(entered)
		<-resume
	}
	got := make(chan int32, 2)
	handle := func(c Context, _ any) ([]byte, error) {
		got <- c.Seq()
		return nil, nil
	}
	k := localKind(t, n, "role", 2, handle)
	check(t, k.AddMethod(2, handle))
	var a *Actor
	posts := make(chan int32, 2)
	for _, route := range routes {
		if route == 2 {
			check(t, ExposeStatic(k, 2, RouteOptions{}, false, Admission{Enter: acceptSource}))
			continue
		}
		switch first {
		case "手写入口":
			check(t, k.Expose(1, ActorRoute{Handler: func(c Context) {
				block()
				if err := c.Next(); err != nil {
					t.Error(err)
				}
			}}))
		case "普通路由":
			check(t, n.router.AddRouteHandler(1, func(c Context) {
				block()
				if err := a.Deliver(c.UID(), packet.Message{Route: 1, Seq: c.Seq()}); err != nil {
					t.Error(err)
				}
			}, RouteOptions{}))
		case "静态带后置":
			n.router.post = func(c Context) { posts <- c.Seq() }
			check(t, ExposeStatic(k, 1, RouteOptions{}, false, Admission{
				Enter: func(Context) error { block(); return nil },
			}))
		}
	}
	startAdmission(t, n)
	if n.router.queue == nil || n.router.triggers != nil {
		t.Fatal("应只有统一数据队列")
	}
	a = activate(t, k, 42)
	submitted := make(chan error, 1)
	go func() { submitted <- deliver(n, uplink(1, 1, 42)) }()
	check(t, wait(t, submitted))
	wait(t, entered)
	check(t, deliver(n, uplink(2, 2, 42)))
	if len(n.router.queue) != 1 {
		t.Fatal("第二条未在同一队列中等待")
	}
	release()
	if x, y := wait(t, got), wait(t, got); x != 1 || y != 2 {
		t.Fatal("同 CID 先后顺序", x, y)
	}
	if n.router.post != nil {
		if x, y := wait(t, posts), wait(t, posts); x != 1 || y != 2 {
			t.Fatal("后置处理不符", x, y)
		}
	}
}

// 直入和本地 Call 共用邮箱。拒绝时仍由接收方持有，接纳后只有消费者可以结算。
func TestStaticAdmissionDrain(t *testing.T) {
	n := newRecipient(t)
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	k := localKind(t, n, "role", 2, func(c Context, _ any) ([]byte, error) {
		if c.Seq() != 1 {
			t.Error("未开工消息进入 Handler", c.Seq())
			return nil, nil
		}
		close(entered)
		<-resume
		return nil, nil
	})
	var rejected, discarded []int32
	check(t, ExposeStatic(k, 1, RouteOptions{}, false, Admission{
		Enter: acceptSource,
		Reject: func(c Context, err error) {
			if err != ErrActorMailboxFull || c.Actor() != nil {
				t.Error("拒绝后未持有原请求", err)
			}
			rejected = append(rejected, c.Seq())
		},
		Discard: func(c Context) { discarded = append(discarded, c.Seq()) },
	}))
	startAdmission(t, n)
	a := activate(t, k, 42)
	send := func(seq int32) *buffer.Buffer {
		f := uplink(1, seq, 42)
		f.Body.Share(2)
		check(t, deliver(n, f))
		return f.Body
	}
	active := send(1)
	wait(t, entered)
	queued := send(2)
	var results []ActorResult
	check(t, a.Submit(t.Context(), 42, 1, nil, func(r ActorResult) { results = append(results, r) }))
	checkReleased(t, send(3))
	n.Quiesce()
	if n.State() != Hang || active.Resize(0) || queued.Resize(0) {
		t.Fatal("在途或待清队的消息提前归还")
	}
	release()
	wait(t, a.Done())
	checkReleased(t, active)
	checkReleased(t, queued)
	if len(rejected) != 1 || rejected[0] != 3 || len(discarded) != 1 || discarded[0] != 2 {
		t.Fatal("拒绝与清队的结算不符", rejected, discarded)
	}
	if len(results) != 1 || results[0].State != ActorSkipped || results[0].Err != ErrActorNotStarted {
		t.Fatal("未开工调用的结算不符", results)
	}
}

// 第一个请求执行中，第二个排队，第三个被拒。另一实例仍能执行。
// 停止时只有第二个走 Discard，所有请求由最终持有者各收尾一次。
func TestRequestHandoff(t *testing.T) {
	n := newRecipient(t)

	n.router.queue = make(chan *request, 1)
	var posts [5]atomic.Int32
	n.router.post = func(c Context) { posts[c.Seq()].Add(1) }
	entered, resume, other := make(chan struct{}), make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	var routerEnd, actorEnd, discarded atomic.Int32
	k := localKind(t, n, "role", 1, func(c Context, _ any) ([]byte, error) {
		c.Defer(func() { actorEnd.Add(1) })
		switch c.Seq() {
		case 1:
			close(entered)
			<-resume
		case 4:
			close(other)
		default:
			t.Error("不应开工", c.Seq())
		}
		return nil, nil
	})
	check(t, k.Expose(1, ActorRoute{
		RouteOptions: RouteOptions{Stateful: true, Authorized: true},
		Handler: func(c Context) {
			c.Defer(func() { routerEnd.Add(1) })
			if err := c.Next(); err != nil {
				if err != ErrActorMailboxFull || c.Seq() != 3 || c.UID() != 42 || c.Actor() != nil {
					t.Error("拒绝后未保留原始请求", err)
				}
			}
		},
		Discard: func(c Context) {
			if c.Seq() != 2 || c.Actor().ID() != 42 {
				t.Error("丢弃了错误的请求")
			}
			discarded.Add(1)
		},
	}))
	startLocal(t, n)
	a := activate(t, k, 42)
	activate(t, k, 43)
	send := func(seq int32, uid int64) *buffer.Buffer {
		frame := uplink(1, seq, uid)
		frame.Body.Share(2)
		check(t, deliver(n, frame))
		r := <-n.router.queue
		n.router.handle(r, r.entry.handler)
		return frame.Body
	}
	first := send(1, 42)
	wait(t, entered)
	second := send(2, 42)
	checkReleased(t, send(3, 42))
	fourth := send(4, 43)
	wait(t, other)
	a.RequestStop()
	release()
	check(t, closeEngine(n))
	for _, b := range []*buffer.Buffer{first, second, fourth} {
		checkReleased(t, b)
	}
	if routerEnd.Load() != 1 || actorEnd.Load() != 2 || discarded.Load() != 1 {
		t.Fatal("收尾归属错误", routerEnd.Load(), actorEnd.Load(), discarded.Load())
	}
	for i := 1; i <= 4; i++ {
		if posts[i].Load() != 1 {
			t.Fatal("重复或遗漏 PostRoute", i)
		}
	}
}

// 测试保留第二份所有权。归还恰好一份后，连续帧才可再次独占改写。
func checkReleased(t *testing.T, b *buffer.Buffer) {
	t.Helper()
	if !b.Resize(b.Len()) {
		t.Fatal("接收帧未归还或重复归还")
	}
	b.Release()
}

// 上行固定头已由单向读者校验并拆出，Router 只接管正文。
func uplink(route, seq int32, uid int64) oneway.Frame {
	return oneway.Frame{Cmd: oneway.Uplink, Route: route, Seq: seq, CID: 9, UID: uid, Body: buffer.Wrap(nil)}
}
