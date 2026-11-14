package agent

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/modules/msgq"
	"github.com/ngnl47/tx/protocol"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// 远端独立流 Recv→Socket；测试按同一次 Write 的未返回窗口验证背压，不引入接收队列或替代写入。
func TestAgentIndependentDownlinkSlowClient(t *testing.T) {
	for _, transport := range []string{"tcp", "websocket"} {
		t.Run(transport, func(t *testing.T) {
			dataCancel := make(chan context.CancelFunc, 1)
			var firstData atomic.Bool
			interceptor := grpc.StreamInterceptor(func(service any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
				if strings.HasSuffix(info.FullMethod, "/Downlink") && firstData.CompareAndSwap(false, true) {
					ctx, cancel := context.WithCancel(stream.Context())
					defer cancel()
					dataCancel <- cancel
					return handler(service, &independentContextStream{ServerStream: stream, ctx: ctx})
				}
				return handler(service, stream)
			})
			fixture := newIndependentAgentFixture(t, transport, interceptor)
			ctx := fixture.ctx
			slow, observed := fixture.connect(t, 1, false, 0)
			healthy, _ := fixture.connect(t, 2, false, 0)
			first := fixture.sessions.latest(1)
			payload := testDownPacket(strings.Repeat("x", 16<<10))
			publish := func(sid int64, count int, payload []byte) {
				t.Helper()
				for range count {
					if _, err := fixture.mailbox.PubSession(ctx, sid, payload); err != nil {
						t.Fatal(err)
					}
				}
			}
			publish(1, 128, payload)
			var healthySeq int64
			checkHealthy := func() {
				t.Helper()
				healthySeq++
				if err := healthy.Write(ctx, Frame{Kind: FrameUpMsg, Seq: healthySeq, Ack: healthySeq - 1, CommandHash: 1, Payload: []byte("healthy")}); err != nil {
					t.Fatal(err)
				}
				frame := readIndependentFrame(t, ctx, healthy, FrameDownMsg)
				if frame.Seq != healthySeq || string(frame.Payload) != "healthy" {
					t.Fatalf("健康连接下行=%+v", frame)
				}
				if err := healthy.Write(ctx, Frame{Kind: FrameAck, Ack: healthySeq}); err != nil {
					t.Fatal(err)
				}
			}
			type pausedWrite struct {
				epoch, calls, received int64
			}
			// 避免采样过程中 Write 换代，将后一代的计数误配给前一代。
			snapshot := func() pausedWrite {
				for {
					state := pausedWrite{observed.writeState.Load(), first.calls.Load(), first.received.Load()}
					if state.epoch == observed.writeState.Load() {
						return state
					}
				}
			}
			assertPaused := func(before, after pausedWrite) {
				t.Helper()
				if after.calls != before.calls || after.received != before.received {
					t.Fatalf("同一次 Socket Write #%d 未返回时继续 Recv: calls=%d→%d received=%d→%d", (before.epoch+1)/2, before.calls, after.calls, before.received, after.received)
				}
			}
			waitPaused := func(limit int64) pausedWrite {
				t.Helper()
				for {
					paused := snapshot()
					checkHealthy()
					time.Sleep(100 * time.Millisecond)
					// 奇数标识某一次尚未返回的 Write；换代表示此前停顿已结束，重新取证。
					if current := snapshot(); paused.epoch%2 == 1 && paused.epoch == current.epoch {
						assertPaused(paused, current)
						if paused.received > 0 && paused.received < limit {
							observed.trace.record(independentIOEvent{kind: "paused", socket: observed.RemoteAddr().String(), sid: 1, seq: paused.received, write: (paused.epoch + 1) / 2})
							return paused
						}
					}
					if err := ctx.Err(); err != nil {
						t.Fatalf("未观察到真实 Socket 写阻塞: recv=%d err=%v", first.received.Load(), err)
					}
				}
			}
			waitPaused(128)
			publish(1, 128, payload)
			var third Transport
			for sid := int64(3); ; sid++ {
				paused := waitPaused(256)
				// 必须在同一次慢端 Write 未返回的窗口内完成健康下行和新接入。
				third, _ = fixture.connect(t, sid, false, 0)
				for range 3 {
					checkHealthy()
					time.Sleep(30 * time.Millisecond)
				}
				current := snapshot()
				if current.epoch != paused.epoch {
					_ = third.Close()
					continue
				}
				assertPaused(paused, current)
				t.Logf("真实 %s Write #%d 持续阻塞，Recv calls=%d received=%d；256 条下行已发布，健康下行/新接入继续", transport, (paused.epoch+1)/2, paused.calls, paused.received)
				break
			}
			for seq := int64(1); seq <= 64; seq++ {
				frame := readIndependentFrame(t, ctx, slow, FrameDownMsg)
				if frame.Seq != seq {
					t.Fatalf("慢端恢复序号=%d want=%d", frame.Seq, seq)
				}
			}
			if err := slow.Write(ctx, Frame{Kind: FrameAck, Ack: 64}); err != nil {
				t.Fatal(err)
			}
			// 数据 RPC 单独结束时，即使 Agent 正阻塞写 Socket，控制流也必须终止旧接入。
			waitPaused(256)
			(<-dataCancel)()
			select {
			case <-first.closed:
			case <-ctx.Done():
				t.Fatal("旧 CID 未结束", ctx.Err())
			}
			_ = slow.Close()
			checkHealthy()
			restored, _ := fixture.connect(t, 1, true, 64)
			if fixture.sessions.latest(1).header.ConnectionID == first.header.ConnectionID {
				t.Fatal("重连复用了旧 CID")
			}
			for seq := int64(65); seq <= 256; seq++ {
				frame := readIndependentFrame(t, ctx, restored, FrameDownMsg)
				if frame.Seq != seq || len(frame.Payload) != 16<<10 {
					t.Fatalf("原 SID 回放: seq=%d size=%d want=%d", frame.Seq, len(frame.Payload), seq)
				}
			}
			if err := restored.Write(ctx, Frame{Kind: FrameLogout}); err != nil {
				t.Fatal(err)
			}
			readIndependentFrame(t, ctx, restored, FrameLoggedOut)
			_ = healthy.Close()
			_ = third.Close()
		})
	}
}

func TestAgentReadyWaitsForIndependentDataStream(t *testing.T) {
	for _, rejected := range []bool{false, true} {
		t.Run(fmt.Sprintf("rejected-%v", rejected), func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			interceptor := grpc.StreamInterceptor(func(service any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
				if strings.HasSuffix(info.FullMethod, "/Downlink") {
					close(entered)
					select {
					case <-release:
					case <-stream.Context().Done():
						return stream.Context().Err()
					}
					if rejected {
						return status.Error(codes.Unavailable, "测试拒绝数据流")
					}
				}
				return handler(service, stream)
			})
			fixture := newIndependentAgentFixture(t, "websocket", interceptor)
			client, _ := fixture.dial(t)
			if err := client.Write(fixture.ctx, Frame{Kind: FrameHandshake, Payload: []byte("1")}); err != nil {
				t.Fatal(err)
			}
			type result struct {
				frame Frame
				err   error
			}
			ready := make(chan result, 1)
			go func() { frame, err := client.Read(fixture.ctx); ready <- result{frame, err} }()
			select {
			case <-entered:
			case response := <-ready:
				t.Fatalf("数据流尚未请求就返回: %+v", response)
			case <-fixture.ctx.Done():
				t.Fatal(fixture.ctx.Err())
			}
			select {
			case response := <-ready:
				t.Fatalf("数据流尚未绑定就返回: %+v", response)
			default:
			}
			close(release)
			want := FrameReady
			if rejected {
				want = FrameHandshakeRejected
			}
			select {
			case response := <-ready:
				if response.err != nil || response.frame.Kind != want {
					t.Fatalf("数据流绑定结果: %+v want=%v", response, want)
				}
			case <-fixture.ctx.Done():
				t.Fatal(fixture.ctx.Err())
			}
		})
	}
}

// 仅测试单个服务端数据 RPC 取消，控制 RPC 和底层连接继续存活。
type independentContextStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (stream *independentContextStream) Context() context.Context { return stream.ctx }

type independentAgentFixture struct {
	ctx      context.Context
	mailbox  *msgq.Server
	sessions *independentSessionObserver
	dial     func(*testing.T) (Transport, *independentObservedConn)
}

func newIndependentAgentFixture(t *testing.T, transport string, options ...grpc.ServerOption) *independentAgentFixture {
	t.Helper()
	trace := &independentIOTrace{}
	t.Cleanup(func() {
		if t.Failed() {
			trace.dump(t)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	mailbox, err := msgq.NewServer(msgq.ServerOptions{InstanceID: "agent-integration-msgq", Store: independentSessionStore{}, MaxBacklogMessages: 1024, MaxBacklogBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rpcServer := grpc.NewServer(options...)
	if err := msgq.RegisterMailboxService(rpcServer, mailbox); err != nil {
		t.Fatal(err)
	}
	rpcDone := make(chan error, 1)
	go func() { rpcDone <- rpcServer.Serve(listener) }()
	dialer, err := msgq.NewGRPCDialer(insecure.NewCredentials())
	if err != nil {
		t.Fatal(err)
	}
	connection, err := dialer.DialSession(ctx, discovery.Instance{ID: "agent-integration-msgq", Endpoint: listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	observer := &independentSessionObserver{trace: trace, SessionClient: connection, sessions: make(map[int64]*independentObservedSession)}
	router, err := msgq.NewFixedSessionClientRouter(observer)
	if err != nil {
		t.Fatal(err)
	}
	connections := lifecycle.NewIngress(nil)
	var cid atomic.Int64
	server, err := NewServer(ServerOptions{
		IdentityResolver: IdentityResolverFunc(func(_ context.Context, request AuthRequest) (AuthResult, error) {
			id, err := strconv.ParseInt(string(request.Token), 10, 64)
			return AuthResult{SessionPrincipal: protocol.SessionPrincipal{RoleID: id, SessionID: id}}, err
		}),
		Dispatcher: DispatchFunc(func(ctx context.Context, request DispatchRequest) error {
			_, err := mailbox.PubSession(ctx, request.Identity.SessionID, testDownPacket(string(request.Payload)))
			return err
		}),
		Sessions: router, Connections: connections,
		ConnectionID: func() (int64, error) { return cid.Add(1), nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	fixture := &independentAgentFixture{ctx: ctx, mailbox: mailbox, sessions: observer}
	accepted := make(chan *independentObservedConn, 16)
	var closeIngress func()
	if transport == "tcp" {
		tcpServer, err := ListenTCP("127.0.0.1:0", server, 64<<10)
		if err != nil {
			t.Fatal(err)
		}
		tcpServer.listener = independentObservedListener{trace: trace, Listener: tcpServer.listener, accepted: accepted}
		done := make(chan error, 1)
		go func() { done <- tcpServer.Serve(ctx) }()
		closeIngress = func() { _ = tcpServer.Close(); <-done }
		fixture.dial = func(t *testing.T) (Transport, *independentObservedConn) {
			conn, err := net.Dial("tcp", tcpServer.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			if err := conn.(*net.TCPConn).SetReadBuffer(4096); err != nil {
				t.Fatal(err)
			}
			client := &tcpTransport{connection: conn, maxFrameBytes: 64 << 10}
			t.Cleanup(func() { _ = client.Close() })
			return client, <-accepted
		}
	} else {
		handler, err := NewWebSocketHandler(server, 64<<10, WebSocketOptions{})
		if err != nil {
			t.Fatal(err)
		}
		httpServer := httptest.NewUnstartedServer(handler)
		httpServer.Listener = independentObservedListener{trace: trace, Listener: httpServer.Listener, accepted: accepted}
		httpServer.Start()
		closeIngress = httpServer.Close
		fixture.dial = func(t *testing.T) (Transport, *independentObservedConn) {
			httpTransport := &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
				if err == nil {
					err = conn.(*net.TCPConn).SetReadBuffer(4096)
				}
				return conn, err
			}}
			t.Cleanup(httpTransport.CloseIdleConnections)
			conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(httpServer.URL, "http"), &websocket.DialOptions{HTTPClient: &http.Client{Transport: httpTransport}})
			if err != nil {
				t.Fatal(err)
			}
			conn.SetReadLimit(64 << 10)
			client := &webSocketTransport{connection: conn, maxFrameBytes: 64 << 10}
			t.Cleanup(func() { _ = client.Close() })
			return client, <-accepted
		}
	}
	t.Cleanup(func() {
		connections.BeginDrain()
		closeIngress()
		cleanup, finish := context.WithTimeout(context.Background(), 5*time.Second)
		defer finish()
		if err := connections.WaitContext(cleanup); err != nil {
			t.Error("Agent 连接未完成退出", err)
		}
		if err := mailbox.Stop(cleanup); err != nil {
			t.Error("MsgQ 未完成关闭", err)
		}
		if sessions, messages, bytes := mailbox.BacklogSnapshot(); sessions != 0 || messages != 0 || bytes != 0 {
			t.Errorf("关闭残留: sessions=%d messages=%d bytes=%d", sessions, messages, bytes)
		}
		_ = connection.Close()
		rpcServer.Stop()
		<-rpcDone
	})
	return fixture
}

func (fixture *independentAgentFixture) connect(t *testing.T, sid int64, restore bool, ack int64) (Transport, *independentObservedConn) {
	t.Helper()
	client, observed := fixture.dial(t)
	if err := client.Write(fixture.ctx, Frame{Kind: FrameHandshake, Payload: []byte(strconv.FormatInt(sid, 10)), Restore: restore, Ack: ack}); err != nil {
		t.Fatal(err)
	}
	readIndependentFrame(t, fixture.ctx, client, FrameReady)
	return client, observed
}

func readIndependentFrame(t *testing.T, ctx context.Context, client Transport, kind FrameKind) Frame {
	t.Helper()
	frame, err := client.Read(ctx)
	if err != nil || frame.Kind != kind {
		t.Fatalf("客户端收帧 kind=%v want=%v err=%v", frame.Kind, kind, err)
	}
	return frame
}

type independentObservedListener struct {
	trace *independentIOTrace
	net.Listener
	accepted chan *independentObservedConn
}

func (listener independentObservedListener) Accept() (net.Conn, error) {
	conn, err := listener.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if err := conn.(*net.TCPConn).SetWriteBuffer(4096); err != nil {
		_ = conn.Close()
		return nil, err
	}
	observed := &independentObservedConn{Conn: conn, trace: listener.trace}
	listener.accepted <- observed
	return observed, nil
}

type independentObservedConn struct {
	net.Conn
	trace *independentIOTrace

	// Write 入口和返回各递增一次；奇数表示该次调用尚未返回。
	writeState atomic.Int64
}

func (conn *independentObservedConn) Write(payload []byte) (int, error) {
	writeID := (conn.writeState.Add(1) + 1) / 2
	conn.trace.record(independentIOEvent{kind: "write-begin", socket: conn.RemoteAddr().String(), write: writeID, bytes: len(payload)})
	n, err := conn.Conn.Write(payload)
	conn.writeState.Add(1)
	conn.trace.record(independentIOEvent{kind: "write-end", socket: conn.RemoteAddr().String(), write: writeID, bytes: n, err: err})
	return n, err
}

type independentSessionObserver struct {
	msgq.SessionClient
	trace *independentIOTrace

	mu       sync.Mutex
	sessions map[int64]*independentObservedSession
}

func (observer *independentSessionObserver) OpenMailboxStream(ctx context.Context, request msgq.InitRequest, revoke func()) (msgq.MailboxStreamSession, error) {
	session, err := observer.SessionClient.OpenMailboxStream(ctx, request, revoke)
	if err != nil {
		return nil, err
	}
	observed := &independentObservedSession{trace: observer.trace, MailboxStreamSession: session, header: request.Header, closed: make(chan struct{})}
	observer.mu.Lock()
	observer.sessions[request.Header.SessionID] = observed
	observer.mu.Unlock()
	return observed, nil
}

func (observer *independentSessionObserver) latest(sid int64) *independentObservedSession {
	observer.mu.Lock()
	defer observer.mu.Unlock()
	return observer.sessions[sid]
}

type independentObservedSession struct {
	msgq.MailboxStreamSession
	trace  *independentIOTrace
	header msgq.SessionHeader

	calls    atomic.Int64
	received atomic.Int64
	once     sync.Once
	closed   chan struct{}
}

func (session *independentObservedSession) Recv() (msgq.FetchResult, error) {
	session.calls.Add(1)
	session.trace.record(independentIOEvent{kind: "recv-begin", sid: session.header.SessionID})
	message, err := session.MailboxStreamSession.Recv()
	session.trace.record(independentIOEvent{kind: "recv-end", sid: session.header.SessionID, seq: message.Seq, err: err})
	if err == nil {
		session.received.Add(1)
	}
	return message, err
}

// 观测包装保留正式接入的即时合写能力，不能让测试退回逐帧发送。
func (session *independentObservedSession) TryRecv() (msgq.FetchResult, bool, error) {
	available := session.MailboxStreamSession.(interface {
		TryRecv() (msgq.FetchResult, bool, error)
	})
	message, ready, err := available.TryRecv()
	if ready {
		session.received.Add(1)
		session.trace.record(independentIOEvent{kind: "batch-recv", sid: session.header.SessionID, seq: message.Seq, err: err})
	}
	return message, ready, err
}

func (session *independentObservedSession) Close() error {
	err := session.MailboxStreamSession.Close()
	if err == nil {
		session.once.Do(func() { close(session.closed) })
	}
	return err
}

// 单 MsgQ 的传输夹具不测试 Redis 竞争；角色租约与绑定只返回已接受。
type independentSessionStore struct{}

func (independentSessionStore) RoleLeaseTTL() time.Duration { return time.Hour }
func (independentSessionStore) ClaimRole(_ context.Context, binding msgq.RoleBinding) (msgq.RoleBinding, error) {
	return binding, nil
}
func (independentSessionStore) FindRole(context.Context, int64) (msgq.RoleBinding, bool, error) {
	return msgq.RoleBinding{}, false, nil
}
func (independentSessionStore) RefreshRole(context.Context, msgq.RoleBinding) (bool, error) {
	return true, nil
}
func (independentSessionStore) ReleaseRole(context.Context, msgq.RoleBinding) (bool, error) {
	return true, nil
}
func (independentSessionStore) Create(context.Context, msgq.SessionBinding) (bool, error) {
	return true, nil
}
func (independentSessionStore) Rebind(context.Context, msgq.SessionBinding, msgq.SessionBinding) (bool, error) {
	return true, nil
}
func (independentSessionStore) Find(context.Context, int64) (msgq.SessionBinding, bool, error) {
	return msgq.SessionBinding{}, false, nil
}
func (independentSessionStore) Refresh(context.Context, msgq.SessionBinding) (bool, error) {
	return true, nil
}
func (independentSessionStore) Unbind(context.Context, msgq.SessionBinding) (bool, error) {
	return true, nil
}

// independentIOTrace 只为测试保存事件，不在底层读写期间持锁或同步输出日志。
type independentIOTrace struct {
	mu     sync.Mutex
	events []independentIOEvent
}
type independentIOEvent struct {
	at              time.Time
	kind, socket    string
	sid, seq, write int64
	bytes           int
	err             error
}

func (trace *independentIOTrace) record(event independentIOEvent) {
	trace.mu.Lock()
	event.at = time.Now()
	trace.events = append(trace.events, event)
	trace.mu.Unlock()
}
func (trace *independentIOTrace) dump(t *testing.T) {
	trace.mu.Lock()
	events := append([]independentIOEvent(nil), trace.events...)
	trace.mu.Unlock()
	if len(events) == 0 {
		return
	}
	for _, event := range events {
		t.Logf("TRACE +%s %s socket=%s sid=%d seq=%d write=%d bytes=%d err=%v", event.at.Sub(events[0].at), event.kind, event.socket, event.sid, event.seq, event.write, event.bytes, event.err)
	}
}
