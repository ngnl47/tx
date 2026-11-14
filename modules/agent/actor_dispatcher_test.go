package agent

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/modules/rpc"
	"github.com/ngnl47/tx/protocol"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type actorTellerFunc func(context.Context, actor.Identity, actor.Delivery) error

func (f actorTellerFunc) Tell(c context.Context, id actor.Identity, d actor.Delivery) error {
	return f(c, id, d)
}

func TestActorDispatcherBindsIdentityAndWritesStream(t *testing.T) {
	request := DispatchRequest{}
	request.Identity.RoleID = 42
	dispatch, err := NewActorDispatcher(ActorDispatcherOptions{
		Resolver: ActorDispatchResolverFunc(func(context.Context, DispatchRequest) (ActorDispatch, error) {
			return ActorDispatch{Target: actor.Identity{Type: "role", ID: "i:42"}, Delivery: actor.Delivery{}}, nil
		}),
		Teller: actorTellerFunc(func(c context.Context, id actor.Identity, d actor.Delivery) error {
			if _, ok := c.Deadline(); !ok || d.Identity.RoleID != 42 || d.Origin != actor.OriginClient || id.ID != "i:42" {
				t.Fatal("未绑定可信请求与期限")
			}
			return nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	err = dispatch.Dispatch(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
}

func TestReadFramesDropsOnlyRejectedBusinessUplink(t *testing.T) {
	// 业务路由校验返回与目标拒绝相同的原因，也必须作为连接错误返回。
	invalidCommand := lifecycle.ErrNotReady
	for _, tt := range []struct {
		name    string
		failure error
		drop    bool
	}{
		{"发送队列满", rpc.ErrTellQueueFull, true},
		{"邮箱满", actor.ErrMailboxFull, true},
		{"目标排水", actor.ErrRuntimeDraining, true},
		{"目标服务尚未开放", lifecycle.ErrNotReady, true},
		{"目标准入排水", lifecycle.ErrDraining, true},
		{"目标容量不足", actor.ErrCapacity, true},
		{"显式槽位尚未分配", discovery.ErrSlotNotFound, true},
		{"槽位已释放", discovery.ErrSlotReleased, true},
		{"归属实例不可用", discovery.ErrSlotRuntimeUnavailable, true},
		{"刷新到期且确认归属不可用", errors.Join(context.DeadlineExceeded, discovery.ErrSlotRuntimeUnavailable), true},
		{"服务实例不可用", rpc.ErrRouteUnavailable, true},
		{"远端传输不可用", status.Error(codes.Unavailable, "目标关闭"), true},
		{"调用取消", context.Canceled, false},
		{"调用超时", context.DeadlineExceeded, false},
		{"信封非法", actor.ErrInvalidDelivery, false},
		{"永久业务拒绝", actor.ErrActivationDenied, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var delivered []uint32
			dispatcher, err := NewActorDispatcher(ActorDispatcherOptions{
				Resolver: ActorDispatchResolverFunc(func(_ context.Context, req DispatchRequest) (ActorDispatch, error) {
					if req.CommandHash == 3 {
						return ActorDispatch{}, invalidCommand
					}
					return ActorDispatch{Target: actor.Identity{Type: "role", ID: "i:1"}, Delivery: actor.Delivery{CommandHash: req.CommandHash}}, nil
				}),
				Teller: actorTellerFunc(func(_ context.Context, _ actor.Identity, message actor.Delivery) error {
					delivered = append(delivered, message.CommandHash)
					if message.CommandHash == 1 {
						return tt.failure
					}
					return nil
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			// 同一物理连接依次传入被拒帧、重复 Seq、下一业务帧以及非法命令。
			transport := &initializingSessionTransport{reads: make(chan Frame, 5)}
			for _, frame := range []Frame{
				{Kind: FrameUpMsg, Seq: 1, Ack: 1, CommandHash: 1},
				{Kind: FrameUpMsg, Seq: 1, Ack: 2, CommandHash: 1},
				{Kind: FrameUpMsg, Seq: 2, Ack: 2, CommandHash: 2},
				{Kind: FrameUpMsg, Seq: 3, Ack: 2, CommandHash: 3},
				{},
			} {
				transport.reads <- frame
			}
			client := &streamOnlySessionClient{acks: make(chan int64, 4)}
			session := &activeSession{ctx: t.Context(), transport: transport, mailbox: &streamOnlyMailboxSession{client: client}}
			session.writtenDownSeq.Store(2)
			err = session.readFrames(t.Context(), &Server{dispatcher: dispatcher}, 0)
			wantErr, wantDelivered, wantAck := tt.failure, []uint32{1}, []int64{1}
			if tt.drop {
				wantErr, wantDelivered, wantAck = invalidCommand, []uint32{1, 2}, []int64{1, 2, 2, 2}
			}
			close(client.acks)
			var ack []int64
			for value := range client.acks {
				ack = append(ack, value)
			}
			if !errors.Is(err, wantErr) || !reflect.DeepEqual(delivered, wantDelivered) || !reflect.DeepEqual(ack, wantAck) {
				t.Fatalf("读帧=%v, 投递=%v, Ack=%v", err, delivered, ack)
			}
		})
	}
}

func TestAgentDrainPrecedesBusinessUplinkDrop(t *testing.T) {
	server := &Server{
		admission: lifecycle.AdmissionFunc(func() (func(), error) { return nil, lifecycle.ErrDraining }),
	}
	var up, down int64
	err := server.dispatchUpMsg(t.Context(), nil, Identity{}, Frame{Kind: FrameUpMsg, Seq: 1, Ack: 1, CommandHash: 1}, &up, &down)
	if !errors.Is(err, lifecycle.ErrDraining) || up != 0 || down != 0 {
		t.Fatalf("本机停止准入后处理了业务帧：err=%v up=%d down=%d", err, up, down)
	}
}

func TestServeTellAdmissionDeadline(t *testing.T) {
	for _, tc := range []struct {
		name          string
		cancelSession bool
		wantErr       error
		wantCalls     []uint32
	}{
		{"单帧额度到期后读取下一帧", false, ErrInvalidFrame, []uint32{1, 2}},
		{"会话取消优先于队满拒绝", true, context.Canceled, []uint32{1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var calls []uint32
			dispatcher, err := NewActorDispatcher(ActorDispatcherOptions{
				DispatchTimeout: 10 * time.Millisecond,
				Resolver: ActorDispatchResolverFunc(func(_ context.Context, r DispatchRequest) (ActorDispatch, error) {
					return ActorDispatch{Target: actor.Identity{Type: "role", ID: "i:1"}, Delivery: actor.Delivery{CommandHash: r.CommandHash}}, nil
				}),
				Teller: actorTellerFunc(func(dispatch context.Context, _ actor.Identity, d actor.Delivery) error {
					calls = append(calls, d.CommandHash)
					if d.CommandHash != 1 {
						return nil
					}
					if tc.cancelSession {
						cancel()
					}
					<-dispatch.Done()
					return errors.Join(rpc.ErrTellQueueFull, dispatch.Err())
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			server, err := NewServer(ServerOptions{
				IdentityResolver: IdentityResolverFunc(func(context.Context, AuthRequest) (AuthResult, error) {
					return AuthResult{SessionPrincipal: protocol.SessionPrincipal{RoleID: 1, SessionID: 99}}, nil
				}),
				Dispatcher:   dispatcher,
				Sessions:     sessionControlRouter{client: &streamOnlySessionClient{acks: make(chan int64, 3)}},
				ConnectionID: func() (int64, error) { return 8, nil },
			})
			if err != nil {
				t.Fatal(err)
			}
			// 预置握手、重复 Seq 和下一条业务帧，末尾用非法帧结束健康连接的读循环。
			frames := []Frame{
				{Kind: FrameHandshake, Payload: []byte("ticket")},
				{Kind: FrameUpMsg, Seq: 1, CommandHash: 1},
				{Kind: FrameUpMsg, Seq: 1, CommandHash: 1},
				{Kind: FrameUpMsg, Seq: 2, CommandHash: 2},
				{},
			}
			tr := &initializingSessionTransport{
				reads: make(chan Frame, len(frames)), writes: make(chan Frame, 1), closed: make(chan struct{}),
			}
			for _, frame := range frames {
				tr.reads <- frame
			}
			if err := server.Serve(ctx, tr); !errors.Is(err, tc.wantErr) || errors.Is(err, ErrUplinkDropped) || !reflect.DeepEqual(calls, tc.wantCalls) {
				t.Fatalf("Serve=%v，Tell 调用=%v，预期 %v、%v", err, calls, tc.wantErr, tc.wantCalls)
			}
		})
	}
}
