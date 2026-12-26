package gate

import (
	"context"

	"github.com/ngnl47/tx/internal/cluster/gatecmd"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/grpctarget"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// RegisterCommands 在接入实例的业务宿主上登记确认命令，复用本地会话和邮箱委托。
func (g *Gate) RegisterCommands(r grpc.ServiceRegistrar) error {
	gatecmd.RegisterCommandsServer(r, &commands{p: provider{g}})
	return nil
}

type commands struct {
	gatecmd.UnimplementedCommandsServer
	p provider
}

// 与 Hang 共用准入边界。已进入的 Bind 或 Push 仍可能登记事件或清理任务，
// Gate 关闭 Link 前必须等它们退出。回包交付由 Unary 宿主等待。
func (s *commands) begin(ctx context.Context) error {
	g := s.p.Gate
	if !grpctarget.Matches(ctx, g.opts.ID) {
		return status.Error(codes.Unavailable, "gate: target instance changed")
	}
	g.registration.Lock()
	defer g.registration.Unlock()
	if !g.accepting() {
		return status.Error(codes.Unavailable, "gate: not accepting commands")
	}
	g.tasks.Add(1)
	return nil
}

func (s *commands) Bind(ctx context.Context, in *gatecmd.Binding) (*emptypb.Empty, error) {
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	defer s.p.tasks.Done()
	return &emptypb.Empty{}, gatecmd.Failure(0, s.p.Bind(ctx, in.Cid, in.Uid))
}

func (s *commands) Subscribe(ctx context.Context, in *gatecmd.Subscription) (*emptypb.Empty, error) {
	return s.subscription(ctx, in, false)
}
func (s *commands) Unsubscribe(ctx context.Context, in *gatecmd.Subscription) (*emptypb.Empty, error) {
	return s.subscription(ctx, in, true)
}

func (s *commands) subscription(ctx context.Context, in *gatecmd.Subscription, remove bool) (*emptypb.Empty, error) {
	if len(in.Ids) == 0 || in.Channel == "" || !validTargetKind(in.Kind) {
		return nil, invalidCommand
	}
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	defer s.p.tasks.Done()
	err := s.p.subscription(ctx, SubscriptionRequest{Kind: oneway.Session(in.Kind), Targets: in.Ids, Channel: in.Channel, Unsubscribe: remove})
	return &emptypb.Empty{}, gatecmd.Failure(0, err)
}

var invalidCommand = status.Error(codes.InvalidArgument, "gate: invalid command")

func validTargetKind(k gatecmd.Kind) bool { return k == gatecmd.Kind_CONN || k == gatecmd.Kind_USER }

func (s *commands) IsOnline(ctx context.Context, in *gatecmd.Target) (*gatecmd.Online, error) {
	if !validTargetKind(in.Kind) {
		return nil, invalidCommand
	}
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	defer s.p.tasks.Done()
	online, err := s.p.IsOnline(ctx, oneway.Session(in.Kind), in.Id)
	return &gatecmd.Online{Online: online}, gatecmd.Failure(0, err)
}

func (s *commands) Push(ctx context.Context, in *gatecmd.Unicast) (*emptypb.Empty, error) {
	if !validTargetKind(in.Kind) || len(in.Frame) == 0 {
		return nil, invalidCommand
	}
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	defer s.p.tasks.Done()
	err := s.p.Push(ctx, oneway.Session(in.Kind), in.Id, in.Disconnect, buffer.Wrap(in.Frame))
	return &emptypb.Empty{}, gatecmd.Failure(0, err)
}

func (s *commands) Multicast(ctx context.Context, in *gatecmd.Batch) (*gatecmd.Receipt, error) {
	return s.batch(ctx, in, BatchMulticast)
}
func (s *commands) Broadcast(ctx context.Context, in *gatecmd.Batch) (*gatecmd.Receipt, error) {
	return s.batch(ctx, in, BatchBroadcast)
}
func (s *commands) Publish(ctx context.Context, in *gatecmd.Batch) (*gatecmd.Receipt, error) {
	return s.batch(ctx, in, BatchPublish)
}

func (s *commands) batch(ctx context.Context, in *gatecmd.Batch, op BatchOperation) (*gatecmd.Receipt, error) {
	if len(in.Frame) == 0 || op != BatchPublish && !validTargetKind(in.Kind) || op == BatchMulticast && len(in.Ids) == 0 || op == BatchPublish && in.Channel == "" {
		return nil, invalidCommand
	}
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	defer s.p.tasks.Done()
	n, err := s.p.batch(ctx, BatchPushRequest{Operation: op, Kind: oneway.Session(in.Kind), Targets: in.Ids, Channel: in.Channel, Disconnect: in.Disconnect}, buffer.Wrap(in.Frame))
	if err != nil {
		return nil, gatecmd.Failure(n, err)
	}
	return &gatecmd.Receipt{Accepted: n}, nil
}
