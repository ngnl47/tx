package link

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/rpc"
)

// GateSender 限定下行和确认命令。后者借用本实例直接声明的 rpc-client。
type GateSender interface {
	Push(context.Context, Target, Message, bool, bool) error
	Multicast(context.Context, oneway.Session, string, []int64, Message, bool, bool) (int64, error)
	Broadcast(context.Context, oneway.Session, Message, bool, bool) (int64, error)
	Publish(context.Context, string, Message, bool, bool) (int64, error)
	Subscription(context.Context, oneway.Session, string, []int64, string, bool) error
	IsOnline(context.Context, Target) (bool, error)
}

// Gates 维护 UID 定位和单向连接。确认命令仅借用所属实例的 Unary 客户端。
type Gates struct {
	peers
	directory *membership.Handle
	codec     *packet.Codec
	owners    sync.Map
	unary     rpc.Client
}

func OpenGates(ctx context.Context, r *membership.Handle, l *locator.Locator, opts Options, client rpc.Client) (*Gates, error) {
	if opts.Direction != oneway.NodeToGate {
		return nil, transport.ErrInvalidArgument
	}
	g := &Gates{directory: r, codec: opts.Codec, unary: client}
	if err := g.open(ctx, "gate", r, l, opts, g.changed); err != nil {
		return nil, err
	}
	return g, nil
}

func (g *Gates) changed(e *locator.Event) {
	switch e.Type {
	case locator.BindGate:
		g.owners.Store(e.UID, e.InsID)
	case locator.UnbindGate:
		g.owners.CompareAndDelete(e.UID, e.InsID)
	}
}

func (g *Gates) HasGate(id string) bool { return g.current.Load().byID[id] != nil }

func (g *Gates) LocateGate(ctx context.Context, uid int64) (string, error) {
	if v, ok := g.owners.Load(uid); ok {
		return v.(string), nil
	}
	id, err := g.locations.LocateGate(ctx, uid)
	if err != nil {
		return "", err
	}
	if id == "" {
		return "", ErrNotFoundUserLocation
	}
	v, _ := g.owners.LoadOrStore(uid, id)
	return v.(string), nil
}

// Target 指定 GID 时直达。只有 UID 可以省略 GID，经 Locator 间接投递。
type Target struct {
	Kind oneway.Session
	GID  string
	ID   int64
}

func validTarget(k oneway.Session, gid string) bool {
	return k == oneway.User || k == oneway.Conn && gid != ""
}

// 确认和单向两条路径共用目标范围。间接 UID 会拆成单播，不编码目标列表。
func validGroup(kind oneway.Session, gid string, ids []int64) bool {
	return validTarget(kind, gid) && len(ids) > 0 && (gid == "" || len(ids) <= oneway.MaxTargets)
}

func validChannel(name string) bool { return name != "" && len(name) <= oneway.MaxChannelBytes }

// Message 复用执行入口与客户端共用的消息值。
type Message = packet.Message

// Push 仅确认单播等待 Gate 回执。普通回复始终按原始消息的路由提交。
func (g *Gates) Push(ctx context.Context, t Target, m Message, disconnect, ack bool) error {
	if g == nil {
		return lifecycle.ErrNotReady
	}
	if !validTarget(t.Kind, t.GID) {
		return transport.ErrInvalidArgument
	}
	if ack {
		if g.unary == nil {
			return ErrRPCClientRequired
		}
		ctx, cancel := commandDeadline(ctx)
		defer cancel()
		b, err := m.Pack(g.codec)
		if err != nil {
			return err
		}
		defer b.Release()
		return g.confirmPush(ctx, t, b.Bytes(), disconnect)
	}
	id, err := g.destination(ctx, t)
	if err != nil {
		return g.submitted(err)
	}
	target := g.current.Load().byID[id]
	if target == nil {
		return g.submitted(ErrNotFoundEndpoint)
	}
	b, err := m.Pack(g.codec)
	if err != nil {
		return g.submitted(err)
	}
	return g.submitted(target.Send(ctx, oneway.Frame{Cmd: oneway.Push, Kind: t.Kind, Target: t.ID, Disconnect: disconnect, Body: b}))
}

// Multicast 对指定 Gate 发送一次批量命令。间接 UID 按独立单播处理，同一目标只提交一次。
func (g *Gates) Multicast(ctx context.Context, k oneway.Session, gid string, ids []int64, m Message, disconnect, ack bool) (int64, error) {
	if g == nil {
		return 0, lifecycle.ErrNotReady
	}
	if !validGroup(k, gid, ids) {
		return 0, transport.ErrInvalidArgument
	}
	ids = unique(ids)
	if gid != "" {
		return g.batch(ctx, gid, batch{kind: k, ids: ids}, m, disconnect, ack)
	}
	if ack {
		if g.unary == nil {
			return 0, ErrRPCClientRequired
		}
		ctx, cancel := commandDeadline(ctx)
		defer cancel()
		b, err := m.Pack(g.codec)
		if err != nil {
			return 0, err
		}
		defer b.Release()
		frame := b.Bytes()
		return distribute(ids, func(uid int64) (int64, error) {
			err := g.confirmPush(ctx, Target{Kind: k, ID: uid}, frame, disconnect)
			if err != nil {
				return 0, err
			}
			return 1, nil
		})
	}
	b, err := m.Pack(g.codec)
	if err != nil {
		return 0, g.submitted(err)
	}
	b.Share(len(ids))
	return distribute(ids, func(uid int64) (int64, error) {
		id, err := g.LocateGate(ctx, uid)
		if err != nil {
			b.Release()
			return 0, g.submitted(err)
		}
		return 0, g.send(ctx, g.current.Load().byID[id], oneway.Frame{Cmd: oneway.Push, Kind: k, Target: uid, Disconnect: disconnect, Body: b})
	})
}

func (g *Gates) Broadcast(ctx context.Context, k oneway.Session, m Message, disconnect, ack bool) (int64, error) {
	if g == nil {
		return 0, lifecycle.ErrNotReady
	}
	if k != oneway.Conn && k != oneway.User {
		return 0, transport.ErrInvalidArgument
	}
	return g.batch(ctx, "", batch{kind: k}, m, disconnect, ack)
}

func (g *Gates) Publish(ctx context.Context, channel string, m Message, disconnect, ack bool) (int64, error) {
	if g == nil {
		return 0, lifecycle.ErrNotReady
	}
	if !validChannel(channel) {
		return 0, transport.ErrInvalidArgument
	}
	return g.batch(ctx, "", batch{channel: channel}, m, disconnect, ack)
}

// 有频道即发布，指定目标集合即组播，其余为广播。调用入口已验证必填项。
type batch struct {
	kind    oneway.Session
	ids     []int64
	channel string
}

func (g *Gates) batch(ctx context.Context, gid string, op batch, m Message, disconnect, ack bool) (int64, error) {
	if ack {
		return g.confirmFanout(ctx, gid, op, m, disconnect)
	}
	view := g.current.Load()
	gates := view.gates
	if gid != "" {
		gates = []string{gid}
	}
	if len(gates) == 0 {
		return 0, nil
	}
	b, err := m.Pack(g.codec)
	if err != nil {
		return 0, g.submitted(err)
	}
	// 已知目标只需本地提交，按本次快照逐 Gate 分配所有权。慢写和握手由各自的连接代负责。
	f := oneway.Frame{Cmd: oneway.Broadcast, Kind: op.kind, Disconnect: disconnect, Body: b}
	if op.channel != "" {
		f.Cmd, f.Channel = oneway.Publish, op.channel
	} else if len(op.ids) > 0 {
		f.Cmd, f.Targets = oneway.Multicast, op.ids
	}
	b.Share(len(gates))
	var failures []error
	for _, id := range gates {
		if err := g.send(ctx, view.byID[id], f); err != nil {
			failures = append(failures, fmt.Errorf("target %s: %w", id, err))
		}
	}
	return 0, errors.Join(failures...)
}

func (g *Gates) send(ctx context.Context, target *oneway.Target, f oneway.Frame) error {
	if target == nil {
		f.Body.Release()
		return g.submitted(ErrNotFoundEndpoint)
	}
	return g.submitted(target.Send(ctx, f))
}
