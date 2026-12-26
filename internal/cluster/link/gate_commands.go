package link

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ngnl47/tx/internal/cluster/gatecmd"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/lifecycle"
)

var ErrRPCClientRequired = errors.New("link: Gate 确认命令需要服务直接声明 rpc-client")

// 首次定位、扇出和允许的单次纠偏共用一个操作期限。
func commandDeadline(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, 3*time.Second)
}

func (g *Gates) commands(id string) gatecmd.CommandsClient {
	return gatecmd.NewCommandsClient(g.unary.Target(id))
}

func (g *Gates) BindGate(ctx context.Context, gid string, cid, uid int64) error {
	if g.unary == nil {
		return ErrRPCClientRequired
	}
	ctx, cancel := commandDeadline(ctx)
	defer cancel()
	_, err := g.commands(gid).Bind(ctx, &gatecmd.Binding{Cid: cid, Uid: uid})
	if err != nil {
		_, err = gatecmd.Result(nil, err)
		return err
	}
	// 成功后即可按 UID 下行，无需等待位置事件回到发起方。
	g.owners.Store(uid, gid)
	return nil
}

func (g *Gates) destination(ctx context.Context, t Target) (string, error) {
	if t.GID != "" {
		return t.GID, nil
	}
	return g.LocateGate(ctx, t.ID)
}

// IsOnline 只观察 Gate 当时的物理映射。定位失败和通信失败均保留错误。
func (g *Gates) IsOnline(ctx context.Context, t Target) (bool, error) {
	if g == nil {
		return false, lifecycle.ErrNotReady
	}
	if !validTarget(t.Kind, t.GID) {
		return false, transport.ErrInvalidArgument
	}
	if g.unary == nil {
		return false, ErrRPCClientRequired
	}
	ctx, cancel := commandDeadline(ctx)
	defer cancel()
	id, err := g.destination(ctx, t)
	if err != nil {
		return false, err
	}
	reply, err := g.commands(id).IsOnline(ctx, &gatecmd.Target{Kind: gatecmd.Kind(t.Kind), Id: t.ID})
	_, err = gatecmd.Result(nil, err)
	return reply.GetOnline(), err
}

func (g *Gates) confirmPush(ctx context.Context, t Target, frame []byte, disconnect bool) error {
	id, err := g.destination(ctx, t)
	if err != nil {
		return err
	}
	req := &gatecmd.Unicast{Kind: gatecmd.Kind(t.Kind), Id: t.ID, Frame: frame, Disconnect: disconnect}
	send := func(gid string) error {
		_, err := g.commands(gid).Push(ctx, req)
		_, err = gatecmd.Result(nil, err)
		return err
	}
	err = send(id)
	if err != transport.ErrNotFoundSession || t.GID != "" {
		return err
	}
	// 只有原 Gate 明确报告会话缺失且零接纳才可重查。不能清除并发到达的新绑定。
	g.owners.CompareAndDelete(t.ID, id)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	next, locateErr := g.LocateGate(ctx, t.ID)
	if locateErr != nil {
		return locateErr
	}
	if next == id {
		return err
	}
	return send(next)
}

// 确认型组播保留原目标。广播及频道发布从发现目录取得新扇出名单，独立于单向发送器。
func (g *Gates) confirmFanout(ctx context.Context, gid string, op batch, m Message, disconnect bool) (int64, error) {
	if g.unary == nil {
		return 0, ErrRPCClientRequired
	}
	ctx, cancel := commandDeadline(ctx)
	defer cancel()
	gates := []string{gid}
	if gid == "" {
		var err error
		gates, err = g.directory.UnaryTargets(ctx, "gate")
		if err != nil || len(gates) == 0 {
			return 0, err
		}
	}
	b, err := m.Pack(g.codec)
	if err != nil {
		return 0, err
	}
	defer b.Release()
	frame := b.Bytes()
	return distribute(gates, func(id string) (int64, error) {
		return g.confirmBatch(ctx, id, op, frame, disconnect)
	})
}

func (g *Gates) confirmBatch(ctx context.Context, id string, op batch, frame []byte, disconnect bool) (int64, error) {
	c := g.commands(id)
	req := &gatecmd.Batch{Kind: gatecmd.Kind(op.kind), Ids: op.ids, Channel: op.channel, Frame: frame, Disconnect: disconnect}
	switch {
	case op.channel != "":
		return gatecmd.Result(c.Publish(ctx, req))
	case len(op.ids) > 0:
		return gatecmd.Result(c.Multicast(ctx, req))
	default:
		return gatecmd.Result(c.Broadcast(ctx, req))
	}
}

func (g *Gates) Subscription(ctx context.Context, k oneway.Session, gid string, ids []int64, channel string, subscribe bool) error {
	if g == nil {
		return lifecycle.ErrNotReady
	}
	if !validGroup(k, gid, ids) || !validChannel(channel) {
		return transport.ErrInvalidArgument
	}
	if g.unary == nil {
		return ErrRPCClientRequired
	}
	ctx, cancel := commandDeadline(ctx)
	defer cancel()
	send := func(id string, targets []int64) error {
		c := g.commands(id)
		req := &gatecmd.Subscription{Kind: gatecmd.Kind(k), Ids: targets, Channel: channel}
		var err error
		if subscribe {
			_, err = c.Subscribe(ctx, req)
		} else {
			_, err = c.Unsubscribe(ctx, req)
		}
		_, err = gatecmd.Result(nil, err)
		return err
	}
	ids = unique(ids)
	if gid != "" {
		return send(gid, ids)
	}
	_, err := distribute(ids, func(uid int64) (int64, error) {
		id, err := g.LocateGate(ctx, uid)
		if err != nil {
			return 0, err
		}
		return 0, send(id, []int64{uid})
	})
	return err
}

func unique(ids []int64) []int64 {
	if len(ids) < 2 {
		return ids
	}
	seen := make(map[int64]struct{}, len(ids))
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	return out
}

// 每个目标独立完成。错误不取消其他目标，已知接纳数也不掩盖部分拒绝或结果未知。
func distribute[T string | int64](targets []T, send func(T) (int64, error)) (int64, error) {
	if len(targets) == 1 {
		return send(targets[0])
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var total int64
	var failures []error
	for _, id := range targets {
		wg.Go(func() {
			n, err := send(id)
			mu.Lock()
			total += n
			if err != nil {
				failures = append(failures, fmt.Errorf("target %v: %w", id, err))
			}
			mu.Unlock()
		})
	}
	wg.Wait()
	return total, errors.Join(failures...)
}
