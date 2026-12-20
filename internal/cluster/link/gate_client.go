package link

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/internal/transport/packet"
	"golang.org/x/sync/errgroup"
)

// Gates 维护 UID 的 Gate 视图和到 Gate 的 DRPC 连接。玩家连接与 SID 邮箱由 Gate 持有。
type Gates struct {
	peers
	codec  *packet.Codec
	owners sync.Map
}

func OpenGates(ctx context.Context, r *registry.Registry, l *locator.Locator, opts drpc.ClientOptions, codec *packet.Codec) (*Gates, error) {
	if codec == nil {
		return nil, transport.ErrInvalidArgument
	}
	g := &Gates{codec: codec}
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

func (g *Gates) HasGate(id string) bool { return g.current.Load().byID[id] != "" }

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

func (g *Gates) BindGate(ctx context.Context, gid string, cid, uid int64) error {
	c, err := g.client(ctx, gid)
	if err != nil {
		return err
	}
	if err = c.Bind(ctx, cid, uid); err != nil {
		return err
	}
	g.owners.Store(uid, gid)
	return nil
}

// Target 指定 GID 时直达。只有 UID 可以省略 GID，经 Locator 间接投递。
type Target struct {
	Kind drpc.Session
	GID  string
	ID   int64
}

func validTarget(k drpc.Session, gid string) bool {
	return k == drpc.User || k == drpc.Conn && gid != ""
}

// 单次调用最多命中两个不同的 Gate。只有间接寻址且收到明确会话拒绝时才重查。
// 同址时查询和解绑沿用幂等结果，确认推送保留原拒绝。超时和断开均直接返回。
func (g *Gates) call(ctx context.Context, t Target, unchanged error, invoke func(*drpc.Client, string) error) error {
	if !validTarget(t.Kind, t.GID) {
		return transport.ErrInvalidArgument
	}
	if t.GID != "" {
		c, err := g.client(ctx, t.GID)
		if err != nil {
			return err
		}
		return invoke(c, t.GID)
	}
	var previous string
	for range 2 {
		id, err := g.LocateGate(ctx, t.ID)
		if err != nil {
			return err
		}
		if id == previous {
			return unchanged
		}
		c, err := g.client(ctx, id)
		if err != nil {
			return err
		}
		err = invoke(c, id)
		if !errors.Is(err, transport.ErrNotFoundSession) {
			return err
		}
		g.owners.CompareAndDelete(t.ID, id)
		previous = id
	}
	return transport.ErrNotFoundSession
}

func (g *Gates) UnbindGate(ctx context.Context, uid int64) error {
	return g.call(ctx, Target{Kind: drpc.User, ID: uid}, nil, func(c *drpc.Client, id string) error {
		err := c.Unbind(ctx, uid)
		if err == nil {
			g.owners.CompareAndDelete(uid, id)
		}
		return err
	})
}

func (g *Gates) Disconnect(ctx context.Context, t Target, force bool) error {
	return g.call(ctx, t, nil, func(c *drpc.Client, _ string) error { return c.Disconnect(ctx, t.Kind, t.ID, force) })
}

func (g *Gates) IsOnline(ctx context.Context, t Target) (bool, error) {
	var online bool
	err := g.call(ctx, t, nil, func(c *drpc.Client, _ string) error {
		var err error
		online, err = c.IsOnline(ctx, t.Kind, t.ID)
		return err
	})
	return online, err
}

func (g *Gates) GetIP(ctx context.Context, t Target) (string, error) {
	var ip string
	err := g.call(ctx, t, nil, func(c *drpc.Client, _ string) error {
		var err error
		ip, err = c.GetIP(ctx, t.Kind, t.ID)
		return err
	})
	return ip, err
}

// Message 的 Data 是编码方交出的只读正文。发送返回后仍可能在途，调用者不得复用底层数组。
type Message struct {
	Route, Seq int32
	Data       []byte
}

// Pack 将编码方交出的只读正文封装为 Gate 下行或 Node 内部投递帧。
func (m Message) Pack(codec *packet.Codec) (*buffer.Buffer, error) {
	var data *buffer.Buffer
	if len(m.Data) > 0 {
		data = buffer.Wrap(m.Data)
	}
	b, err := codec.PackMessage(m.Route, m.Seq, data)
	if err != nil && data != nil {
		data.Release()
	}
	return b, err
}

// Push 每次实际提交独立封装。超时只结束等待，不归还已交给写者的帧。
func (g *Gates) Push(ctx context.Context, t Target, m Message, disconnect, ack bool) error {
	return g.call(ctx, t, transport.ErrNotFoundSession, func(c *drpc.Client, _ string) error {
		b, err := m.Pack(g.codec)
		if err != nil {
			return err
		}
		return c.Push(ctx, t.Kind, t.ID, disconnect, b, ack)
	})
}

// Multicast 同 Gate 直接发送一条命令。间接组播共享只读帧，每个 UID 最多消费两份。
func (g *Gates) Multicast(ctx context.Context, k drpc.Session, gid string, ids []int64, m Message, disconnect, ack bool) (int64, error) {
	if len(ids) == 0 || !validTarget(k, gid) {
		return 0, transport.ErrInvalidArgument
	}
	if len(ids) == 1 {
		err := g.Push(ctx, Target{k, gid, ids[0]}, m, disconnect, ack)
		if ack && err == nil {
			return 1, nil
		}
		return 0, err
	}
	if gid != "" {
		c, err := g.client(ctx, gid)
		if err != nil {
			return 0, err
		}
		b, err := m.Pack(g.codec)
		if err != nil {
			return 0, err
		}
		return c.Multicast(ctx, k, ids, disconnect, b, ack)
	}
	b, err := m.Pack(g.codec)
	if err != nil {
		return 0, err
	}
	shares := 1
	if ack {
		shares = 2
	}
	b.Share(len(ids) * shares)
	group, ctx := errgroup.WithContext(ctx)
	var total atomic.Int64
	for _, id := range ids {
		group.Go(func() error {
			remaining := shares
			err := g.call(ctx, Target{k, "", id}, transport.ErrNotFoundSession, func(c *drpc.Client, _ string) error {
				remaining--
				return c.Push(ctx, k, id, disconnect, b, ack)
			})
			for range remaining {
				b.Release()
			}
			if err == nil {
				total.Add(1)
			}
			return err
		})
	}
	err = group.Wait()
	if total.Load() == 0 {
		return 0, err
	}
	if !ack {
		return 0, nil
	}
	return total.Load(), nil
}

// fanout 使用同一份成员快照计算份额并发起投递。统计命令没有正文。
func (g *Gates) fanout(ctx context.Context, m *Message, send func(context.Context, *drpc.Client, *buffer.Buffer) (int64, error)) (int64, error) {
	targets := g.current.Load().byID
	if len(targets) == 0 {
		return 0, nil
	}
	var b *buffer.Buffer
	if m != nil {
		var err error
		b, err = m.Pack(g.codec)
		if err != nil {
			return 0, err
		}
		b.Share(len(targets))
	}
	deliver := func(ctx context.Context, addr string) (int64, error) {
		c, err := g.pool.Get(ctx, addr)
		if err != nil {
			if b != nil {
				b.Release()
			}
			return 0, err
		}
		return send(ctx, c, b)
	}
	if len(targets) == 1 {
		for _, addr := range targets {
			return deliver(ctx, addr)
		}
	}
	var total atomic.Int64
	group, ctx := errgroup.WithContext(ctx)
	for _, addr := range targets {
		group.Go(func() error {
			n, err := deliver(ctx, addr)
			if err == nil {
				total.Add(n)
			}
			return err
		})
	}
	err := group.Wait()
	if total.Load() > 0 {
		return total.Load(), nil
	}
	return 0, err
}

func (g *Gates) Broadcast(ctx context.Context, k drpc.Session, m Message, disconnect, ack bool) (int64, error) {
	return g.fanout(ctx, &m, func(ctx context.Context, c *drpc.Client, b *buffer.Buffer) (int64, error) {
		return c.Broadcast(ctx, k, disconnect, b, ack)
	})
}

func (g *Gates) Publish(ctx context.Context, channel string, m Message, disconnect, ack bool) (int64, error) {
	return g.fanout(ctx, &m, func(ctx context.Context, c *drpc.Client, b *buffer.Buffer) (int64, error) {
		return c.Publish(ctx, channel, disconnect, b, ack)
	})
}

func (g *Gates) Stat(ctx context.Context, k drpc.Session) (int64, error) {
	return g.fanout(ctx, nil, func(ctx context.Context, c *drpc.Client, _ *buffer.Buffer) (int64, error) {
		return c.Stat(ctx, k)
	})
}

// Subscription 对同一 Gate 批量提交，间接寻址逐个 UID 操作。订阅失败不重投。
func (g *Gates) Subscription(ctx context.Context, k drpc.Session, gid string, ids []int64, channel string, subscribe bool) error {
	if len(ids) == 0 || !validTarget(k, gid) {
		return transport.ErrInvalidArgument
	}
	send := func(ctx context.Context, id string, targets []int64) error {
		c, err := g.client(ctx, id)
		if err != nil {
			return err
		}
		if subscribe {
			return c.Subscribe(ctx, k, targets, channel)
		}
		return c.Unsubscribe(ctx, k, targets, channel)
	}
	if gid != "" {
		return send(ctx, gid, ids)
	}
	group, ctx := errgroup.WithContext(ctx)
	for _, uid := range ids {
		group.Go(func() error {
			id, err := g.LocateGate(ctx, uid)
			if err != nil {
				return err
			}
			return send(ctx, id, []int64{uid})
		})
	}
	return group.Wait()
}
