package gate

import (
	"context"
	"errors"
	"net"
	"sync/atomic"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"golang.org/x/sync/errgroup"
)

type BatchOperation string

const (
	BatchMulticast BatchOperation = "multicast"
	BatchBroadcast BatchOperation = "broadcast"
	BatchPublish   BatchOperation = "publish"
)

type BatchPushRequest struct {
	Operation  BatchOperation
	Kind       drpc.Session
	Targets    []int64
	Channel    string
	Disconnect bool
}

type BatchRecipient struct{ CID, UID int64 }

// BatchPushResult 的接纳数可以包含短断 SID。已处理 CID 必须包含受管但拒绝的目标。
type BatchPushResult struct {
	Accepted    int64
	HandledCIDs []int64
}

type SubscriptionRequest struct {
	Kind        drpc.Session
	Targets     []int64
	Channel     string
	Unsubscribe bool
}

// Push 在查找物理连接前委托。接管或拒绝均终止分派，避免绕过 SID 邮箱。
func (p provider) Push(ctx context.Context, k drpc.Session, id int64, disconnect bool, b *buffer.Buffer) error {
	if p.current() == drpc.Shut {
		b.Release()
		return net.ErrClosed
	}
	if fn := p.opts.Hooks.Push; fn != nil {
		handled, err := fn(ctx, k, id, disconnect, b.Bytes())
		if handled || err != nil {
			b.Release()
			return err
		}
	}
	c, err := p.lookup(k, id)
	if err != nil {
		b.Release()
		if k == drpc.User && errors.Is(err, transport.ErrNotFoundSession) {
			p.tasks.Go(func() {
				l := p.bindings.lock(id)
				defer l.unlock()
				p.cleanup(id, l)
			})
		}
		return err
	}
	return send(c, b, disconnect)
}

// send 接管一份帧。关闭仅在入队成功后发起，不能把关闭结果当成发送失败重投。
func send(c *connection, b *buffer.Buffer, disconnect bool) error {
	if err := c.Push(b); err != nil {
		b.Release()
		return err
	}
	if disconnect {
		_ = c.Close(false)
	}
	return nil
}

func (p provider) Multicast(ctx context.Context, k drpc.Session, ids []int64, d bool, b *buffer.Buffer) (int64, error) {
	return p.batch(ctx, BatchPushRequest{Operation: BatchMulticast, Kind: k, Targets: ids, Disconnect: d}, b)
}

func (p provider) Broadcast(ctx context.Context, k drpc.Session, d bool, b *buffer.Buffer) (int64, error) {
	return p.batch(ctx, BatchPushRequest{Operation: BatchBroadcast, Kind: k, Disconnect: d}, b)
}

func (p provider) Publish(ctx context.Context, name string, d bool, b *buffer.Buffer) (int64, error) {
	return p.batch(ctx, BatchPushRequest{Operation: BatchPublish, Channel: name, Disconnect: d}, b)
}

func (s *sessions) recipients(r BatchPushRequest) []*connection {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var list []*connection
	switch r.Operation {
	case BatchPublish:
		members := s.channels[r.Channel]
		list = make([]*connection, 0, len(members))
		for c := range members {
			list = append(list, c)
		}
	case BatchBroadcast:
		table := s.table(r.Kind)
		list = make([]*connection, 0, len(table))
		for _, c := range table {
			list = append(list, c)
		}
	case BatchMulticast:
		table := s.table(r.Kind)
		list = make([]*connection, 0, len(r.Targets))
		for _, id := range r.Targets {
			if c := table[id]; c != nil {
				list = append(list, c)
			}
		}
	}
	return list
}

func handled(ids []int64) map[int64]bool {
	set := make(map[int64]bool, len(ids))
	for _, id := range ids {
		set[id] = true
	}
	return set
}

// batch 物理候选为空也必须调用委托。只把剩余份额交给原生发送，整批只结算一次。
func (p provider) batch(ctx context.Context, r BatchPushRequest, b *buffer.Buffer) (int64, error) {
	if p.current() == drpc.Shut {
		b.Release()
		return 0, net.ErrClosed
	}
	if r.Operation != BatchPublish && !validKind(r.Kind) {
		b.Release()
		return 0, transport.ErrInvalidArgument
	}
	list := p.sessions.recipients(r)
	var result BatchPushResult
	var err error
	if fn := p.opts.Hooks.BatchPush; fn != nil {
		candidates := make([]BatchRecipient, len(list))
		for i, c := range list {
			candidates[i] = BatchRecipient{CID: c.ID(), UID: c.UID()}
		}
		result, err = fn(ctx, r, candidates, b.Bytes())
		exclude := handled(result.HandledCIDs)
		remaining := list[:0]
		for _, c := range list {
			if !exclude[c.ID()] {
				remaining = append(remaining, c)
			}
		}
		list = remaining
	}
	n, nativeErr := sendBatch(list, b, r.Disconnect)
	n += result.Accepted
	if err == nil && nativeErr == nil {
		return n, nil
	}
	if n > 0 {
		p.failure("batch_partial")
		return n, nil
	}
	p.failure("batch")
	return 0, errors.Join(err, nativeErr)
}

func sendBatch(list []*connection, b *buffer.Buffer, disconnect bool) (int64, error) {
	switch len(list) {
	case 0:
		b.Release()
		return 0, nil
	case 1:
		if err := send(list[0], b, disconnect); err != nil {
			return 0, err
		}
		return 1, nil
	}
	b.Share(len(list))
	var group errgroup.Group
	group.SetLimit(64)
	var accepted atomic.Int64
	for _, c := range list {
		group.Go(func() error {
			err := send(c, b, disconnect)
			if err == nil {
				accepted.Add(1)
			}
			return err
		})
	}
	err := group.Wait()
	return accepted.Load(), err
}

func (p provider) Subscribe(ctx context.Context, k drpc.Session, ids []int64, name string) error {
	return p.subscription(ctx, SubscriptionRequest{Kind: k, Targets: ids, Channel: name})
}

func (p provider) Unsubscribe(ctx context.Context, k drpc.Session, ids []int64, name string) error {
	return p.subscription(ctx, SubscriptionRequest{Kind: k, Targets: ids, Channel: name, Unsubscribe: true})
}

// subscription 按请求的身份排除已接管目标，物理订阅只存到本次连接结束。
func (p provider) subscription(ctx context.Context, r SubscriptionRequest) error {
	if p.current() == drpc.Shut {
		return net.ErrClosed
	}
	if len(r.Targets) == 0 {
		return nil
	}
	if !validKind(r.Kind) {
		return transport.ErrInvalidArgument
	}
	var exclude map[int64]bool
	var err error
	if fn := p.opts.Hooks.Subscription; fn != nil {
		var ids []int64
		ids, err = fn(ctx, r)
		exclude = handled(ids)
	}
	s := &p.sessions
	s.mu.Lock()
	defer s.mu.Unlock()
	table := s.table(r.Kind)
	for _, id := range r.Targets {
		c := table[id]
		if exclude[id] || c == nil {
			continue
		}
		if r.Unsubscribe {
			s.leave(c, r.Channel)
			continue
		}
		if c.topics == nil {
			c.topics = make(map[string]struct{})
		}
		if s.channels[r.Channel] == nil {
			s.channels[r.Channel] = make(map[*connection]struct{})
		}
		s.channels[r.Channel][c] = struct{}{}
		c.topics[r.Channel] = struct{}{}
	}
	return err
}

func (s *sessions) leave(c *connection, name string) {
	delete(c.topics, name)
	members := s.channels[name]
	delete(members, c)
	if len(members) == 0 {
		delete(s.channels, name)
	}
}
