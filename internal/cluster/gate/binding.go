package gate

import (
	"context"
	"net"
	"sync"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/log"
)

const bindingShardNum = 256

// bindingShard 只保护锁条目的取得和回收；不在该锁内执行远端 I/O。
type bindingShard struct {
	mu      sync.Mutex
	entries map[int64]*bindingLock
	_       [48]byte
}

// bindingLock 串行化一个 ID 的控制操作；refs 由 shard.mu 保护，retained 由 mu 保护。
// 不同 UID 即便落在同一分片，也不会在等待 Locator 时互相阻塞。
type bindingLock struct {
	mu       sync.Mutex
	refs     int
	retained int
	shard    *bindingShard
	id       int64
	_        [24]byte
}

// bindingLocks 按 ID 取得控制锁；无进行中操作且无保留资格时回收条目。
// 只用于接入/解绑，不参与逐帧收发。
type bindingLocks struct {
	locks [bindingShardNum]bindingShard
}

func (l *bindingLocks) lock(id int64) *bindingLock {
	shard := &l.locks[uint64(id)&(bindingShardNum-1)]
	shard.mu.Lock()
	if shard.entries == nil {
		shard.entries = make(map[int64]*bindingLock)
	}
	entry := shard.entries[id]
	if entry == nil {
		entry = &bindingLock{shard: shard, id: id}
		shard.entries[id] = entry
	}
	entry.refs++
	shard.mu.Unlock()
	entry.mu.Lock()
	return entry
}

func (l *bindingLock) unlock() {
	l.mu.Unlock()
	l.shard.mu.Lock()
	l.refs--
	// refs 为零时没有持有或等待 mu 的调用，才可检查资格并移除条目。
	if l.refs == 0 && l.retained == 0 {
		delete(l.shard.entries, l.id)
	}
	l.shard.mu.Unlock()
}

// RetainUserBinding 在首次绑定前取得逻辑资格。短断保留，邮箱结束后释放。
// 释放失败只重试条件删除。旧释放函数不能递减同 UID 后来取得的资格。
func (g *Gate) RetainUserBinding(uid int64) (func(context.Context) error, error) {
	if uid <= 0 {
		return nil, transport.ErrInvalidArgument
	}
	l := g.bindings.lock(uid)
	defer l.unlock()
	if !g.accepting() {
		return nil, net.ErrClosed
	}
	l.retained++
	released, finished := false, false
	return func(ctx context.Context) error {
		l := g.bindings.lock(uid)
		defer l.unlock()
		if finished {
			return nil
		}
		if !released {
			l.retained--
			released = true
		}
		err := g.cleanupIfIdle(ctx, uid, l)
		finished = err == nil
		return err
	}, nil
}

func (g *Gate) cleanupIfIdle(ctx context.Context, uid int64, l *bindingLock) error {
	if l.retained != 0 || g.sessions.find(drpc.User, uid) != nil {
		return nil
	}
	return g.opts.Locator.UnbindGate(ctx, uid, g.opts.ID)
}

func (g *Gate) cleanup(uid int64, l *bindingLock) {
	ctx, cancel := context.WithTimeout(context.Background(), controlTimeout)
	defer cancel()
	if err := g.cleanupIfIdle(ctx, uid, l); err != nil {
		log.WarnContext(ctx, "清理 Gate 用户归属失败", "uid", uid, "gid", g.opts.ID, "err", err)
	}
}

// Bind 先串行修改同一 CID 的本地身份，再按 UID 串行写入位置。
// 旧连接退出、替换和回滚均核对句柄。关闭被替换的连接时不能持有 UID 锁。
func (p provider) Bind(ctx context.Context, cid, uid int64) error {
	if cid <= 0 || uid <= 0 {
		return transport.ErrInvalidArgument
	}
	c, err := p.lookup(drpc.Conn, cid)
	if err != nil {
		return err
	}
	c.binding.Lock()
	defer c.binding.Unlock()
	if prev := c.UID(); prev != 0 && prev != uid {
		if err := p.changeUser(ctx, c, prev); err != nil {
			return err
		}
	}
	old, err := p.sessions.bind(c, uid)
	if err != nil {
		return err
	}
	if old != nil {
		_ = old.Close(true)
	}

	l := p.bindings.lock(uid)
	defer l.unlock()
	if p.sessions.find(drpc.User, uid) != c {
		return transport.ErrNotFoundSession
	}
	if err := p.opts.Locator.BindGate(ctx, uid, p.opts.ID); err != nil {
		p.sessions.unbind(c, uid)
		p.cleanup(uid, l)
		return err
	}
	if p.sessions.find(drpc.User, uid) != c {
		if err := p.cleanupIfIdle(ctx, uid, l); err != nil {
			return err
		}
		return transport.ErrNotFoundSession
	}
	// 回执不等待事件执行。与断开清理共用 UID 锁，迟到任务不得为旧 CID 补发重连。
	p.tasks.Go(func() {
		l := p.bindings.lock(uid)
		defer l.unlock()
		if p.sessions.find(drpc.User, uid) == c {
			_ = p.nodes.Trigger(p.sending, drpc.Reconnected, cid, uid)
		}
	})
	return nil
}

// changeUser 不同时占用新旧 UID 锁。无保留资格时先清理旧位置，失败保留旧身份。
func (p provider) changeUser(ctx context.Context, c *connection, prev int64) error {
	l := p.bindings.lock(prev)
	defer l.unlock()
	if p.sessions.find(drpc.User, prev) != c {
		return transport.ErrNotFoundSession
	}
	if l.retained == 0 {
		if err := p.opts.Locator.UnbindGate(ctx, prev, p.opts.ID); err != nil {
			return err
		}
	}
	p.sessions.unbind(c, prev)
	return nil
}

func (p provider) Unbind(ctx context.Context, uid int64) error {
	if p.current() == drpc.Shut {
		return net.ErrClosed
	}
	if uid <= 0 {
		return transport.ErrInvalidArgument
	}
	l := p.bindings.lock(uid)
	defer l.unlock()
	c := p.sessions.find(drpc.User, uid)
	if c == nil {
		return transport.ErrNotFoundSession
	}
	p.sessions.unbind(c, uid)
	return p.cleanupIfIdle(ctx, uid, l)
}
