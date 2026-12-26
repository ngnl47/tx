package gate

import (
	"sync"
	"sync/atomic"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/internal/transport/oneway"
)

// connection 与 CID 同寿命，换连接不复用句柄。同一 CID 的身份变更依次执行。
type connection struct {
	*network.Conn
	binding sync.Mutex
	topics  map[string]struct{}
}

// sessions 仅维护物理身份和未委托给 SID 的订阅。锁内不关闭连接、不执行回调或远端 I/O。
// 普通上行直接读取 Conn.UID，托管单播直接交给委托，均不访问本表。
type sessions struct {
	mu           sync.RWMutex
	conns, users map[int64]*connection
	channels     map[string]map[*connection]struct{}
	count        atomic.Int64
}

func newSessions() sessions {
	return sessions{
		conns:    make(map[int64]*connection),
		users:    make(map[int64]*connection),
		channels: make(map[string]map[*connection]struct{}),
	}
}

func validKind(kind oneway.Session) bool { return kind == oneway.Conn || kind == oneway.User }

func (s *sessions) table(kind oneway.Session) map[int64]*connection {
	if kind == oneway.Conn {
		return s.conns
	}
	return s.users
}

func (s *sessions) find(kind oneway.Session, id int64) *connection {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.table(kind)[id]
}

func (s *sessions) add(c *connection) {
	s.mu.Lock()
	s.conns[c.ID()] = c
	s.count.Add(1)
	s.mu.Unlock()
}

// remove 先从本地表摘除，再按 UID 异步清理归属。被替换的旧连接只移除自己。
func (s *sessions) remove(raw *network.Conn) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.conns[raw.ID()]
	delete(s.conns, raw.ID())
	s.count.Add(-1)
	uid := c.UID()
	if s.users[uid] == c {
		delete(s.users, uid)
	}
	for name := range c.topics {
		s.leave(c, name)
	}
	return uid
}

func (s *sessions) bind(c *connection, uid int64) (*connection, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conns[c.ID()] != c || c.State() != network.Open {
		return nil, transport.ErrNotFoundSession
	}
	old := s.users[uid]
	if c.UID() != 0 {
		if old == c {
			return nil, nil
		}
		return nil, transport.ErrNotFoundSession
	}
	if err := c.Bind(uid); err != nil {
		return nil, err
	}
	s.users[uid] = c
	return old, nil
}

func (s *sessions) unbind(c *connection, uid int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.users[uid] == c {
		delete(s.users, uid)
		_ = c.Unbind()
	}
}
