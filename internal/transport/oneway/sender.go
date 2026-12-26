package oneway

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/packet"
)

var (
	// ErrFull 表示所选槽无可用帧数或字节额度，本次未接纳。
	ErrFull = errors.New("oneway: send slot full")
	// ErrDirectoryUnavailable 表示目录失效，需要等有效快照恢复准入。
	ErrDirectoryUnavailable = errors.New("oneway: directory unavailable")
)

// Sender 只服务本实例的一个方向。目录串行更新，热路径仅锁定所选槽。
type Sender struct {
	// OnFailure 在第一次 Update 前装配，按帧统计已接纳后未写或写入结果未知的消息。
	// 各连接代可并发调用。同步拒绝由提交方按返回值记录。
	OnFailure func(string)

	source string
	dir    Direction
	codec  *packet.Codec
	budget Budget
	dial   func(context.Context, string, string) (net.Conn, error)

	mu      sync.Mutex
	targets map[string]*Target // 包含尚未结清的退役目标，关闭后置空为 nil。
	invalid atomic.Bool
	workers sync.WaitGroup
}

// Target 是目录可直接持有的实例和地址快照。退役后不能重新启用旧句柄。
type Target struct {
	sender      *Sender
	id, address string
	route       routing
	slots       []slot
	retired     atomic.Bool
}

// slot 同时核算队列、在途批次和未归还的旧代。网络操作不持有该锁。
type slot struct {
	mu            sync.Mutex
	active        *generation
	frames, bytes int
}

// NewSender 确认静态额度能够容纳本方向的合法帧，暂不拨号。
func NewSender(source string, dir Direction, codec *packet.Codec, connections int) (*Sender, error) {
	if !validID(source) || codec == nil {
		return nil, transport.ErrInvalidArgument
	}
	b, err := NewBudget(connections, codec.BufferBytes(), dir)
	if err != nil {
		return nil, err
	}
	return &Sender{
		source: source, dir: dir, codec: codec, budget: b,
		dial:    new(net.Dialer).DialContext,
		targets: make(map[string]*Target),
	}, nil
}

// Update 只接受有效的完整目录，键为目标实例 ID，值为本方向端点。
// 先封闭失效句柄再返回新视图。摘除不等待物理连接退出。
func (s *Sender) Update(members map[string]string) map[string]*Target {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.targets == nil {
		return nil
	}
	for id, t := range s.targets {
		if members[id] != t.address {
			t.retire()
			s.forgetIdle(id)
		}
	}
	view := make(map[string]*Target, len(members))
	for id, address := range members {
		if !validID(id) || address == "" {
			continue
		}
		t := s.targets[id]
		if t != nil && !t.retired.Load() {
			view[id] = t
			continue
		}
		next := &Target{sender: s, id: id, address: address, route: newRouting()}
		if t == nil {
			next.slots = make([]slot, s.budget.Slots)
		} else {
			// 同一实例换址或重新登记，仍受尚未结清的额度约束。
			next.slots = t.slots
		}
		s.targets[id] = next
		view[id] = next
	}
	s.invalid.Store(false)
	return view
}

// Invalidate 暂停新增投递。目录暂时不可用不撤销已接纳的帧或现有连接。
func (s *Sender) Invalidate() {
	s.mu.Lock()
	s.invalid.Store(true)
	s.mu.Unlock()
}

// Send 接管一份正文，拒绝时立即归还。成功仅表示本地接纳。
// 调用方的取消只影响准入，不支配同一连接上已提交的其他消息。
func (t *Target) Send(ctx context.Context, f Frame) error {
	s := t.sender
	wire, err := EncodeFrame(s.dir, s.codec, f)
	if err != nil {
		return err
	}
	slot := &t.slots[t.route.slot(f, len(t.slots))]
	n := wire.Len()
	slot.mu.Lock()
	switch {
	case t.retired.Load():
		err = net.ErrClosed
	case s.invalid.Load():
		err = ErrDirectoryUnavailable
	case ctx.Err() != nil:
		err = ctx.Err()
	case slot.frames >= s.budget.FramesPerSlot || n > s.budget.BytesPerSlot-slot.bytes:
		err = ErrFull
	default:
		slot.frames++
		slot.bytes += n
		g := slot.active
		if g == nil {
			g = newGeneration(t, slot)
			slot.active = g
			s.workers.Go(g.run)
		}
		// 队列容量等于本槽帧上限，未归还帧数还包含已出队的帧，必有空位。
		g.queue <- wire
	}
	slot.mu.Unlock()
	if err != nil {
		wire.Release()
	}
	return err
}

// retire 与全部槽的最后一次提交同步，返回后不会再为该句柄登记新写者。
func (t *Target) retire() {
	if t.retired.Swap(true) {
		return
	}
	for i := range t.slots {
		slot := &t.slots[i]
		slot.mu.Lock()
		if g := slot.active; g != nil {
			slot.active = nil
			g.cancel()
		}
		slot.mu.Unlock()
	}
}

// forgetIdle 在目录锁内移除结清的退役目标。更早一代也可能是最后归还者。
func (s *Sender) forgetIdle(id string) {
	t := s.targets[id]
	if t == nil || !t.retired.Load() {
		return
	}
	for i := range t.slots {
		slot := &t.slots[i]
		slot.mu.Lock()
		empty := slot.frames == 0
		slot.mu.Unlock()
		if !empty {
			return
		}
	}
	delete(s.targets, id)
}

// Close 封闭全部目标并等待读写退出，包括已离开目录的旧代。
func (s *Sender) Close() {
	s.mu.Lock()
	for _, t := range s.targets {
		t.retire()
	}
	s.targets = nil
	s.mu.Unlock()
	s.workers.Wait()
}
