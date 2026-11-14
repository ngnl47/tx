package msgq

import (
	"container/list"
	"context"
	"errors"
	"sync/atomic"
	"time"

	txmetrics "github.com/ngnl47/tx/metrics"
)

// 等待队列由发布流的 mu 保护，pending 用于无等待者时的快路径。
type publishAdmission struct {
	pending atomic.Bool
	waiters list.List
}

type publishWaiter struct {
	ctx  context.Context
	item grpcPublishItem
	done chan struct{}
	err  error
}

// fullLocked 接管并释放 mu。等待者不占有锁；真正入队或取消由 mu 决定先后。
func (p *grpcPublishStream) fullLocked(ctx context.Context, item grpcPublishItem) error {
	a := &p.admission
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	w := publishWaiter{ctx: wait, item: item, done: make(chan struct{})}
	e := a.waiters.PushBack(&w)
	a.pending.Store(true)
	// 首次观察满到登记之间，写者可能已取出且跳过了唤醒。
	p.admitAvailableLocked()
	p.mu.Unlock()
	select {
	case <-w.done:
	case <-wait.Done():
		p.mu.Lock()
		select {
		case <-w.done:
		default:
			a.complete(e, wait.Err())
		}
		p.mu.Unlock()
	}
	return w.err
}

func (p *grpcPublishStream) spaceAvailable() {
	if a := &p.admission; a.pending.Load() {
		p.mu.Lock()
		p.admitAvailableLocked()
		p.mu.Unlock()
	}
}

func (p *grpcPublishStream) admitAvailableLocked() {
	a := &p.admission
	for e := a.waiters.Front(); e != nil; e = a.waiters.Front() {
		w := e.Value.(*publishWaiter)
		err := w.ctx.Err()
		if err == nil {
			select {
			case p.items <- w.item:
			default:
				return
			}
		}
		a.complete(e, err)
	}
}

// complete 仅在持有 mu 时调用一次；关闭 done 后等待者可读取最终结果。
func (a *publishAdmission) complete(e *list.Element, err error) {
	w := a.waiters.Remove(e).(*publishWaiter)
	if a.waiters.Len() == 0 {
		a.pending.Store(false)
	}
	w.err = err
	if errors.Is(err, context.DeadlineExceeded) {
		txmetrics.RecordPublishQueueFull()
		w.err = errors.Join(ErrPublishQueueFull, err)
	}
	close(w.done)
}
