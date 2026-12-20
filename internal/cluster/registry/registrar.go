package registry

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/ngnl47/tx/log"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// 同一成员的更新、失租重建和注销按序修改，网络等待不持有目录锁。
type registrar struct {
	registry *Registry
	key      string
	lease    clientv3.Lease
	life     context.Context
	retire   context.CancelFunc
	mu       sync.Mutex
	id       clientv3.LeaseID
	cancel   context.CancelFunc
	stopped  bool
	wg       sync.WaitGroup
	done     chan struct{}
	err      error
}

func (r *registrar) register(ctx context.Context, value string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.life.Err() != nil {
		return context.Canceled
	}
	op, cancelPut := context.WithCancel(ctx)
	stop := context.AfterFunc(r.life, cancelPut)
	id, err := r.put(op, value)
	stop()
	cancelPut()
	if err != nil {
		return err
	}
	if r.cancel != nil {
		r.cancel()
	}
	old := r.id
	r.id = id
	keep, cancel := context.WithCancel(r.life)
	r.cancel = cancel
	r.wg.Go(func() { r.keepalive(keep, id, value) })
	if old != 0 {
		r.revoke(r.life, old)
	}
	return nil
}

func (r *registrar) put(ctx context.Context, value string) (clientv3.LeaseID, error) {
	res, err := r.lease.Grant(ctx, int64(r.registry.leaseTTL.Seconds()))
	if err != nil {
		return 0, err
	}
	if _, err = r.registry.client.Put(ctx, r.key, value, clientv3.WithLease(res.ID)); err != nil {
		r.revoke(ctx, res.ID)
		return 0, err
	}
	return res.ID, nil
}

func (r *registrar) revoke(ctx context.Context, id clientv3.LeaseID) error {
	ctx, cancel := context.WithTimeout(ctx, r.registry.timeout)
	defer cancel()
	_, err := r.lease.Revoke(ctx, id)
	if err != nil {
		log.Warn("etcd revoke lease failed", "lease", id, "err", err)
	}
	return err
}

func (r *registrar) stop(ctx context.Context, remove bool) error {
	// 失租重建持有成员锁。先撤销整条续租链，使正在等待的 Grant/Put 立即返回。
	r.retire()
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		<-r.done
		return r.err
	}
	r.stopped = true
	r.done = make(chan struct{})
	r.mu.Unlock()
	defer close(r.done)
	r.wg.Wait()
	var del error
	if remove {
		_, del = r.registry.client.Delete(ctx, r.key)
		if del != nil {
			log.Warn("etcd delete member failed", "key", r.key, "err", del)
		}
	}
	if r.id == 0 {
		r.err = del
	} else if revoke := r.revoke(ctx, r.id); revoke != nil && (del != nil || !remove) {
		if del != nil {
			r.err = fmt.Errorf("delete member: %w, revoke lease: %w", del, revoke)
		} else {
			r.err = revoke
		}
	}
	if err := r.lease.Close(); err != nil {
		log.Warn("etcd close lease failed", "err", err)
	}
	return r.err
}

// 保持原有退避和重新登记语义。旧续租任务不能用过期快照覆盖新登记。
func (r *registrar) keepalive(ctx context.Context, id clientv3.LeaseID, value string) {
	delay := minRetryDelay
	for {
		start := time.Now()
		ch, err := r.lease.KeepAlive(ctx, id)
		if err == nil {
			for open := true; open; {
				select {
				case <-ctx.Done():
					return
				case _, open = <-ch:
				}
			}
			if time.Since(start) >= stableDuration {
				delay = minRetryDelay
			} else {
				delay = min(2*delay, maxRetryDelay)
			}
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
			r.mu.Lock()
			if ctx.Err() != nil {
				r.mu.Unlock()
				return
			}
			op, cancel := context.WithTimeout(ctx, r.registry.timeout)
			id, err = r.put(op, value)
			cancel()
			if err == nil {
				old := r.id
				r.id = id
				r.mu.Unlock()
				r.revoke(ctx, old)
				break
			}
			r.mu.Unlock()
			if ctx.Err() != nil {
				return
			}
			delay = min(delay*2, maxRetryDelay)
			log.Warn("etcd re-register failed", "key", r.key, "err", err)
		}
	}
}
