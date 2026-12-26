package membership

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ngnl47/tx/log"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// 同一成员的更新、失租重建和注销按序修改，网络等待不持有目录锁。
type registrar struct {
	registry *Handle
	key      string
	lease    clientv3.Lease
	life     context.Context
	retire   context.CancelFunc
	mu       sync.Mutex
	id       clientv3.LeaseID
	pending  clientv3.LeaseID // Put 结果不明且补偿未确认的新租约。
	cancel   context.CancelFunc
	stopKeep sync.Once
	wg       sync.WaitGroup
}

func (r *registrar) register(ctx context.Context, member *Member) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.life.Err() != nil {
		return context.Canceled
	}
	op, cancelPut := context.WithCancel(ctx)
	defer cancelPut()
	stop := context.AfterFunc(r.life, cancelPut)
	defer stop()
	data, err := json.Marshal(member)
	if err != nil {
		return err
	}
	value := string(data)
	id, err := r.put(op, value)
	if err != nil {
		return err
	}
	r.keep(id, value)
	return nil
}

// 调用方持有成员锁。首次公布和运行期更新共用同一条续租链。
func (r *registrar) keep(id clientv3.LeaseID, value string) {
	if r.cancel != nil {
		r.cancel()
	}
	old := r.id
	r.id = id
	keep, cancel := context.WithCancel(r.life)
	r.cancel = cancel
	r.wg.Go(func() { r.keepalive(keep, id, value) })
	if old != 0 {
		r.registry.revoke(r.life, old)
	}
}

func (r *registrar) put(ctx context.Context, value string) (clientv3.LeaseID, error) {
	if err := r.clearPending(ctx); err != nil {
		return 0, err
	}
	res, err := r.lease.Grant(ctx, int64(r.registry.leaseTTL.Seconds()))
	if err != nil {
		return 0, err
	}
	if _, err = r.registry.client.Put(ctx, r.key, value, clientv3.WithLease(res.ID)); err != nil {
		r.pending = res.ID
		_ = r.clearPending(ctx)
		return 0, err
	}
	return res.ID, nil
}

// Put 可能已生效或仍在途中。先撤销它使用的租约，才允许下一次更新或确认注销。
func (r *registrar) clearPending(ctx context.Context) error {
	if r.pending == 0 {
		return nil
	}
	if err := r.registry.revoke(ctx, r.pending); err != nil {
		return err
	}
	r.pending = 0
	return nil
}

func (r *Handle) revoke(ctx context.Context, id clientv3.LeaseID) error {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	_, err := r.client.Revoke(ctx, id)
	if errors.Is(err, rpctypes.ErrLeaseNotFound) {
		return nil
	}
	if err != nil {
		log.Warn("etcd revoke lease failed", "lease", id, "err", err)
	}
	return err
}

func (r *registrar) stop(ctx context.Context, remove bool) error {
	// 只停止一次续租。先取消阻塞的重建，再越过正在登记的临界区，确保不会再启动续租。
	r.stopKeep.Do(func() {
		r.retire()
		r.mu.Lock()
		r.mu.Unlock()
		r.wg.Wait()
		if err := r.lease.Close(); err != nil {
			log.Warn("etcd close lease failed", "err", err)
		}
	})
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.clearPending(ctx); err != nil {
		return err
	}
	if r.id == 0 {
		return nil
	}
	var del error
	if remove {
		// 键不存在或已换租约时，旧代已经退役。迟到的注销不能删除新代登记。
		_, del = r.registry.client.Txn(ctx).
			If(clientv3.Compare(clientv3.LeaseValue(r.key), "=", r.id)).
			Then(clientv3.OpDelete(r.key)).Commit()
		if del != nil {
			log.Warn("etcd delete member failed", "key", r.key, "err", del)
		}
	}
	if revoke := r.registry.revoke(ctx, r.id); revoke != nil {
		if !remove {
			return revoke
		}
		if del != nil {
			return fmt.Errorf("delete member: %w, revoke lease: %w", del, revoke)
		}
	}
	r.id = 0
	return nil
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
				r.registry.revoke(ctx, old)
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
