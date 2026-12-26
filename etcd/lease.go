package etcd

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

var (
	ErrLeaseLost    = errors.New("etcd: lease lost")
	ErrLeaseStopped = errors.New("etcd: lease stopped")
)

// Lease 是由 Client 续租并报告最终状态的 etcd 租约。
type Lease struct {
	client *Client
	id     clientv3.LeaseID
	cancel context.CancelFunc
	done   chan struct{}

	mu      sync.Mutex
	doneErr error

	// 停止续租只执行一次。远端撤销失败后仍可用同一租约重试。
	doneOnce sync.Once

	revokeMu sync.Mutex
	revoked  bool
}

// Grant 创建租约并在返回前启动续租。
func (c *Client) Grant(ctx context.Context, ttl time.Duration) (*Lease, error) {
	response, err := c.raw.Grant(ctx, int64(ttl/time.Second))
	if err != nil {
		return nil, err
	}
	keepAliveCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	responses, err := c.raw.KeepAlive(keepAliveCtx, response.ID)
	if err != nil {
		cancel()
		_, _ = c.raw.Revoke(ctx, response.ID)
		return nil, err
	}
	lease := &Lease{
		client: c,
		id:     response.ID,
		cancel: cancel,
		done:   make(chan struct{}),
	}
	go lease.keepAlive(responses)
	return lease, nil
}

// ID 返回 etcd 租约编号。
func (l *Lease) ID() int64 {
	return int64(l.id)
}

// Done 在主动停止、撤销或续租丢失时关闭。
func (l *Lease) Done() <-chan struct{} {
	return l.done
}

// Err 返回租约生命周期的最终结束原因；运行期间返回 nil。
func (l *Lease) Err() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.doneErr
}

// Put 写入一个绑定当前租约的键。
func (l *Lease) Put(ctx context.Context, key string, value []byte) error {
	return l.client.Put(ctx, key, value, int64(l.id))
}

// Create 仅在键不存在时创建一个绑定当前租约的键。
func (l *Lease) Create(ctx context.Context, key string, value []byte) (KeyValue, bool, error) {
	return l.client.Create(ctx, key, value, int64(l.id))
}

// Stop 停止续租，让关联键在 TTL 后自然过期。
func (l *Lease) Stop() error {
	l.finish(ErrLeaseStopped)
	return nil
}

// Revoke 停止续租并撤销租约。远端确认租约不存在时也视为已撤销。
func (l *Lease) Revoke(ctx context.Context) error {
	l.finish(ErrLeaseStopped)
	l.revokeMu.Lock()
	defer l.revokeMu.Unlock()
	if l.revoked {
		return nil
	}
	if _, err := l.client.raw.Revoke(ctx, l.id); err != nil && !errors.Is(err, rpctypes.ErrLeaseNotFound) {
		return err
	}
	l.revoked = true
	return nil
}

func (l *Lease) keepAlive(responses <-chan *clientv3.LeaseKeepAliveResponse) {
	for range responses {
	}
	l.finish(ErrLeaseLost)
}

func (l *Lease) finish(err error) {
	l.doneOnce.Do(func() {
		l.mu.Lock()
		l.doneErr = err
		l.mu.Unlock()
		l.cancel()
		close(l.done)
	})
}

// ReplaceWithBatch 将一条准备登记原子替换为同租约的一批新键。比较准备修订和租约，
// 新键必须全部不存在。应答丢失时，只有本批不可复用的键和值才能证明提交成功。
func (l *Lease) ReplaceWithBatch(ctx context.Context, previous KeyValue, batch []KeyValue) (int64, error) {
	if len(batch) == 0 {
		return 0, errors.New("etcd: empty publication")
	}
	conditions := []clientv3.Cmp{
		clientv3.Compare(clientv3.ModRevision(previous.Key), "=", previous.ModRevision),
		clientv3.Compare(clientv3.LeaseValue(previous.Key), "=", int64(l.id)),
	}
	ops := []clientv3.Op{clientv3.OpDelete(previous.Key)}
	for _, entry := range batch {
		conditions = append(conditions, clientv3.Compare(clientv3.CreateRevision(entry.Key), "=", 0))
		ops = append(ops, clientv3.OpPut(entry.Key, string(entry.Value), clientv3.WithLease(l.id)))
	}
	if cause := context.Cause(ctx); cause != nil {
		return 0, cause
	}
	op, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	result, err := l.client.raw.Txn(op).If(conditions...).Then(ops...).Commit()
	if err == nil && result.Succeeded {
		return result.Header.Revision, nil
	}
	verify, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer stop()
	var revision int64
	for _, entry := range batch {
		got, ok, readErr := l.client.Get(verify, entry.Key)
		if readErr != nil || !ok || got.LeaseID != l.ID() || !bytes.Equal(got.Value, entry.Value) || got.CreateRevision != got.ModRevision || revision != 0 && got.ModRevision != revision {
			return 0, errors.Join(errors.New("etcd: unconfirmed batch publication"), err, readErr)
		}
		revision = got.ModRevision
	}
	return revision, nil
}
