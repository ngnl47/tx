package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	txetcd "github.com/ngnl47/tx/etcd"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// 复用真实 etcd，仅在测试客户端边界观察请求或插入确定的并发变更。
func interceptedSlotStore(t *testing.T, registry *EtcdRegistry, interceptor grpc.UnaryClientInterceptor) *EtcdSlotStore {
	t.Helper()
	raw, err := clientv3.New(clientv3.Config{Endpoints: registry.config.Endpoints, DialTimeout: time.Second,
		DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(interceptor)}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	client, err := txetcd.NewWithClient(raw, false)
	if err != nil {
		t.Fatal(err)
	}
	observed, err := NewEtcdRegistryWithClient(client, registry.config)
	if err != nil {
		t.Fatal(err)
	}
	return observed.Slots()
}

func TestEtcdUnlimitedSlotWritesDoNotScanDirectory(t *testing.T) {
	registry, raw, root := newIdentityIntegrationRegistry(t, "unlimited-cost", time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	putReleaseMember(t, registry, "a", StatusRunning)
	const existing, count = 1024, 32
	for batch := 0; batch < existing; batch += 128 {
		operations := make([]clientv3.Op, 0, 128)
		for index := batch; index < batch+128; index++ {
			assignment := SlotAssignment{SlotID: fmt.Sprintf("existing-%d", index), RuntimeInstanceID: "a", Generation: 1}
			payload, _ := json.Marshal(assignment)
			operations = append(operations, clientv3.OpPut(root+"/slots/"+assignment.SlotID, string(payload)))
		}
		if _, err := raw.Txn(ctx).Then(operations...).Commit(); err != nil {
			t.Fatal(err)
		}
	}
	var ranges, prefixRanges, rangeBytes, transactions atomic.Int64
	store := interceptedSlotStore(t, registry, func(ctx context.Context, method string, request, response any, connection *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
		switch request := request.(type) {
		case *etcdserverpb.RangeRequest:
			ranges.Add(1)
			if len(request.RangeEnd) != 0 {
				prefixRanges.Add(1)
			}
		case *etcdserverpb.TxnRequest:
			transactions.Add(1)
		}
		err := invoke(ctx, method, request, response, connection, options...)
		if result, ok := response.(*etcdserverpb.RangeResponse); ok && err == nil {
			rangeBytes.Add(int64(proto.Size(result)))
		}
		return err
	})
	started := time.Now()
	var group sync.WaitGroup
	for index := range count {
		group.Go(func() {
			if err := store.CreateSlot(ctx, SlotAssignment{SlotID: fmt.Sprintf("new-%d", index), RuntimeInstanceID: "a", Generation: 1}); err != nil {
				t.Error(err)
			}
		})
	}
	group.Wait()
	t.Logf("existing=%d created=%d Range=%d prefixRange=%d RangeResponseBytes=%d Txn=%d elapsed=%s", existing, count,
		ranges.Load(), prefixRanges.Load(), rangeBytes.Load(), transactions.Load(), time.Since(started))
	if prefixRanges.Load() != 0 || ranges.Load() != count || transactions.Load() != count {
		t.Fatalf("无限额不同槽位应各读一次成员并提交一次事务，不扫描目录或互相重试")
	}
	for index := range count {
		got, err := registry.Slots().ResolveSlot(ctx, fmt.Sprintf("new-%d", index))
		if err != nil || got.RuntimeInstanceID != "a" || got.Generation != 1 {
			t.Fatalf("归属未落入真实 etcd: %+v %v", got, err)
		}
	}
}

func TestEtcdUnlimitedSlotRejectsChangedMember(t *testing.T) {
	for _, change := range []string{"rewrite", "draining", "delete"} {
		t.Run(change, func(t *testing.T) {
			registry, raw, _ := newIdentityIntegrationRegistry(t, "unlimited-member-"+change, time.Second)
			putReleaseMember(t, registry, "a", StatusRunning)
			var changed atomic.Bool
			store := interceptedSlotStore(t, registry, func(ctx context.Context, method string, request, response any, connection *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
				if _, transaction := request.(*etcdserverpb.TxnRequest); transaction && changed.CompareAndSwap(false, true) {
					if change == "delete" {
						if _, err := raw.Delete(ctx, registry.instanceKey("a")); err != nil {
							return err
						}
					} else {
						status := StatusRunning
						if change == "draining" {
							status = StatusDraining
						}
						payload, _ := json.Marshal(Instance{ID: "a", Endpoint: "a:1", Services: []string{"game"}, Status: status})
						if _, err := raw.Put(ctx, registry.instanceKey("a"), string(payload)); err != nil {
							return err
						}
					}
				}
				return invoke(ctx, method, request, response, connection, options...)
			})
			err := store.CreateSlot(t.Context(), SlotAssignment{SlotID: "new", RuntimeInstanceID: "a", Generation: 1})
			if !errors.Is(err, ErrSlotConflict) && !errors.Is(err, ErrSlotRuntimeUnavailable) {
				t.Fatalf("成员在读后写前变化仍被接纳: %v", err)
			}
			if _, err := registry.Slots().ResolveSlot(t.Context(), "new"); !errors.Is(err, ErrSlotNotFound) {
				t.Fatalf("成员变化后仍写入归属: %v", err)
			}
		})
	}
}

func TestEtcdUnlimitedSlotConcurrentCreateHasOneWinner(t *testing.T) {
	registry, _, _ := newIdentityIntegrationRegistry(t, "unlimited-same-slot", time.Second)
	putReleaseMember(t, registry, "a", StatusStarting)
	store := registry.Slots()
	want := SlotAssignment{SlotID: "same", RuntimeInstanceID: "a", Generation: 1}
	var winners atomic.Int64
	var group sync.WaitGroup
	for range 16 {
		group.Go(func() {
			if err := store.CreateSlot(t.Context(), want); err == nil {
				winners.Add(1)
			} else if !errors.Is(err, ErrSlotConflict) {
				t.Error(err)
			}
		})
	}
	group.Wait()
	if got, err := store.ResolveSlot(t.Context(), want.SlotID); err != nil || got != want || winners.Load() != 1 {
		t.Fatalf("同槽创建应只有一个成功者: winners=%d assignment=%+v err=%v", winners.Load(), got, err)
	}
}

func TestEtcdSlotUnknownWriteIsNotRetried(t *testing.T) {
	for _, maximum := range []int{0, 1} {
		t.Run(fmt.Sprint(maximum), func(t *testing.T) {
			registry, _, _ := newIdentityIntegrationRegistry(t, "slot-unknown", time.Second)
			payload, _ := json.Marshal(Instance{ID: "a", Endpoint: "a:1", Services: []string{"game"}, Status: StatusStarting, MaxSlotAssignments: maximum})
			if err := registry.client.Put(t.Context(), registry.instanceKey("a"), payload, 0); err != nil {
				t.Fatal(err)
			}
			failure := errors.New("事务已提交但响应丢失")
			var transactions atomic.Int64
			store := interceptedSlotStore(t, registry, func(ctx context.Context, method string, request, response any, connection *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
				err := invoke(ctx, method, request, response, connection, options...)
				if _, transaction := request.(*etcdserverpb.TxnRequest); transaction {
					transactions.Add(1)
					if err == nil {
						return failure
					}
				}
				return err
			})
			want := SlotAssignment{SlotID: "unknown", RuntimeInstanceID: "a", Generation: 1}
			if err := store.CreateSlot(t.Context(), want); !errors.Is(err, failure) || transactions.Load() != 1 {
				t.Fatalf("未知结果被重投或覆盖: err=%v Txn=%d", err, transactions.Load())
			}
			if got, err := registry.Slots().ResolveSlot(t.Context(), want.SlotID); err != nil || got != want {
				t.Fatalf("未保留已提交归属: %+v %v", got, err)
			}
		})
	}
}
