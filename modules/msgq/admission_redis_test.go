package msgq

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/storage/redis/goredis"
	redis "github.com/redis/go-redis/v9"
)

func TestRedisGateTakeoverRequiresExpiredLeaseAndExactAdmission(t *testing.T) {
	endpoint := os.Getenv("TX_REDIS_ENDPOINT")
	if endpoint == "" {
		t.Skip("设置 TX_REDIS_ENDPOINT 以验证真实 Redis")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	raw := redis.NewClient(&redis.Options{Addr: endpoint})
	defer raw.Close()
	store, err := NewRedisSessionStore(goredis.NewClient(raw), SessionRedisOptions{
		Prefix: fmt.Sprintf("tx:test:gate-takeover:%d", time.Now().UnixNano()), TTL: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	const roleID = 47
	defer raw.Del(context.Background(), store.roleKey(roleID), store.admissionKey(roleID))
	old := AdmissionRecord{TicketOrder: 9, SessionID: 21, ExpiresAt: time.Now().UTC().Add(time.Minute), Ready: true, Attached: true,
		Header: SessionHeader{RoleID: roleID, SessionID: 21, ConnectionID: 2}}
	if saved, err := store.CompareAdmission(ctx, roleID, AdmissionRecord{}, old); err != nil || !saved {
		t.Fatalf("建立旧许可: %v, %v", saved, err)
	}
	a := RoleBinding{RoleID: roleID, InstanceID: "A", Generation: "first"}
	if owner, err := store.ClaimRole(ctx, a); err != nil || owner != a {
		t.Fatalf("建立旧归属: %+v, %v", owner, err)
	}
	if err := store.ClaimExpiredGateRole(ctx, roleID, "B", old); !errors.Is(err, ErrSessionChanged) {
		t.Fatalf("租约有效时接管: %v", err)
	}
	for {
		owner, found, err := store.FindRole(ctx, roleID)
		if err != nil || (found && owner != a) {
			t.Fatalf("等待旧归属到期: %+v, %v", owner, err)
		}
		if !found {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	stale := old
	stale.Header.ConnectionID++
	if err := store.ClaimExpiredGateRole(ctx, roleID, "B", stale); !errors.Is(err, ErrSessionChanged) {
		t.Fatalf("凭错误 CID 接管: %v", err)
	}
	if record, err := store.LoadAdmission(ctx, roleID); err != nil || record != old {
		t.Fatalf("拒绝接管后旧许可变化: %+v, %v", record, err)
	}
	if err := store.ClaimExpiredGateRole(ctx, roleID, "B", old); err != nil {
		t.Fatal(err)
	}
	if owner, found, err := store.FindRole(ctx, roleID); err != nil || !found || owner.InstanceID != "B" || owner.Generation == a.Generation {
		t.Fatalf("新归属: %+v, %v", owner, err)
	}
	want := AdmissionRecord{TicketOrder: old.TicketOrder, ExpiresAt: old.ExpiresAt}
	if record, err := store.LoadAdmission(ctx, roleID); err != nil || record != want {
		t.Fatalf("退休旧接入后票据水位变化: %+v, %v", record, err)
	}
}

func TestAdmissionRedisCASRetainsUnconfirmedEvidence(t *testing.T) {
	endpoint := os.Getenv("TX_REDIS_ENDPOINT")
	if endpoint == "" {
		t.Skip("set TX_REDIS_ENDPOINT for real Redis verification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	raw := redis.NewClient(&redis.Options{Addr: endpoint})
	defer raw.Close()
	prefix := fmt.Sprintf("tx:test:admission:%d", time.Now().UnixNano())
	store, err := NewRedisSessionStore(goredis.NewClient(raw), SessionRedisOptions{Prefix: prefix, TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Del(context.Background(), store.admissionKey(47))
	var group sync.WaitGroup
	var winners atomic.Int64
	for id := int64(1); id <= 16; id++ {
		group.Go(func() {
			changed, err := store.CompareAdmission(ctx, 47, AdmissionRecord{}, AdmissionRecord{SessionID: id, TicketOrder: id, ExpiresAt: time.Now().Add(time.Minute)})
			if err != nil {
				t.Error(err)
			}
			if changed {
				winners.Add(1)
			}
		})
	}
	group.Wait()
	if winners.Load() != 1 {
		t.Fatalf("CAS winners=%d", winners.Load())
	}
	if ttl, err := raw.PTTL(ctx, store.admissionKey(47)).Result(); err != nil || ttl != -1 {
		t.Fatalf("watermark TTL=%v %v", ttl, err)
	}
	current, err := store.LoadAdmission(ctx, 47)
	if err != nil {
		t.Fatal(err)
	}
	pending := AdmissionRecord{TicketOrder: current.TicketOrder, Header: SessionHeader{RoleID: 47, SessionID: current.SessionID, ConnectionID: 1}, Attached: true}
	if changed, err := store.CompareAdmission(ctx, 47, current, pending); err != nil || !changed {
		t.Fatalf("record termination=%t %v", changed, err)
	}
	if changed, err := store.CompareAdmission(ctx, 47, current, AdmissionRecord{}); err != nil || changed {
		t.Fatalf("stale cleanup=%t %v", changed, err)
	}
	if ttl, err := raw.PTTL(ctx, store.admissionKey(47)).Result(); err != nil || ttl != -1 {
		t.Fatalf("pending evidence TTL=%v %v", ttl, err)
	}
	record, err := store.LoadAdmission(ctx, 47)
	if err != nil || !record.Attached {
		t.Fatalf("lost evidence: %+v %v", record, err)
	}
	if changed, err := store.CompareAdmission(ctx, 47, record, AdmissionRecord{TicketOrder: record.TicketOrder}); err != nil || !changed {
		t.Fatalf("confirmed cleanup=%t %v", changed, err)
	}
	record, err = store.LoadAdmission(ctx, 47)
	if err != nil || record.SessionID != 0 || record.Attached || record.TicketOrder != current.TicketOrder {
		t.Fatalf("cleanup=%+v %v", record, err)
	}
}
