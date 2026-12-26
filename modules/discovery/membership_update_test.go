package discovery

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	txetcd "github.com/ngnl47/tx/etcd"
	"github.com/ngnl47/tx/internal/discovery/membership"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
)

func publishManagedGame(t *testing.T, ctx context.Context, registry *EtcdRegistry) (*Runtime, *membership.Handle, membership.Member) {
	t.Helper()
	rt, err := newRuntimeWithRegistry(ctx, registry, "app", Instance{Services: []string{"game"}, Status: StatusStarting})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := rt.Close(stop); err != nil {
			t.Error(err)
		}
	})
	h := rt.Membership()
	t.Cleanup(func() { _ = h.Close() })
	m := membership.Member{ID: "game-a", Kind: "node", State: "work", Alias: "game", Endpoint: "oneway://127.0.0.1:9001"}
	if err := h.Prepare(m, nil); err != nil {
		t.Fatal(err)
	}
	if err := h.Register(ctx, &m); err == nil {
		t.Fatal("未公布的成员不能更新登记")
	}
	instance := Instance{ID: m.ID, ProcessID: rt.Identity().InstanceID, Services: []string{"game"}, Endpoint: "127.0.0.1:9000", EntityHost: true}
	if _, _, err := rt.Publish(ctx, []Publication{{Instance: instance, Member: h.Prepared()}}); err != nil {
		t.Fatal(err)
	}
	h.Adopt()
	return rt, h, m
}

func TestManagedMemberUpdatesPreserveRegistration(t *testing.T) {
	owner, raw, _ := newIdentityIntegrationRegistry(t, "member-update", 10*time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	rt, h, m := publishManagedGame(t, ctx, owner)
	key := owner.instanceKey(m.ID)
	read := func() (int64, map[string]any) {
		t.Helper()
		res, err := raw.Get(ctx, key)
		if err != nil || len(res.Kvs) != 1 {
			t.Fatalf("读取联合登记失败 %v，错误 %v", res, err)
		}
		var fields map[string]any
		if err := json.Unmarshal(res.Kvs[0].Value, &fields); err != nil {
			t.Fatal(err)
		}
		return res.Kvs[0].Lease, fields
	}
	lease, want := read()
	for _, key := range []string{"messaging", "weight"} {
		if _, ok := want[key]; ok {
			t.Fatalf("联合登记仍包含已退役字段 %s", key)
		}
	}
	if lease == 0 || want["entityHost"] != true || want["oneway"] != m.Endpoint || want["endpoint"] != "127.0.0.1:9000" {
		t.Fatalf("初次公布丢失租约、实体承载资格或端点 %d %+v", lease, want)
	}
	check := func(status, state string) {
		t.Helper()
		want["status"], want["state"] = status, state
		if id, got := read(); id != lease || !reflect.DeepEqual(got, want) {
			t.Fatalf("状态更新覆盖了租约或其他字段，得到 %d %+v，期望 %d %+v", id, got, lease, want)
		}
	}
	m.State = "busy"
	if err := h.Register(ctx, &m); err != nil {
		t.Fatal(err)
	}
	check("running", "busy")
	if err := rt.MarkDraining(ctx); err != nil {
		t.Fatal(err)
	}
	check("draining", "busy")
	m.State = "hang"
	if err := h.Register(ctx, &m); err != nil {
		t.Fatal(err)
	}
	if err := h.Deregister(ctx, &m); err == nil {
		t.Fatal("受管成员不能自行撤销联合登记")
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	m.State = "work"
	if err := h.Register(ctx, &m); err == nil {
		t.Fatal("句柄关闭后仍可修改联合登记")
	}
	check("draining", "hang")
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got, err := raw.Get(ctx, key); err != nil || len(got.Kvs) != 0 {
		t.Fatalf("进程撤租后仍有登记 %v，错误 %v", got, err)
	}
}

// 撤回借用时要中断本实例正在等待的更新，并等到更新回调确实退出。
func TestManagedMemberCloseWaitsForUpdate(t *testing.T) {
	entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	h := membership.Managed(NewServiceDirectory(), func(ctx context.Context, _, _ string) error {
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-release
		return ctx.Err()
	})
	m := membership.Member{ID: "game-a", Kind: "node", State: "work"}
	if err := h.Prepare(m, nil); err != nil {
		t.Fatal(err)
	}
	h.Adopt()
	m.State = "hang"
	updated, closed := make(chan error, 1), make(chan error, 1)
	go func() { updated <- h.Register(t.Context(), &m) }()
	select {
	case <-entered:
	case err := <-updated:
		t.Fatalf("未进入更新回调 %v", err)
	}
	go func() { closed <- h.Close() }()
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("归还成员句柄没有中断状态更新")
	}
	select {
	case err := <-closed:
		close(release)
		t.Fatalf("状态更新退出前提前归还了句柄 %v", err)
	default:
	}
	close(release)
	if err := <-updated; err != context.Canceled {
		t.Fatalf("更新未返回取消结果 %v", err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
}

// 旧实例已读取本代登记，在提交状态的事务前用另一租约接管同一键。
// 故意沿用相同正文，避免仅凭 ID 或内容相同便允许旧代写入。
func TestManagedMemberRejectsReplacedLease(t *testing.T) {
	owner, raw, _ := newIdentityIntegrationRegistry(t, "member-replace", 10*time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fresh, err := raw.Grant(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Revoke(ctx, fresh.ID)
	var armed atomic.Bool
	var before txetcd.KeyValue
	intercept := grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, call grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if strings.HasSuffix(method, "/Txn") && armed.Swap(false) {
			if _, err := raw.Put(ctx, before.Key, string(before.Value), clientv3.WithLease(fresh.ID)); err != nil {
				return err
			}
		}
		return call(ctx, method, req, reply, cc, opts...)
	})
	writer, err := clientv3.New(clientv3.Config{Endpoints: owner.config.Endpoints, DialTimeout: time.Second, DialOptions: []grpc.DialOption{intercept}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	client, err := txetcd.NewWithClient(writer, false)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := NewEtcdRegistryWithClient(client, owner.config)
	if err != nil {
		t.Fatal(err)
	}
	rt, h, m := publishManagedGame(t, ctx, registry)
	var found bool
	before, found, err = owner.client.Get(ctx, owner.instanceKey(m.ID))
	if err != nil || !found {
		t.Fatalf("未找到本代登记 %v", err)
	}
	armed.Store(true)
	m.State = "hang"
	if err := h.Register(ctx, &m); err == nil || armed.Load() {
		t.Fatalf("读后换租约未拒绝旧代提交 %v", err)
	}
	if err := h.Register(ctx, &m); err == nil {
		t.Fatal("读取新租约后仍允许旧实例更新成员")
	}
	if err := rt.MarkDraining(ctx); err == nil {
		t.Fatal("旧进程可以修改新租约的服务状态")
	}
	if err := h.Deregister(ctx, &m); err == nil {
		t.Fatal("旧成员可以自行撤销受管登记")
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	after, ok, err := owner.client.Get(ctx, before.Key)
	if err != nil || !ok || after.LeaseID != int64(fresh.ID) || string(after.Value) != string(before.Value) {
		t.Fatalf("旧进程更新或撤销了新代登记 %+v，错误 %v", after, err)
	}
}

func TestManagedMemberCannotRestoreLostLease(t *testing.T) {
	owner, raw, _ := newIdentityIntegrationRegistry(t, "member-lost", 10*time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	rt, h, m := publishManagedGame(t, ctx, owner)
	key := owner.instanceKey(m.ID)
	record, found, err := owner.client.Get(ctx, key)
	if err != nil || !found {
		t.Fatalf("未找到本代登记 %v", err)
	}
	if _, err := raw.Revoke(ctx, clientv3.LeaseID(record.LeaseID)); err != nil {
		t.Fatal(err)
	}
	m.State = "hang"
	if err := h.Register(ctx, &m); err == nil {
		t.Fatal("失租后仍确认成员更新")
	}
	if err := rt.MarkDraining(ctx); err == nil {
		t.Fatal("失租后仍确认摘流")
	}
	if got, err := raw.Get(ctx, key); err != nil || len(got.Kvs) != 0 {
		t.Fatalf("失租后成员登记被重建 %v，错误 %v", got, err)
	}
}
