package discovery

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/internal/discovery/membership"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// 联合登记统一撤销。任一成员提前消失都不能报告摘流成功，其余成员仍需继续摘流。
func TestBatchRetirementReportsLostIdentity(t *testing.T) {
	owner, raw, _ := newIdentityIntegrationRegistry(t, "published", 10*time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	rt, err := newRuntimeWithRegistry(ctx, owner, "app", Instance{Services: []string{"gate", "game"}, Status: StatusStarting})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close(ctx)
	entry := func(id, kind string) Publication {
		return Publication{Instance: Instance{ID: id, ProcessID: rt.Identity().InstanceID, Services: []string{id}}, Member: membership.Member{ID: id, Kind: kind, State: "work"}}
	}
	entries := []Publication{entry("gate", "gate"), entry("game", "node")}
	_, rev, err := rt.Publish(ctx, entries)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = raw.Delete(ctx, owner.instanceKey("gate")); err != nil {
		t.Fatal(err)
	}
	if err = rt.MarkDraining(ctx); !errors.Is(err, ErrRuntimeIdentityLost) {
		t.Fatalf("Gate 提前消失被当作正常摘流 %v", err)
	}
	snapshot, err := owner.client.Snapshot(ctx, owner.watchPrefix())
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Values) != 1 || snapshot.Values[0].ModRevision <= rev {
		t.Fatalf("摘流未更新 Game 或复活了旧 Gate %+v", snapshot)
	}
	game, err := owner.decodeInstance(snapshot.Values[0])
	if err != nil || game.ID != "game" || game.Status != StatusDraining || game.State != "work" {
		t.Fatal(game, err)
	}
}

// 任一实例冲突时，同批其他实例不得获得工作资格，回滚不能撤销已有成员。
func TestPublicationConflictLeavesNoPartialMember(t *testing.T) {
	owner, raw, _ := newIdentityIntegrationRegistry(t, "conflict", 10*time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	rt, err := newRuntimeWithRegistry(ctx, owner, "app", Instance{Services: []string{"game", "gate"}, Status: StatusStarting})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close(ctx)
	startKey := owner.instanceKey(rt.Identity().InstanceID)
	key := owner.instanceKey("gate")
	if _, err = raw.Put(ctx, key, "existing"); err != nil {
		t.Fatal(err)
	}
	entries := []Publication{}
	for _, id := range []string{"game", "gate"} {
		entries = append(entries, Publication{Instance: Instance{ID: id, ProcessID: rt.Identity().InstanceID, Services: []string{id}}})
	}
	if _, _, err = rt.Publish(ctx, entries); err == nil {
		t.Fatal("冲突时意外公布")
	}
	if _, ok, err := owner.client.Get(ctx, owner.instanceKey("game")); err != nil || ok {
		t.Fatal("部分公布", err)
	}
	if _, err = raw.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, err = raw.Put(ctx, startKey, "changed", clientv3.WithIgnoreLease()); err != nil {
		t.Fatal(err)
	}
	if _, _, err = rt.Publish(ctx, entries); err == nil {
		t.Fatal("准备登记修订变化后仍公布")
	}
	if err = rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err = rt.Publish(ctx, entries); !errors.Is(err, ErrRegistrationDone) {
		t.Fatal("关闭后仍允许公布", err)
	}
}

// 固定 Watch 收到首份快照、尚未消费本批变更的窗口。主动输入不会等下一次 Watch。
func TestFirstRouteAfterBatchPublish(t *testing.T) {
	owner, _, _ := newIdentityIntegrationRegistry(t, "first-route", 10*time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	rt, err := newRuntimeWithRegistry(ctx, owner, "app", Instance{Services: []string{"sched", "game"}, Status: StatusStarting})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close(ctx)
	d := rt.Directory()
	peer := Instance{ID: "peer", Services: []string{"game"}, Status: StatusRunning, Endpoint: "127.0.0.1:9901"}
	if err := d.Replace([]Instance{rt.Instance(), peer}); err != nil {
		t.Fatal(err)
	}
	game := Instance{ID: "game-A", ProcessID: rt.Identity().InstanceID, Services: []string{"game"}, Endpoint: "127.0.0.1:9902"}
	sched := Instance{ID: "sched-A", ProcessID: game.ProcessID, Services: []string{"sched"}}
	_, rev, err := rt.Publish(ctx, []Publication{{Instance: game}, {Instance: sched}})
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := owner.client.Get(ctx, owner.instanceKey(game.ID)); err != nil || !found {
		t.Fatal(found, err)
	}
	got, ok := d.LookupServiceRouteInstance("game", game.ID)
	if !ok || got.Endpoint != game.Endpoint || got.Status != StatusRunning {
		t.Fatalf("etcd 已提交 revision=%d，首调找不到本批端点 %s，目录返回 %+v", rev, game.Endpoint, got)
	}
	if _, ok := d.LookupInstance(game.ProcessID); ok || len(d.RunningInstances("game")) != 2 {
		t.Fatal("残留准备登记或丢失原有实例")
	}
}

func TestDirectoryPublishedRevision(t *testing.T) {
	d := NewServiceDirectory()
	game := Instance{ID: "game", Services: []string{"game"}, Status: StatusRunning, Endpoint: "127.0.0.1:9000"}
	batch := []Instance{game}
	apply := func(revision int64, values ...Instance) {
		t.Helper()
		if err := d.replaceAt(values, revision); err != nil {
			t.Fatal(err)
		}
	}
	apply(1)
	d.adopt("process", batch, 3)
	apply(2)
	if got, ok := d.LookupRouteInstance(game.ID); !ok || got.Endpoint != game.Endpoint {
		t.Fatalf("迟到快照覆盖本批端点 %+v", got)
	}
	peer := game
	peer.ID = "other"
	apply(3, game, peer)
	if len(d.RunningInstances("game")) != 2 {
		t.Fatal("同修订的完整快照未补齐其他成员")
	}
	apply(4, peer)
	d.adopt("process", batch, 3)
	if !d.IsRetired(game.ID, game.Endpoint) {
		t.Fatal("迟到的公布恢复了已退役实例")
	}
	d.Invalidate()
	d.adopt("process", batch, 5)
	if _, ok := d.LookupRouteInstance(game.ID); ok || d.IsRetired(peer.ID, peer.Endpoint) {
		t.Fatal("局部公布恢复了失效快照")
	}
}

// 本机不启动 Watch，远端只消费 Watch，交叉验证同批公布与后续退役的目录投影。
func TestDirectoryMembersAfterPublication(t *testing.T) {
	owner, _, _ := newIdentityIntegrationRegistry(t, "members", 10*time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	rt, err := NewRuntimeWithClient(ctx, owner.client, owner.config, "app", Instance{Services: []string{"game", "sched", "gate"}, Status: StatusStarting})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close(ctx)
	local, remote := rt.Directory(), NewServiceDirectory()
	if err := local.Replace([]Instance{rt.Instance()}); err != nil {
		t.Fatal(err)
	}
	watch, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- owner.Watch(watch, remote) }()
	defer func() {
		stop()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("观察成员目录: %v", err)
		}
	}()
	await := func(ready func() bool) {
		t.Helper()
		for {
			changed := remote.Changes()
			if ready() {
				return
			}
			select {
			case <-changed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	select {
	case <-remote.Ready():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	game := Publication{
		Instance: Instance{ID: "game-a", ProcessID: rt.Identity().InstanceID, Services: []string{"game"}, EntityHost: true, Endpoint: "127.0.0.1:8000"},
		Member: membership.Member{ID: "game-a", State: "work", Alias: "game", Kind: "node", Endpoint: "oneway://127.0.0.1:9000",
			Routes: []membership.Route{{ID: 42}}, Events: []int{3}, Metadata: map[string]string{"test": "ok"}, Listeners: map[string]string{"local": ":0"}},
	}
	// 纯 Unary 的 Sched 仍能承载实体。仅有单向和 Unary 端点的 Gate 不因此获得资格。
	sched := Publication{Instance: Instance{ID: "sched-a", ProcessID: game.ProcessID, Services: []string{"sched"},
		Endpoint: "127.0.0.1:8001", State: "work", EntityHost: true}}
	gate := Publication{
		Instance: Instance{ID: "gate-a", ProcessID: game.ProcessID, Services: []string{"gate"}, Endpoint: "127.0.0.1:8002"},
		// 即使通信方带入旧的承载标记，宿主未声明也不能获得实体分配资格。
		Member: membership.Member{ID: "gate-a", State: "work", Alias: "gate", Kind: "gate", EntityHost: true, Endpoint: "oneway://127.0.0.1:9002"},
	}
	if _, _, err := rt.Publish(ctx, []Publication{game, sched, gate}); err != nil {
		t.Fatal(err)
	}
	if list, err := ReadEntityTargets(ctx, owner.client, owner.config.Prefix, "sched", ""); err != nil ||
		len(list) != 1 || !list[0].EntityHost || list[0].ID != sched.ID {
		t.Fatalf("独立观察工具找不到无单向地址的宿主 %+v %v", list, err)
	}
	await(func() bool { _, ok := remote.LookupInstance(game.ID); return ok })
	game.Member.Routes[0].ID = 99
	for _, d := range []*ServiceDirectory{local, remote} {
		for _, host := range []Publication{game, sched} {
			list, err := d.EntityTargets(ctx, host.Services[0], "")
			if err != nil || len(list) != 1 || !list[0].EntityHost || list[0].ID != host.ID || list[0].State != "work" {
				t.Fatalf("实体宿主资格丢失 %s，候选 %+v，错误 %v", host.ID, list, err)
			}
		}
		if list, err := d.EntityTargets(ctx, "gate", ""); err != nil || len(list) != 0 {
			t.Fatalf("接入实例被当成实体宿主 %+v %v", list, err)
		}
		if got, ok := d.LookupRouteInstance(game.ID); !ok || got.Endpoint != game.Instance.Endpoint {
			t.Fatalf("Unary 端点丢失 %+v", got)
		}
		for range 2 {
			list, err := d.Members("node")
			if err != nil || len(list) != 1 {
				t.Fatalf("单向目录 %+v，错误 %v", list, err)
			}
			m := list[0]
			if m.ID != game.ID || !m.EntityHost || m.Alias != "game" || m.State != "work" || m.Endpoint != game.Member.Endpoint || m.Listeners != nil ||
				len(m.Routes) != 1 || m.Routes[0].ID != 42 || len(m.Events) != 1 || m.Events[0] != 3 || m.Metadata["test"] != "ok" {
				t.Fatalf("通信目录投影不完整或被修改 %+v", m)
			}
			m.Routes[0].ID, m.Events[0], m.Metadata["test"] = 0, 0, ""
		}
	}
	if err := rt.MarkDraining(ctx); err != nil {
		t.Fatal(err)
	}
	if list, err := ReadEntityTargets(ctx, owner.client, owner.config.Prefix, "game", game.ID); err != nil ||
		len(list) != 1 || list[0].ID != game.ID || list[0].State != "hang" {
		t.Fatalf("独立观察工具误判排水中的宿主 %+v %v", list, err)
	}
	await(func() bool {
		members, err := remote.Members("node")
		return err == nil && len(members) == 1 && members[0].ID == game.ID && members[0].State == "hang"
	})
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	await(func() bool { members, err := remote.Members("node"); return err == nil && len(members) == 0 })
	local.Invalidate()
	if _, err := local.Members("node"); !errors.Is(err, membership.ErrDirectoryUnavailable) {
		t.Fatalf("失效目录误判为全部退役 %v", err)
	}
}

func TestEntityTargetsTrackOwnersAcrossReplacements(t *testing.T) {
	d := NewServiceDirectory()
	ctx := t.Context()
	host := Instance{ID: "old", Services: []string{"game"}, Endpoint: "127.0.0.1:8001", State: "work", Status: StatusRunning, EntityHost: true}
	fresh := host
	fresh.ID = "new"
	for _, change := range []func(*Instance){
		func(i *Instance) { i.State = "busy" },
		func(i *Instance) { i.State = "hang" },
		func(i *Instance) { i.Status = StatusDraining },
		func(i *Instance) { i.EntityHost = false },
		func(i *Instance) { i.Services = []string{"sched"} },
	} {
		old := host
		change(&old)
		if err := d.Replace([]Instance{old, fresh}); err != nil {
			t.Fatal(err)
		}
		list, err := d.EntityTargets(ctx, "game", host.ID)
		if err != nil || len(list) != 1 || list[0].ID != host.ID || list[0].State == "work" {
			t.Fatalf("已登记但不可分配的宿主被误判为撤销或继续接纳 %+v，%v", old, err)
		}
	}
	d.Invalidate()
	if _, err := d.EntityTargets(ctx, "game", host.ID); !errors.Is(err, membership.ErrDirectoryUnavailable) {
		t.Fatalf("目录失效误判为可以接管 %v", err)
	}
	if err := d.Replace([]Instance{fresh}); err != nil {
		t.Fatal(err)
	}
	list, err := d.EntityTargets(ctx, "game", host.ID)
	if err != nil || len(list) != 1 || list[0].ID != fresh.ID || list[0].State != "work" {
		t.Fatalf("同址换代后未提供新候选 %+v %v", list, err)
	}
}

// 目录替换和重新公布均从当前实例声明构造成员，不能复用旧值中的隐藏身份或端点。
func TestMemberProjectionAfterReplacement(t *testing.T) {
	ctx := t.Context()
	d := NewServiceDirectory()
	entry := Publication{
		Instance: Instance{ID: "old", Services: []string{"game"}, State: "work", EntityHost: true, Endpoint: "host:1000"},
		Member:   membership.Member{Kind: "node", Endpoint: "oneway://host:2000", Alias: "game"},
	}
	if err := d.Replace([]Instance{entry.record().snapshot()}); err != nil {
		t.Fatal(err)
	}
	next, ok := d.LookupInstance("old")
	if !ok {
		t.Fatal("旧身份未公布")
	}
	next.ID, next.State, next.EntityHost = "new", "hang", false
	if err := d.Replace([]Instance{next}); err != nil {
		t.Fatal(err)
	}
	got, err := d.Members("node")
	if err != nil || len(got) != 1 {
		t.Fatalf("成员 %+v，错误 %v", got, err)
	}
	if m := got[0]; m.ID != next.ID || m.State != next.State || m.EntityHost {
		t.Errorf("单向成员沿用了旧身份或状态 %+v", m)
	}
	if ids, err := d.UnaryTargets("node"); err != nil || len(ids) != 0 {
		t.Fatal(ids, err)
	}
	if owners, err := d.EntityTargets(ctx, "game", ""); err != nil || len(owners) != 0 {
		t.Fatal(owners, err)
	}
	if err := d.Replace([]Instance{(Publication{Instance: next}).record().snapshot()}); err != nil {
		t.Fatal(err)
	}
	if got, err := d.Members("node"); err != nil || len(got) != 0 {
		t.Errorf("未声明单向入口却恢复了旧端点 %v %v", got, err)
	}
}

// 受管订阅只借用现有目录。不给订阅者提供客户端，确保首次读取、失效和恢复都不回源。
func TestManagedWatchBorrowsServiceDirectory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		d := NewServiceDirectory()
		const addr = "oneway://127.0.0.1:9000"
		install := func(id string) {
			t.Helper()
			game := Publication{
				Instance: Instance{ID: id, Services: []string{"game"}, EntityHost: true, Endpoint: "127.0.0.1:8000"},
				Member:   membership.Member{ID: id, State: "work", Alias: "game", Kind: "node", Endpoint: addr},
			}
			if err := d.Replace([]Instance{game.record().snapshot()}); err != nil {
				t.Fatal(err)
			}
		}
		install("old")
		r := membership.Managed(d, nil)
		subscribe := func() *membership.Watcher {
			t.Helper()
			start, cancel := context.WithCancel(ctx)
			defer cancel()
			w, err := r.Watch(start, "node")
			if err != nil {
				t.Fatal(err)
			}
			return w
		}
		check := func(w *membership.Watcher, id string) {
			t.Helper()
			list, err := w.Next()
			if err != nil || len(list) != 1 || list[0].ID != id || list[0].Endpoint != addr {
				t.Fatalf("期望同址实例 %s，名单 %+v，错误 %v", id, list, err)
			}
		}
		first := subscribe()
		check(first, "old")
		d.Invalidate()
		if _, err := first.Next(); !errors.Is(err, membership.ErrDirectoryUnavailable) {
			t.Fatalf("目录失效仍发布名单 %v", err)
		}
		if _, err := r.Services(ctx, "node"); !errors.Is(err, membership.ErrDirectoryUnavailable) {
			t.Fatalf("目录失效仍可读取通信成员 %v", err)
		}
		if _, err := r.EntityTargets(ctx, "game", "old"); !errors.Is(err, membership.ErrDirectoryUnavailable) {
			t.Fatalf("目录失效仍可判定旧宿主资格 %v", err)
		}
		install("new")
		check(first, "new")
		second := subscribe()
		check(second, "new")

		// 两个读者均已阻塞在下一次更新。停止其中之一不影响同一实例的另一个订阅。
		wait := func(w *membership.Watcher) <-chan error {
			done := make(chan error, 1)
			go func() { _, err := w.Next(); done <- err }()
			return done
		}
		a, b := wait(first), wait(second)
		synctest.Wait()
		if len(a) != 0 || len(b) != 0 {
			t.Fatal("没有新快照时重复返回")
		}
		stop := func(close func() error, done <-chan error) {
			t.Helper()
			if err := close(); err != nil {
				t.Fatal(err)
			}
			if err := <-done; !errors.Is(err, membership.ErrWatcherStopped) {
				t.Fatalf("订阅停止后 Next 返回 %v", err)
			}
		}
		stop(first.Stop, a)
		synctest.Wait()
		if len(b) != 0 {
			t.Fatal("另一订阅被提前关闭")
		}
		stop(r.Close, b)
		if list, err := d.Members("node"); err != nil || len(list) != 1 || list[0].ID != "new" {
			t.Fatalf("借用者关闭了宿主目录 %+v %v", list, err)
		}
	})
}
