package membership

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

// 发现登记保留服务名和业务端点。单向通信只取专属的 OneWay 地址。
const gameRecord = `{"id":"game","kind":"node","state":"work","oneway":"oneway://game","services":["game"],"endpoint":"game:1234","status":"running"}`

func TestDirectorySeparatesTransportFields(t *testing.T) {
	var game Member
	if err := json.Unmarshal([]byte(gameRecord), &game); err != nil {
		t.Fatal(err)
	}
	if game.Endpoint != "oneway://game" {
		t.Fatalf("通信层误用发现端点或逻辑服务名 %+v", game)
	}
}

// 订阅失效不能发布空名单。即使对账后修订未变，也要恢复先前暂停的发送资格。
func TestDirectoryInvalidationAtSameRevision(t *testing.T) {
	g := &group{r: &Handle{}, ctx: t.Context(), healthy: true, revision: 5,
		members:  map[string]*Member{"a": {ID: "a", State: "work"}},
		watchers: make(map[*Watcher]struct{})}
	w := g.fork()
	if list, err := w.Next(); err != nil || len(list) != 1 {
		t.Fatalf("初始名单 %v %v", list, err)
	}
	w.initialRevision = g.revision
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	g.invalidate()
	if list, err := nextSnapshot(t, ctx, w); !errors.Is(err, ErrDirectoryUnavailable) || list != nil {
		t.Fatalf("无效名单 %v %v", list, err)
	}
	g.healthy = true
	g.notify()
	if got := next(t, ctx, w); len(got) != 1 || got["a"] != "work" {
		t.Fatalf("恢复名单 %v", got)
	}
}

// 独立宿主公布后，旧订阅组尚未追上。新订阅者要看见最新状态，且不能改写原组。
func TestDirectoryLateSubscriberDuringWatchLag(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	raw := client(t)
	hold := &delayedWatch{Watcher: raw.Watcher, release: make(chan struct{})}
	raw.Watcher = hold
	r := backend(t, raw, "tx-late-watch-"+rand.Text())
	m := Member{Name: "node", ID: "game", State: "work", Endpoint: "oneway://game"}
	first, err := r.Watch(ctx, m.Name)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Stop()
	if got := next(t, ctx, first); len(got) != 0 {
		t.Fatal("发布前看到成员", got)
	}
	if err := Publish(ctx, []Publication{{Owner: r, Members: []Member{m}}}); err != nil {
		t.Fatal(err)
	}
	m.State = "busy"
	if err := r.Register(ctx, &m); err != nil {
		t.Fatal(err)
	}
	late, err := r.Watch(ctx, m.Name)
	if err != nil {
		t.Fatal(err)
	}
	defer late.Stop()
	if late.group != first.group {
		t.Fatal("新观察者重复启动了成员订阅")
	}
	members, err := nextSnapshot(t, ctx, late)
	if err != nil || len(members) != 1 || members[0].ID != m.ID || members[0].Endpoint != m.Endpoint || members[0].State != m.State {
		t.Fatalf("新订阅未取得最新成员 %v, %v", members, err)
	}
	select {
	case <-first.ready:
		t.Fatal("新订阅覆盖了原组快照")
	default:
	}
	close(hold.release)
	for {
		got := next(t, ctx, first)
		if got[m.ID] == "busy" {
			break
		}
		if got[m.ID] != "work" {
			t.Fatal("原订阅没有收到增量", got)
		}
	}
	// 早于或等于首份快照的增量不能再次唤醒新订阅。
	select {
	case <-late.ready:
		t.Fatal("首份快照被迟到增量覆盖")
	default:
	}
	m.State = "hang"
	if err := r.Register(ctx, &m); err != nil {
		t.Fatal(err)
	}
	for _, w := range []*Watcher{first, late} {
		if got := next(t, ctx, w); got[m.ID] != "hang" {
			t.Fatal("后续真实变更未交付", got)
		}
	}
}
