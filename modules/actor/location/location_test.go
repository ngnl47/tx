package location

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/discovery/membership"
)

// 只模拟本地视图，缓存关闭与真实 Redis 的衔接由集成用例覆盖。
type fixture struct {
	mu        sync.Mutex
	owner     string
	cached    string
	alive     map[string]bool
	exits     map[string]bool
	lists     int
	binds     int
	unbindErr error
}

func (f *fixture) LocateNode(context.Context, int64, string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cached != "" {
		return f.cached, nil
	}
	if f.owner == "" {
		return "", link.ErrNotFoundUserLocation
	}
	f.cached = f.owner
	return f.cached, nil
}
func (f *fixture) HasNode(nid string) bool { f.mu.Lock(); defer f.mu.Unlock(); return f.alive[nid] }
func (f *fixture) UnbindNode(_ context.Context, _ int64, _, nid string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unbindErr != nil {
		return f.unbindErr
	}
	if f.owner == nid {
		f.owner = ""
	}
	if f.cached == nid {
		f.cached = ""
	}
	return nil
}
func (f *fixture) BindNodeIfAbsent(_ context.Context, _ int64, _, nid string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.binds++
	if f.owner == "" {
		f.owner = nid
	}
	return f.owner, nil
}
func (f *fixture) EntityTargets(context.Context, string, string) ([]*membership.Member, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lists++
	return []*membership.Member{{ID: "b", EntityHost: true, Alias: "game", State: membership.Work.String()}, {ID: "other", EntityHost: true, Alias: "world", State: membership.Work.String()}}, nil
}
func (f *fixture) Confirmed(_ context.Context, nid string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.exits[nid], nil
}

// 区分权威查找与本地缓存读取。
type bindings struct{ *fixture }

func (b bindings) LocateNode(context.Context, int64, string) (string, error) {
	// 原生 Locator 返回权威值，未绑定时返回空字符串。缓存只属于 View。
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.owner, nil
}
func setup() (*fixture, Resources) {
	f := &fixture{alive: map[string]bool{"b": true}, exits: map[string]bool{}}
	return f, Resources{View: f, Bindings: bindings{f}, Discovery: f, Exits: f}
}
func TestResolveFirstBindingAndWarmLookup(t *testing.T) {
	f, r := setup()
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			nid, err := r.Resolve(t.Context(), 1001, "game", true)
			if err != nil || nid != "b" {
				t.Errorf("first: %s %v", nid, err)
			}
		})
	}
	wg.Wait()
	before := f.lists
	for range 3 {
		nid, err := r.Resolve(t.Context(), 1001, "game", true)
		if err != nil || nid != "b" {
			t.Fatal(nid, err)
		}
	}
	if f.lists != before {
		t.Fatal("热查询重复读取候选目录")
	}
}
func TestResolveRetirementRequiresConfirmation(t *testing.T) {
	f, r := setup()
	f.owner = "a"
	for range 3 {
		if _, err := r.Resolve(t.Context(), 1001, "game", true); !errors.Is(err, link.ErrNotFoundEndpoint) {
			t.Fatal(err)
		}
	}
	if f.owner != "a" {
		t.Fatal("仅凭失联改派")
	}
	f.exits["a"] = true
	if _, err := r.Resolve(t.Context(), 1001, "game", false); !errors.Is(err, link.ErrNotFoundUserLocation) {
		t.Fatal(err)
	}
	if f.owner != "a" {
		t.Fatal("Probe 改写绑定")
	}
	// 其他请求已将归属改为 B，但此观察方仍缓存 A；条件解绑不得清掉 B。
	f.owner = "b"
	nid, err := r.Resolve(t.Context(), 1001, "game", true)
	if err != nil || nid != "b" || f.owner != "b" {
		t.Fatal(nid, err, f.owner)
	}
}

// 正常退出证明可能早于注销。即便本地视图已看不到 A，也不能抢在权威登记撤销前换主。
func TestResolveRetirementRequiresDirectoryRemoval(t *testing.T) {
	f, r := setup()
	f.owner, f.exits["a"] = "a", true
	r.Discovery = candidateDiscovery{members: []*membership.Member{
		{ID: "a", EntityHost: true, Alias: "game", State: membership.Hang.String()},
		{ID: "b", EntityHost: true, Alias: "game", State: membership.Work.String()},
	}}
	if got, err := r.Resolve(t.Context(), 1001, "game", true); !errors.Is(err, link.ErrNotFoundEndpoint) || f.owner != "a" {
		t.Fatalf("仍有旧主登记时提前接管，返回 %q，权威归属 %q，错误 %v", got, f.owner, err)
	}
}

func TestResolveCleanupFailureDoesNotRebind(t *testing.T) {
	f, r := setup()
	f.owner = "a"
	f.exits["a"] = true
	f.unbindErr = errors.New("Redis unavailable")
	if _, err := r.Resolve(t.Context(), 1001, "game", true); !errors.Is(err, f.unbindErr) {
		t.Fatal(err)
	}
	if f.owner != "a" || f.binds != 0 {
		t.Fatal("清理失败后仍建立新归属")
	}
}

type candidateDiscovery struct {
	members      []*membership.Member
	beforeReturn func()
}

func (d candidateDiscovery) EntityTargets(context.Context, string, string) ([]*membership.Member, error) {
	if d.beforeReturn != nil {
		d.beforeReturn()
	}
	return d.members, nil
}

// 新绑定只从对应逻辑服务的 Work 节点选择；已有绑定不随候选变化漂移。
func TestResolveServiceCandidates(t *testing.T) {
	for _, state := range []membership.State{membership.Work, membership.Busy, membership.Hang} {
		t.Run(state.String(), func(t *testing.T) {
			f, r := setup()
			r.Discovery = candidateDiscovery{members: []*membership.Member{
				{ID: "b", EntityHost: true, Alias: "game", State: state.String()},
				{ID: "other", EntityHost: true, Alias: "pvp", State: membership.Work.String()},
			}}
			nid, err := r.Resolve(t.Context(), 1001, "game", true)
			if state == membership.Work {
				if err != nil || nid != "b" {
					t.Fatal(nid, err)
				}
				r.Discovery = candidateDiscovery{}
				if nid, err := r.Resolve(t.Context(), 1001, "game", true); err != nil || nid != "b" {
					t.Fatal("候选变化改写归属", nid, err)
				}
			} else if !errors.Is(err, link.ErrNotFoundEndpoint) || f.owner != "" {
				t.Fatal("非 Work 节点成为新宿主", nid, err)
			}
		})
	}
	_, r := setup()
	r.Discovery = candidateDiscovery{}
	if _, err := r.Resolve(t.Context(), 1001, "game", true); !errors.Is(err, link.ErrNotFoundEndpoint) {
		t.Fatal("摘除后仍可新绑定", err)
	}
}
