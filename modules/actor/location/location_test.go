package location

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/dobyte/due/v2/cluster"
	dueerrors "github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/registry"
)

// 只模拟 Due 接口契约，缓存关闭与真实 Redis 的衔接由集成用例覆盖。
type fixture struct {
	registry.Discovery
	mu        sync.Mutex
	owner     string
	cached    string
	alive     map[string]bool
	exits     map[string]bool
	lists     int
	unbindErr error
}

func (f *fixture) LocateNode(context.Context, int64, string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cached != "" {
		return f.cached, nil
	}
	if f.owner == "" {
		return "", dueerrors.ErrNotFoundUserLocation
	}
	f.cached = f.owner
	return f.cached, nil
}
func (f *fixture) HasNode(nid string) bool { f.mu.Lock(); defer f.mu.Unlock(); return f.alive[nid] }
func (f *fixture) UnbindNode(_ context.Context, _ int64, args ...string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unbindErr != nil {
		return f.unbindErr
	}
	nid := args[1]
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
	if f.owner == "" {
		f.owner = nid
	}
	return f.owner, nil
}
func (f *fixture) Services(context.Context, string) ([]*registry.ServiceInstance, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lists++
	return []*registry.ServiceInstance{{ID: "b", Alias: "game", State: cluster.Work.String()}, {ID: "other", Alias: "world", State: cluster.Work.String()}}, nil
}
func (f *fixture) Confirm(_ context.Context, nid string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.exits[nid] = true
	return nil
}
func (f *fixture) Confirmed(_ context.Context, nid string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.exits[nid], nil
}

// Bindings 的固定参数与 Proxy 的可变参数不同，投影仅用于测试。
type bindings struct{ f *fixture }

func (b bindings) LocateNode(context.Context, int64, string) (string, error) {
	// 原生 Locator 返回权威值，未绑定时返回空字符串。缓存只属于 View。
	b.f.mu.Lock()
	defer b.f.mu.Unlock()
	return b.f.owner, nil
}
func (b bindings) BindNodeIfAbsent(ctx context.Context, id int64, name, nid string) (string, error) {
	return b.f.BindNodeIfAbsent(ctx, id, name, nid)
}
func (b bindings) UnbindNode(ctx context.Context, id int64, name, nid string) error {
	return b.f.UnbindNode(ctx, id, name, nid)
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
		t.Fatal("热查询重复列出 Registry")
	}
}
func TestResolveRetirementRequiresConfirmation(t *testing.T) {
	f, r := setup()
	f.owner = "a"
	for range 3 {
		if _, err := r.Resolve(t.Context(), 1001, "game", true); !errors.Is(err, dueerrors.ErrNotFoundEndpoint) {
			t.Fatal(err)
		}
	}
	if f.owner != "a" {
		t.Fatal("仅凭失联改派")
	}
	f.exits["a"] = true
	if _, err := r.Resolve(t.Context(), 1001, "game", false); !errors.Is(err, dueerrors.ErrNotFoundUserLocation) {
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
func TestResolveCleanupFailureDoesNotRebind(t *testing.T) {
	f, r := setup()
	f.owner = "a"
	f.exits["a"] = true
	f.unbindErr = errors.New("Redis unavailable")
	if _, err := r.Resolve(t.Context(), 1001, "game", true); !errors.Is(err, f.unbindErr) {
		t.Fatal(err)
	}
	if f.owner != "a" || f.lists != 0 {
		t.Fatal("清理失败后仍建立新归属")
	}
}

type candidateDiscovery struct {
	registry.Discovery
	members      []*registry.ServiceInstance
	beforeReturn func()
}

func (d candidateDiscovery) Services(context.Context, string) ([]*registry.ServiceInstance, error) {
	if d.beforeReturn != nil {
		d.beforeReturn()
	}
	return d.members, nil
}

// 新绑定只从对应逻辑服务的 Work 节点选择；已有绑定不随候选变化漂移。
func TestResolveServiceCandidates(t *testing.T) {
	for _, state := range []cluster.State{cluster.Work, cluster.Busy, cluster.Hang} {
		t.Run(state.String(), func(t *testing.T) {
			f, r := setup()
			r.Discovery = candidateDiscovery{members: []*registry.ServiceInstance{
				{ID: "b", Alias: "game", State: state.String()},
				{ID: "other", Alias: "pvp", State: cluster.Work.String()},
			}}
			nid, err := r.Resolve(t.Context(), 1001, "game", true)
			if state == cluster.Work {
				if err != nil || nid != "b" {
					t.Fatal(nid, err)
				}
				r.Discovery = candidateDiscovery{}
				if nid, err := r.Resolve(t.Context(), 1001, "game", true); err != nil || nid != "b" {
					t.Fatal("候选变化改写归属", nid, err)
				}
			} else if !errors.Is(err, dueerrors.ErrNotFoundEndpoint) || f.owner != "" {
				t.Fatal("非 Work 节点成为新宿主", nid, err)
			}
		})
	}
	_, r := setup()
	r.Discovery = candidateDiscovery{}
	if _, err := r.Resolve(t.Context(), 1001, "game", true); !errors.Is(err, dueerrors.ErrNotFoundEndpoint) {
		t.Fatal("摘除后仍可新绑定", err)
	}
}
