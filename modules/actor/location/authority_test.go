package location

import (
	"context"
	"errors"
	"testing"

	"github.com/dobyte/due/v2/cluster"
	dueerrors "github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/registry"
)

func setupAuthority() (*fixture, Authority) {
	f, r := setup()
	return f, Authority{Bindings: r.Bindings, Discovery: r.Discovery, Exits: r.Exits}
}

func TestAuthorityChecksOwnerAndService(t *testing.T) {
	f, a := setupAuthority()
	f.cached = "stale"
	if _, err := a.Resolve(t.Context(), 1, "game", false); !errors.Is(err, dueerrors.ErrNotFoundUserLocation) || f.owner != "" {
		t.Fatal("仅查询时不能创建归属", err, f.owner)
	}
	if got, err := a.Resolve(t.Context(), 1, "game", true); err != nil || got != "b" || f.owner != got {
		t.Fatal("首次绑定未采用目标服务的工作节点", got, err)
	}
	if got, err := a.Resolve(t.Context(), 1, "game", false); err != nil || got != "b" {
		t.Fatal("已有归属不应依赖位置缓存", got, err)
	}
	// 旧节点仍登记，即便已看到退出确认也不能清理绑定。
	f.exits["b"] = true
	for _, invalid := range []*registry.ServiceInstance{
		{ID: "b", Alias: "pvp", State: cluster.Work.String()},
		{ID: "b", Alias: "game", State: cluster.Busy.String()},
		{ID: "b", Alias: "game", State: cluster.Hang.String()},
		{ID: "b", Alias: "game", State: cluster.Shut.String()},
	} {
		a.Discovery = candidateDiscovery{members: []*registry.ServiceInstance{
			{ID: "other", Alias: "game", State: cluster.Work.String()}, invalid,
		}}
		if _, err := a.Resolve(t.Context(), 1, "game", true); !errors.Is(err, dueerrors.ErrNotFoundEndpoint) || f.owner != "b" {
			t.Fatal("仍登记的非工作节点或错误服务不能接纳或改派", invalid, err, f.owner)
		}
	}
}

func TestAuthorityRetirement(t *testing.T) {
	f, a := setupAuthority()
	f.owner = "a"
	if _, err := a.Resolve(t.Context(), 1, "game", true); !errors.Is(err, dueerrors.ErrNotFoundEndpoint) || f.owner != "a" {
		t.Fatal("缺少退出确认时不能解绑", err, f.owner)
	}
	f.exits["a"] = true
	f.unbindErr = errors.New("解绑失败")
	if _, err := a.Resolve(t.Context(), 1, "game", true); !errors.Is(err, f.unbindErr) || f.owner != "a" {
		t.Fatal("清理失败必须返回错误", err, f.owner)
	}
	f.unbindErr = nil
	if _, err := a.Resolve(t.Context(), 1, "game", false); !errors.Is(err, dueerrors.ErrNotFoundUserLocation) || f.owner != "" {
		t.Fatal("权威定位应清理已退出的旧归属，但不建立新归属", err, f.owner)
	}
}

func TestAuthorityUsesWinnerOutsideSnapshot(t *testing.T) {
	f, a := setupAuthority()
	f.owner, f.exits["a"] = "a", true
	a.Discovery = candidateDiscovery{
		members: []*registry.ServiceInstance{{ID: "b", Alias: "game", State: cluster.Work.String()}},
		// 另一发起方在本次读到 A 后完成条件清理和首次绑定，且看到了不同的候选。
		beforeReturn: func() { f.owner = "winner" },
	}
	if got, err := a.Resolve(t.Context(), 1, "game", true); err != nil || got != "winner" || f.owner != got {
		t.Fatal("条件解绑不得覆盖并发获胜者", got, err, f.owner)
	}
}

func TestAuthorityCanceledBeforeBinding(t *testing.T) {
	f, a := setupAuthority()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a.Discovery = candidateDiscovery{
		members:      []*registry.ServiceInstance{{ID: "b", Alias: "game", State: cluster.Work.String()}},
		beforeReturn: cancel,
	}
	if _, err := a.Resolve(ctx, 1, "game", true); !errors.Is(err, context.Canceled) || f.owner != "" {
		t.Fatal("定位期间取消仍建立了归属", err, f.owner)
	}
}
