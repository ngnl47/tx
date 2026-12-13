// Package location 连接 Due 原生 UID 目录与正常退出确认，不维护第二份成员或归属缓存。
package location

import (
	"context"
	"errors"
	"math/rand/v2"

	"github.com/dobyte/due/v2/cluster"
	dueerrors "github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/registry"
)

// Bindings 借用 Due Locator 的权威操作；首次绑定必须原子返回获胜 NID。
// 不授予资源关闭权，失败可能代表结果未知。
type Bindings interface {
	LocateNode(context.Context, int64, string) (string, error)
	BindNodeIfAbsent(context.Context, int64, string, string) (string, error)
	UnbindNode(context.Context, int64, string, string) error
}

// Exits 只记录 NID 正常收尾事实，不保存 UID 目录；已确认的 NID 不得复用。
type Exits interface {
	Confirm(context.Context, string) error
	Confirmed(context.Context, string) (bool, error)
}

// View 借用 Due Linker 的位置与成员缓存，条件解绑同时清理旧位置缓存。
// Node 的 Proxy 原生实现此接口；tx 不保存第二份目录。
type View interface {
	LocateNode(context.Context, int64, string) (string, error)
	HasNode(string) bool
	UnbindNode(context.Context, int64, ...string) error
}

// Authority 直接向 Locator 和 Registry 核对归属，供登录准备、内部调用等不依赖本地 Node 视图的入口借用。
type Authority struct {
	Bindings  Bindings
	Discovery registry.Discovery
	Exits     Exits
}

// Resolve 只接受目标服务的工作节点。旧宿主摘除且确认正常退出后，即使不创建新归属也按旧 NID 条件清理。
func (a Authority) Resolve(ctx context.Context, uid int64, service string, create bool) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	owner, err := a.Bindings.LocateNode(ctx, uid, service)
	if err != nil {
		return "", err
	}
	members, err := a.Discovery.Services(ctx, cluster.Node.String())
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if owner != "" {
		for _, member := range members {
			if member.ID == owner {
				if !isCandidate(member, service) {
					return "", dueerrors.ErrNotFoundEndpoint
				}
				return owner, nil
			}
		}
		if err := requireExit(ctx, a.Exits, owner); err != nil {
			return "", err
		}
		if err := a.Bindings.UnbindNode(ctx, uid, service, owner); err != nil {
			return "", err
		}
	}
	if !create {
		return "", dueerrors.ErrNotFoundUserLocation
	}
	return bindFirst(ctx, a.Bindings, members, uid, service)
}

// Resources 借用共享 CMod 的集群及确认资源，关闭权仍属于提供者。
// View 由调用方显式提供，可借用本服务的 Due Node Proxy。
type Resources struct {
	View      View
	Bindings  Bindings
	Discovery registry.Discovery
	Exits     Exits
}

func (r Resources) Validate() error {
	if r.Bindings == nil || r.Discovery == nil || r.Exits == nil {
		return errors.New("actor location: bindings, discovery and exit records are required")
	}
	return nil
}

// Resolve 优先查询 Due 本地视图。仅查询时不改写绑定；允许创建时才清理已确认退出的旧归属并竞争首次绑定。
func (r Resources) Resolve(ctx context.Context, uid int64, service string, create bool) (string, error) {
	if r.View == nil {
		return "", errors.New("actor location: Due view is not bound")
	}
	owner, err := r.View.LocateNode(ctx, uid, service)
	if err != nil && !errors.Is(err, dueerrors.ErrNotFoundUserLocation) {
		return "", err
	}
	if err == nil {
		if r.View.HasNode(owner) {
			return owner, nil
		}
		if err := requireExit(ctx, r.Exits, owner); err != nil {
			return "", err
		}
		if !create {
			return "", dueerrors.ErrNotFoundUserLocation
		}
		if err := r.View.UnbindNode(ctx, uid, service, owner); err != nil {
			return "", err
		}
	}
	if !create {
		return "", dueerrors.ErrNotFoundUserLocation
	}
	members, err := r.Discovery.Services(ctx, cluster.Node.String())
	if err != nil {
		return "", err
	}
	owner, err = bindFirst(ctx, r.Bindings, members, uid, service)
	if err != nil {
		return "", err
	}
	if !r.View.HasNode(owner) {
		return "", dueerrors.ErrNotFoundEndpoint
	}
	return owner, nil
}

func requireExit(ctx context.Context, exits Exits, owner string) error {
	confirmed, err := exits.Confirmed(ctx, owner)
	if err != nil {
		return err
	}
	if !confirmed {
		return dueerrors.ErrNotFoundEndpoint
	}
	return ctx.Err()
}

func isCandidate(member *registry.ServiceInstance, service string) bool {
	return member.Alias == service && member.State == cluster.Work.String()
}

func bindFirst(ctx context.Context, bindings Bindings, members []*registry.ServiceInstance, uid int64, service string) (string, error) {
	var candidates []string
	for _, member := range members {
		if isCandidate(member, service) {
			candidates = append(candidates, member.ID)
		}
	}
	if len(candidates) == 0 {
		return "", dueerrors.ErrNotFoundEndpoint
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	// 候选来自本次快照，实际归属以原子操作返回的获胜 NID 为准。
	return bindings.BindNodeIfAbsent(ctx, uid, service, candidates[rand.IntN(len(candidates))])
}
