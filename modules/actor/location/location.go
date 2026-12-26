// Package location 连接 UID 目录与正常退出确认，不维护第二份成员或归属缓存。
package location

import (
	"context"
	"errors"
	"math/rand/v2"

	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/discovery/membership"
)

// Bindings 借用 Locator 的权威操作；首次绑定必须原子返回获胜 NID。
// 不授予资源关闭权，失败可能代表结果未知。
type Bindings interface {
	LocateNode(context.Context, int64, string) (string, error)
	BindNodeIfAbsent(context.Context, int64, string, string) (string, error)
	UnbindNode(context.Context, int64, string, string) error
}

// Discovery 从同一份有效成员快照读取实体承载资格。已有宿主只要仍登记就必须返回，
// 即使已停接新请求。仅当宿主缺席或尚未绑定时才提供候选。失效目录必须返回错误。
type Discovery interface {
	EntityTargets(ctx context.Context, service, owner string) ([]*membership.Member, error)
}

// Exits 只读正常退出记录。写入由完成正常收尾的宿主负责。
type Exits interface {
	Confirmed(context.Context, string) (bool, error)
}

// View 借用本地位置与成员视图。成员缺席只能说明当前无法投递，不能据此接管。
type View interface {
	LocateNode(context.Context, int64, string) (string, error)
	HasNode(string) bool
}

// Authority 向 Locator 读取权威归属，向 Discovery 核对宿主资格，不依赖本地通信视图。
type Authority struct {
	Bindings  Bindings
	Discovery Discovery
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
	members, err := a.Discovery.EntityTargets(ctx, service, owner)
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
					return "", link.ErrNotFoundEndpoint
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
		return "", link.ErrNotFoundUserLocation
	}
	return bindFirst(ctx, a.Bindings, members, uid, service)
}

// Resources 借用本实例的成员、定位和确认资源，关闭权仍属于提供者。
// View 由调用方显式提供。只公布 Unary 的宿主不在单向接收名单中，应按 Discovery 资格使用 Authority。
type Resources struct {
	View      View
	Bindings  Bindings
	Discovery Discovery
	Exits     Exits
}

func (r Resources) Validate() error {
	if r.Bindings == nil || r.Discovery == nil || r.Exits == nil {
		return errors.New("actor location: bindings, discovery and exit records are required")
	}
	return nil
}

// Resolve 优先从本地视图寻址。仅查询时不改写绑定，创建或接管必须经权威目录核验。
func (r Resources) Resolve(ctx context.Context, uid int64, service string, create bool) (string, error) {
	if r.View == nil {
		return "", errors.New("actor location: view is not bound")
	}
	owner, err := r.View.LocateNode(ctx, uid, service)
	if err != nil && !errors.Is(err, link.ErrNotFoundUserLocation) {
		return "", err
	}
	if err == nil && r.View.HasNode(owner) {
		return owner, nil
	}
	if !create {
		if err == nil {
			if err := requireExit(ctx, r.Exits, owner); err != nil {
				return "", err
			}
		}
		return "", link.ErrNotFoundUserLocation
	}
	a := Authority{Bindings: r.Bindings, Discovery: r.Discovery, Exits: r.Exits}
	owner, err = a.Resolve(ctx, uid, service, true)
	if err != nil {
		return "", err
	}
	if !r.View.HasNode(owner) {
		return "", link.ErrNotFoundEndpoint
	}
	return owner, nil
}

func requireExit(ctx context.Context, exits Exits, owner string) error {
	confirmed, err := exits.Confirmed(ctx, owner)
	if err != nil {
		return err
	}
	if !confirmed {
		return link.ErrNotFoundEndpoint
	}
	return ctx.Err()
}

func isCandidate(member *membership.Member, service string) bool {
	return member.EntityHost && member.Alias == service && member.State == membership.Work.String()
}

func bindFirst(ctx context.Context, bindings Bindings, members []*membership.Member, uid int64, service string) (string, error) {
	var candidates []string
	for _, member := range members {
		if isCandidate(member, service) {
			candidates = append(candidates, member.ID)
		}
	}
	if len(candidates) == 0 {
		return "", link.ErrNotFoundEndpoint
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	// 候选来自本次快照，实际归属以原子操作返回的获胜 NID 为准。
	return bindings.BindNodeIfAbsent(ctx, uid, service, candidates[rand.IntN(len(candidates))])
}
