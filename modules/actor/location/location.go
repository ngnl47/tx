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

// Resources 借用共享 CMod 的集群及确认资源，关闭权仍属于提供者。
// View 由调用方提供；服务级 Node 装配后自动借用本 Node Proxy。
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

// Resolve 返回当前归属；首次缺失且 create 时才选择 work 成员进行原子绑定。
// 只有成员已摘除且正常退出确认存在时才条件解绑；不重投业务请求。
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
		confirmed, err := r.Exits.Confirmed(ctx, owner)
		if err != nil {
			return "", err
		}
		if !confirmed {
			return "", dueerrors.ErrNotFoundEndpoint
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
	var candidates []string
	for _, member := range members {
		if member.Alias == service && member.State == cluster.Work.String() {
			candidates = append(candidates, member.ID)
		}
	}
	if len(candidates) == 0 {
		return "", dueerrors.ErrNotFoundEndpoint
	}
	owner, err = r.Bindings.BindNodeIfAbsent(ctx, uid, service, candidates[rand.IntN(len(candidates))])
	if err != nil {
		return "", err
	}
	if !r.View.HasNode(owner) {
		return "", dueerrors.ErrNotFoundEndpoint
	}
	return owner, nil
}
