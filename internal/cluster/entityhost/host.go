// Package entityhost 将本实例的条件绑定与执行准入、退出等待关联，不持有网络资源。
package entityhost

import (
	"context"
	"errors"
	"fmt"

	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/transport"
)

var (
	ErrBindingConflict = errors.New("entity-host: binding owned by another instance")
	ErrBindingUnknown  = errors.New("entity-host: binding result unknown")
)

// Host 只允许以本实例身份申请和条件释放归属。
type Host struct {
	engine      *actorruntime.Engine
	locator     *locator.Locator
	service, id string
	published   func() bool
}

func New(engine *actorruntime.Engine, l *locator.Locator, published func() bool) *Host {
	r := engine.View()
	return &Host{engine: engine, locator: l, service: r.Name(), id: r.ID(), published: published}
}

// BindLocal 只在本实例公布且处于 Work 时申请归属。其他实例持有时返回 ErrBindingConflict。
// 成功表示 Redis 确认归属本机。只有 created 为真且调用方仍持有该关系时才可回滚。
// ErrBindingUnknown 包含原始错误，不授权重投或清理。退出只等待本次申请及通知结束。
func (v *Host) BindLocal(ctx context.Context, uid int64) (created bool, err error) {
	n := v.engine
	if uid <= 0 {
		return false, transport.ErrInvalidArgument
	}
	if err := n.AdmitNewWork(ctx); err != nil {
		return false, err
	}
	defer n.FinishWork()
	// 先取得本地执行资格，避免在装配尚未完成时读取接收入口。
	if !v.published() {
		return false, actorruntime.ErrIllegalOperation
	}
	owner, created, err := v.locator.ClaimNode(ctx, uid, v.service, v.id)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrBindingUnknown, err)
	}
	if owner != v.id {
		return false, ErrBindingConflict
	}
	return created, nil
}

// UnbindLocal 按本实例 ID 条件释放。调用方先撤销本地关联，并串行处理同一 UID 的换代。
func (v *Host) UnbindLocal(ctx context.Context, uid int64) error {
	return v.locator.UnbindNode(ctx, uid, v.service, v.id)
}
