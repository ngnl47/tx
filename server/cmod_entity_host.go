package server

import (
	"context"
	"errors"

	core "github.com/ngnl47/tx/internal/cluster"
	"github.com/ngnl47/tx/internal/cluster/entityhost"
	"github.com/ngnl47/tx/internal/cluster/node"
	"github.com/ngnl47/tx/internal/framework"
	"github.com/ngnl47/tx/modules/discovery"
)

// EntityHost 对外仅提供本实例的条件绑定能力。服务不能签发退出证明。
type EntityHost = entityhost.Host

// entityHostCMod 让实体承载资格与正常退出证明成对出现。
// 独立宿主自行更新状态和撤销登记，联合登记由服务宿主统一交接。
type entityHostCMod struct {
	locator  *locatorCMod
	actors   *actorRuntimeCMod
	bindings *EntityHost
	receives bool
	member   *node.Node
	id       string
}

func (*entityHostCMod) Spec() framework.CModSpec {
	return framework.CModSpec{ID: framework.CModEntityHost}
}

func (m *entityHostCMod) Validate(c framework.CModContext) error {
	if !m.receives && !c.HasCMod(framework.CModDiscovery) {
		return errors.New("entity-host: 缺少发现登记")
	}
	return nil
}

func (m *entityHostCMod) Start(c framework.CModContext) error {
	m.id = c.Instance().ID
	m.bindings = entityhost.New(m.actors.engine, core.Locator(m.locator.owner.Locations), func() bool {
		if m.member != nil {
			return m.member.Published()
		}
		return c.Instance().Status == discovery.StatusRunning
	})
	return nil
}

// Hang 更新失败由通信入口统一报告，不能阻止已接纳的工作写回。
func (m *entityHostCMod) MarkDraining() {
	if m.member != nil {
		_ = m.member.Hang()
	}
}

func (m *entityHostCMod) ConfirmExit(ctx context.Context) error {
	return m.locator.owner.ConfirmExit(ctx, m.id)
}

func (m *entityHostCMod) Deregister(ctx context.Context) error {
	if m.member == nil {
		return nil
	}
	return m.member.Deregister(ctx)
}
