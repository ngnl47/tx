package server

import (
	"context"

	"github.com/ngnl47/tx/internal/framework"
	"github.com/ngnl47/tx/modules/cluster"
)

// locatorCMod 在实例配置冻结后打开定位资源，与通信监听和成员发现独立。
type locatorCMod struct {
	config cluster.Config
	owner  *cluster.LocatorOwner
}

func (m *locatorCMod) Spec() framework.CModSpec {
	return framework.CModSpec{ID: framework.CModLocator}
}

func (m *locatorCMod) Validate(framework.CModContext) error {
	return m.config.ValidateLocator()
}

func (m *locatorCMod) Start(runtime framework.CModContext) error {
	owner, err := m.config.OpenLocator(runtime.Tasks())
	m.owner = owner
	return err
}

func (m *locatorCMod) Stop(context.Context) error {
	if m.owner == nil {
		return nil
	}
	return m.owner.Close()
}
