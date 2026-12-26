package server

import (
	"context"
	"errors"

	"github.com/ngnl47/tx/component"
	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/internal/framework"
)

// actorRuntimeCMod 独占实例的执行内核。通信入口与业务只在本实例内借用。
type actorRuntimeCMod struct {
	service   string
	unmarshal func([]byte, any) error
	engine    *actorruntime.Engine
}

func (*actorRuntimeCMod) Spec() framework.CModSpec {
	return framework.CModSpec{ID: framework.CModActorRuntime}
}

func (m *actorRuntimeCMod) Start(c framework.CModContext) error {
	m.engine = actorruntime.New(actorruntime.Options{
		ID: c.Instance().ID, Name: m.service, BindContext: c.BindService, Unmarshal: m.unmarshal,
	})
	return nil
}

func (m *actorRuntimeCMod) Open(ctx context.Context) error { return m.engine.Open(ctx) }

// 先让所有执行入口停止接纳。宿主通知服务任务退出后，再等钩子和已开工的业务退出。
func (m *actorRuntimeCMod) Quiesce(context.Context) error {
	m.engine.Quiesce()
	return nil
}

func (m *actorRuntimeCMod) WaitQuiesced(ctx context.Context) error { return m.engine.WaitQuiesced(ctx) }

func (m *actorRuntimeCMod) Stop(ctx context.Context) error {
	if m.engine == nil {
		return nil
	}
	// 装配失败可能早于 Open 和正常排水。已借出的视图也要永久封闭。
	m.engine.Quiesce()
	if err := m.engine.WaitQuiesced(ctx); err != nil {
		return errors.Join(component.ErrStopDeferred, err)
	}
	m.engine = nil
	return nil
}
