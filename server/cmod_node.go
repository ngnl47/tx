package server

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"

	"github.com/ngnl47/tx/component"
	core "github.com/ngnl47/tx/internal/cluster"
	"github.com/ngnl47/tx/internal/cluster/node"
	"github.com/ngnl47/tx/internal/framework"
	"github.com/ngnl47/tx/modules/actor"
)

type nodeCMod struct {
	service     string
	cluster     *clusterCMod
	node        *node.Node
	view        *actor.Node
	shutdownErr error
}

func (mod *nodeCMod) Spec() framework.CModSpec {
	return framework.CModSpec{ID: toFrameworkCModID(CModNode)}
}

func (mod *nodeCMod) Start(runtime framework.CModContext) error {
	id := ServiceNodeID(runtime.Instance().ID, mod.service)
	if runtime.Instance().ID == "" {
		id = rand.Text()
	}
	r := mod.cluster.owner.Resources
	var failure func(string)
	if mod.cluster.failures != nil {
		failure = mod.cluster.failures(mod.service)
	}
	listen := core.Listeners(r)
	mod.node = node.New(node.Options{
		ID: id, Name: mod.service, Address: listen.Node, MeshAddress: listen.Mesh,
		Registry: core.Registry(r), Locator: core.Locator(r), Mesh: core.ClientMesh(r),
		ServerOptions: core.ServerOptions(r), Codec: core.Codec(r), BindContext: runtime.BindService,
		Failure: failure, Unmarshal: mod.cluster.unmarshal, Release: r.IsReleaseMode(),
	})
	mod.view = mod.node.View()
	mod.shutdownErr = nil
	return nil
}

func (mod *nodeCMod) Open(ctx context.Context) error { return mod.node.Prepare(ctx) }

// 只有选中实例的内置 Node 参加同一批公布。项目模组无需实现额外生命周期。
func publishNodes(ctx context.Context, selected []framework.Service) error {
	var nodes []*node.Node
	for _, svc := range selected {
		if m := svc.(*serviceAdapter).view.node; m != nil {
			nodes = append(nodes, m.node)
		}
	}
	if len(nodes) == 0 {
		return nil
	}
	return node.Publish(ctx, nodes...)
}

// Hang 的登记结果通过 ShutdownError 汇总。本地准入已封闭，不能让一次登记失败挡住写回。
func (mod *nodeCMod) Quiesce(context.Context) error {
	if mod.node != nil {
		mod.node.Quiesce()
	}
	return nil
}

func (mod *nodeCMod) WaitQuiesced(ctx context.Context) error {
	if mod.node == nil {
		return nil
	}
	// 所有服务已关闭准入。只解除本地等待，保留权威归属和已开工任务使用的连接。
	if err := mod.node.ReleaseNodeBindings(); err != nil {
		return err
	}
	mod.node.Close()
	return ctx.Err()
}

func (mod *nodeCMod) DrainResponses(ctx context.Context) error {
	return mod.node.DrainResponses(ctx)
}

func (mod *nodeCMod) ConfirmExit(ctx context.Context) error {
	return mod.cluster.owner.ConfirmExit(ctx, mod.view.ID())
}

func (mod *nodeCMod) Deregister(ctx context.Context) error {
	return mod.node.Deregister(ctx)
}

func (mod *nodeCMod) Stop(ctx context.Context) error {
	if mod.node == nil {
		return nil
	}
	// 启动回滚可能未经过正常排水，仍须等已发布的工作实际结束。
	mod.node.Quiesce()
	if err := mod.WaitQuiesced(ctx); err != nil {
		return errors.Join(component.ErrStopDeferred, err)
	}
	mod.shutdownErr = mod.node.Destroy()
	mod.node, mod.view = nil, nil
	return nil
}

func (mod *nodeCMod) ShutdownError() error {
	if mod.node != nil {
		return mod.node.HangError()
	}
	return mod.shutdownErr
}

func (view *contextView) CModNode() *actor.Node {
	view.require(CModNode)
	if view.node == nil || view.node.view == nil {
		panic(framework.CapabilityError{Err: view.unavailable(CModNode)})
	}
	return view.node.view
}

// ServiceNodeID 将进程身份与服务名组合成 NID，不查询或改变 Actor 归属。
func ServiceNodeID(instance, service string) string {
	return instance + "." + base64.RawURLEncoding.EncodeToString([]byte(service))
}
