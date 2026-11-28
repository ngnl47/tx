package server

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"sync"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/cluster/node"
	"github.com/ngnl47/tx/component"

	"github.com/ngnl47/tx/internal/framework"
)

// NodeIdentity 是框架为当前服务分配的 Due 通信身份。
// 工厂须原样使用 ID 和 Name，业务不解析 ID。
type NodeIdentity struct{ ID, Name string }

// NodeFactory 只构造所属服务的 due Node；启停由框架管理。
// Registry、Locator 等资源通过 NodeSpec.Requires 声明并借用。
type NodeFactory func(Context, NodeIdentity) (*node.Node, error)

// NodeSpec 声明所属服务的 Node 工厂和直接依赖，不创建资源。
type NodeSpec struct {
	Factory  NodeFactory
	Requires []CModID
	// ConfirmExit 在整个进程完成 Node.Close、最终写回和服务收尾后登记正常退出。
	// 回调失败保留资源并返回关闭调用方；不在启动回滚或失败排水时调用。
	ConfirmExit func(context.Context, string) error
}

func nodeCModID(service string) CModID { return CModID(string(CModNode) + ":" + service) }

// nodeCMod 属于一个服务，生命周期仍由宿主依赖图管理。
type nodeCMod struct {
	service  string
	factory  NodeFactory
	requires []CModID

	confirmExit func(context.Context, string) error
	node        *node.Node
	closeOnce   sync.Once
	quiesced    chan struct{}
	closed      chan struct{}
}

func (mod *nodeCMod) Spec() CModSpec {
	return CModSpec{ID: nodeCModID(mod.service), Requires: mod.requires}
}

func (mod *nodeCMod) Validate(CModContext) error {
	if mod.factory == nil {
		return errors.New("server: selected CModNode requires a Node factory")
	}
	return nil
}

func (mod *nodeCMod) Start(runtime CModContext) error {
	identity := NodeIdentity{ID: ServiceNodeID(runtime.Instance().ID, mod.service), Name: mod.service}
	// 纯 Due Node 可不装配 tx Discovery，此时使用独立启动身份。
	if runtime.Instance().ID == "" {
		identity.ID = rand.Text()
	}
	n, err := mod.factory(runtime, identity)
	if err != nil {
		return err
	}
	if n == nil {
		return errors.New("server: Node factory returned nil")
	}
	if n.Proxy().GetID() != identity.ID || n.Name() != identity.Name {
		return errors.New("server: Node factory must use the supplied service identity")
	}
	mod.node = n
	mod.quiesced, mod.closed = make(chan struct{}), make(chan struct{})
	// due 并发执行 Close Hook；此 Hook 只确认已切换 Hang，不等待业务释放 Actor。
	n.Proxy().AddHookListener(cluster.Close, func(*node.Proxy) { close(mod.quiesced) })
	n.Init()
	return nil
}

func (mod *nodeCMod) Open(context.Context) error {
	mod.node.Start()
	return nil
}

func (mod *nodeCMod) Quiesce(ctx context.Context) error {
	mod.closeOnce.Do(func() { go func() { mod.node.Close(); close(mod.closed) }() })
	select {
	case <-mod.quiesced:
		return nil
	case <-mod.closed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (mod *nodeCMod) WaitQuiesced(ctx context.Context) error {
	err := mod.Quiesce(ctx)
	// 业务准入已关闭。释放的只是本地绑定计数，远端 UID 仍指向旧 NID。
	// 即使当前等待期限已到，也先等本轮 Close 进入 Hang，不另开关闭。
	select {
	case <-mod.quiesced:
	case <-mod.closed:
	}
	if releaseErr := mod.node.Proxy().ReleaseNodeBindings(); releaseErr != nil {
		return errors.Join(err, releaseErr)
	}
	// 完整 Close 同时等待原 Hook、Actor 与原生 Task；最终写回在此之后。
	// 不能因等待期限到达便 Destroy 正在使用存储的任务。
	<-mod.closed
	return errors.Join(err, ctx.Err())
}

// ConfirmExit 由进程的正常收尾阶段调用，不在 Node 自己的 Close Hook 提前确认。
func (mod *nodeCMod) ConfirmExit(ctx context.Context) error {
	if mod.confirmExit == nil || mod.node == nil {
		return nil
	}
	return mod.confirmExit(ctx, mod.node.Proxy().GetID())
}

func (mod *nodeCMod) Stop(ctx context.Context) error {
	if mod.node != nil {
		if err := mod.WaitQuiesced(ctx); err != nil {
			return errors.Join(component.ErrStopDeferred, err)
		}
		mod.node.Destroy()
		mod.node = nil
	}
	return nil
}

func (view *contextView) CModNode() *node.Proxy {
	view.require(CModNode)
	if view.node == nil || view.node.node == nil {
		panic(framework.CapabilityError{Err: view.unavailable(CModNode)})
	}
	return view.node.node.Proxy()
}

// ServiceNodeID 将已解析的进程归属与服务名转为 due NID；不查询或改变 Actor 归属。
func ServiceNodeID(instance, service string) string {
	return instance + "." + base64.RawURLEncoding.EncodeToString([]byte(service))
}
