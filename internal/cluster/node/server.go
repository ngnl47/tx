package node

import (
	"context"
	"errors"
	"time"

	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport"
)

// Start 供独立运行的 Node 使用。服务宿主分两步准备和公布同批 Node。
func (n *Node) Start(ctx context.Context) error {
	if err := n.Prepare(ctx); err != nil {
		return err
	}
	if err := Publish(ctx, n); err != nil {
		return errors.Join(err, n.Destroy())
	}
	return nil
}

// Prepare 为独立宿主先开放执行，再准备通信。受管实例由各自的 CMod 按依赖顺序开放。
func (n *Node) Prepare(ctx context.Context) error {
	if err := n.Engine.Open(ctx); err != nil {
		return err
	}
	if err := n.PrepareCommunication(ctx); err != nil {
		return errors.Join(err, n.Destroy())
	}
	return nil
}

// PrepareCommunication 只准备通信资源，此时对外尚不可分配。
func (n *Node) PrepareCommunication(ctx context.Context) error {
	n.life.Lock()
	defer n.life.Unlock()
	if n.prepared.Load() || n.Engine.State() != actorruntime.Work {
		return ErrIllegalOperation
	}
	o := n.opts
	if o.Name == "" || o.Codec == nil {
		return transport.ErrInvalidArgument
	}
	if o.OneWay == nil {
		n.opts.OneWay = link.NewOneWay(o.Members, link.Options{
			ID: o.ID, Codec: o.Codec, Connections: o.Connections, OnFailure: o.Failure,
		})
	}
	var err error
	n.nodes, n.gates, n.listener, err = n.opts.OneWay.PrepareNode(ctx, o.Locator, o.RPCClient, o.Address, n.receive)
	if err != nil {
		return err
	}
	// 独立宿主自行声明承载资格。联合登记由宿主按 entity-host 声明。
	member := membership.Member{ID: o.ID, Name: "node", Kind: "node", Alias: o.Name, EntityHost: !o.Members.Shared(), Endpoint: n.listener.Endpoint()}
	for id, r := range n.Routes {
		member.Routes = append(member.Routes, membership.Route{ID: id, Internal: r.Options.Internal, Stateful: r.Options.Stateful, Authorized: r.Options.Authorized})
	}
	for event := range n.Events {
		member.Events = append(member.Events, int(event))
	}

	member.State = membership.Work.String()
	n.member = member
	if o.Members.Shared() {
		if err := o.Members.Prepare(member, func() {
			n.published.Store(true)
			n.listener.Start()
		}); err != nil {
			return err
		}
	}
	// 本地 Actor 可在 Start 中准备。公开的候选表仍为空。
	n.Router.Start()
	n.prepared.Store(true)
	return nil
}

// 在成员提交后才启动接收循环。远端拿着已知端口也无法提前进入业务。
// Publish 由启动宿主独占调用。持有各 Node 的生命周期锁，防止状态变更与首次公布竞争。
func Publish(parent context.Context, nodes ...*Node) error {
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	batch := make([]membership.Publication, 0, len(nodes))
	for _, n := range nodes {
		n.life.Lock()
		defer n.life.Unlock()
		if n.State() != membership.Work || n.published.Load() {
			return ErrIllegalOperation
		}
		batch = append(batch, membership.Publication{Owner: n.opts.Members, Members: []membership.Member{n.member}})
	}
	if err := membership.Publish(ctx, batch); err != nil {
		return err
	}
	for _, n := range nodes {
		n.published.Store(true)
		n.listener.Start()
	}
	return nil
}

func (n *Node) publish(parent context.Context, state membership.State) error {
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	n.member.State = state.String()
	return n.opts.Members.Register(ctx, &n.member)
}

// Deregister 只撤销 Node 自管的独立登记。联合登记由宿主撤销进程租约，
// 即使启动回滚或 Destroy 也不能越过该边界。
func (n *Node) Deregister(parent context.Context) error {
	n.life.Lock()
	defer n.life.Unlock()
	if !n.published.Load() || n.opts.Members.Shared() {
		return nil
	}
	if n.State() != membership.Shut {
		return ErrIllegalOperation
	}
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	result := n.opts.Members.Deregister(ctx, &n.member)
	if result == nil {
		n.published.Store(false)
	}
	return result
}

// CloseCommunication 在所有实际退出义务完成后运行，停止投递生产者后才关闭队列。
func (n *Node) CloseCommunication() error {
	result := n.Deregister(context.Background())
	if n.listener != nil {
		result = errors.Join(result, n.listener.Close())
	}
	n.Router.Stop()
	if n.opts.OneWay != nil {
		result = errors.Join(result, n.opts.OneWay.Close())
	}
	return result
}

// SetState 只允许本地宿主调整已公布实例的分配资格，不通过业务通信开放管理权限。
func (n *Node) SetState(state membership.State) error {
	if state != membership.Work && state != membership.Busy {
		return transport.ErrInvalidArgument
	}
	n.life.Lock()
	defer n.life.Unlock()
	current := n.State()
	if !n.published.Load() || current != membership.Work && current != membership.Busy {
		return ErrNodeShutdown
	}
	if current == state {
		return nil
	}
	if err := n.Engine.SetBusy(state == membership.Busy); err != nil {
		return err
	}
	return n.publish(context.Background(), state)
}
