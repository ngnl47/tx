package node

import (
	"context"
	"errors"
	"time"

	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/internal/transport/mesh"
	"github.com/ngnl47/tx/log"
	"google.golang.org/grpc"
)

type service struct {
	desc *grpc.ServiceDesc
	impl any
}

// RegisterService 保留原生 gRPC 描述。同一份服务名用于注册和成员公布。
func (n *Node) RegisterService(desc *grpc.ServiceDesc, impl any) error {
	if !n.configuring() {
		return ErrIllegalOperation
	}
	if desc == nil || desc.ServiceName == "" || impl == nil {
		return transport.ErrInvalidArgument
	}
	for _, s := range n.services {
		if s.desc.ServiceName == desc.ServiceName {
			return ErrIllegalOperation
		}
	}
	n.services = append(n.services, service{desc, impl})
	return nil
}

// MeshClient 只借用共享客户端。没有注册入站服务的 Node 也能发起定向调用。
func (n *Node) MeshClient(target string) (*mesh.Client, error) {
	if n.State() == drpc.Shut {
		return nil, ErrNodeShutdown
	}
	if n.opts.Mesh == nil {
		return nil, ErrIllegalOperation
	}
	return n.opts.Mesh.Client(target)
}

// Start 在两种监听器都已取得实际地址后登记。启动失败只回收本 Node 的资源。
func (n *Node) Start(ctx context.Context) error {
	n.life.Lock()
	if !n.configuring() {
		n.life.Unlock()
		return ErrIllegalOperation
	}
	n.sealed = true
	err := n.start(ctx)
	if err != nil {
		// 登记失败可能只是回执丢失。已经对外接纳的工作仍须完整收尾。
		if n.State() == drpc.Work {
			n.beginClose(false)
		} else {
			close(n.done)
		}
	}
	n.life.Unlock()
	if err != nil {
		return errors.Join(err, n.Destroy())
	}
	return nil
}

func (n *Node) start(ctx context.Context) error {
	o := n.opts
	if o.Name == "" || o.Codec == nil {
		return transport.ErrInvalidArgument
	}
	opts := link.ClientOptions(drpc.Node, o.ID, o.Release)
	var err error
	n.nodes, err = link.OpenNodes(ctx, o.Registry, o.Locator, opts, n.adjust)
	if err != nil {
		return err
	}
	n.gates, err = link.OpenGates(ctx, o.Registry, o.Locator, opts, o.Codec)
	if err != nil {
		return err
	}
	n.rpc, err = drpc.ListenNode(o.Address, drpc.QueueOptions{}, provider{n})
	if err != nil {
		return err
	}
	member := registry.ServiceInstance{ID: o.ID, Name: "node", Kind: "node", Alias: o.Name, Endpoint: n.rpc.Endpoint(), Weight: 1}
	for id, r := range n.routes {
		member.Routes = append(member.Routes, registry.Route{ID: id, Internal: r.options.Internal, Stateful: r.options.Stateful, Authorized: r.options.Authorized})
	}
	for event := range n.events {
		member.Events = append(member.Events, int(event))
	}
	n.members = append(n.members, member)
	if len(n.services) > 0 {
		n.mesh, err = mesh.Listen(o.MeshAddress, o.ServerOptions...)
		if err != nil {
			return err
		}
		m := registry.ServiceInstance{ID: o.ID, Name: "mesh", Kind: "mesh", Alias: o.Name, Endpoint: n.mesh.Endpoint(), Weight: 1}
		for _, s := range n.services {
			n.mesh.RegisterService(s.desc, s.impl)
			m.Services = append(m.Services, s.desc.ServiceName)
		}
		n.members = append(n.members, m)
	}
	// etcd 的 Watch 可能比 Register 返回更早看见 Work。
	n.queue = make(chan *request, 10240)
	n.triggers = make(chan *request, 10240)
	n.dispatcher.Go(n.dispatch)
	n.state.Store(uint32(drpc.Work))
	if n.mesh != nil {
		n.served = make(chan error, 1)
		go func() {
			err := n.mesh.Serve()
			if errors.Is(err, grpc.ErrServerStopped) {
				err = nil
			}
			if err != nil {
				log.Error("Node Mesh 监听异常", "nid", o.ID, "err", err)
			}
			n.served <- err
		}()
	}
	return n.publish(ctx, drpc.Work)
}

func (n *Node) publish(parent context.Context, state drpc.State) error {
	if len(n.members) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	var result error
	for i := range n.members {
		m := &n.members[i]
		m.State = state.String()
		result = errors.Join(result, n.opts.Registry.Register(ctx, m))
	}
	return result
}

// shutdown 在所有实际退出义务完成后运行，停止投递生产者后才关闭队列。
func (n *Node) shutdown() error {
	var result error
	for i := range n.members {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		result = errors.Join(result, n.opts.Registry.Deregister(ctx, &n.members[i]))
		cancel()
	}
	if n.rpc != nil {
		result = errors.Join(result, n.rpc.Close())
	}
	if n.mesh != nil {
		result = errors.Join(result, n.mesh.Close())
		if n.served != nil {
			result = errors.Join(result, <-n.served)
		}
	}
	if n.queue != nil {
		close(n.queue)
		close(n.triggers)
		n.dispatcher.Wait()
	}
	if n.gates != nil {
		result = errors.Join(result, n.gates.Close())
	}
	if n.nodes != nil {
		result = errors.Join(result, n.nodes.Close())
	}
	return result
}

// provider 只交给 DRPC，外部调用者不能通过 Node 伪造上行来源。
type provider struct{ *Node }

func (p provider) GetState() (drpc.State, error) { return p.State(), nil }

func (p provider) SetState(state drpc.State) error {
	if state != drpc.Work && state != drpc.Busy {
		return transport.ErrInvalidArgument
	}
	p.life.Lock()
	defer p.life.Unlock()
	current := p.State()
	if current != drpc.Work && current != drpc.Busy {
		return ErrNodeShutdown
	}
	if current == state {
		return nil
	}
	p.state.Store(uint32(state))
	return p.publish(context.Background(), state)
}
