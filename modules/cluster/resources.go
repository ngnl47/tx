// Package cluster 提供独立的单向通信、实体定位能力及独立验收工具。
package cluster

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	txetcd "github.com/ngnl47/tx/etcd"
	"github.com/ngnl47/tx/internal/actorruntime"
	core "github.com/ngnl47/tx/internal/cluster"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/node"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/actor/location"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/modules/rpc"
)

type (
	ServiceInstance = membership.Member
	Session         = oneway.Session
	State           = membership.State
)

const (
	Node = "node"
	Gate = "gate"
	Work = membership.Work
	Busy = membership.Busy
	Hang = membership.Hang
	Shut = membership.Shut
	Conn = oneway.Conn
	User = oneway.User
)

var (
	ErrNotFoundEndpoint     = link.ErrNotFoundEndpoint
	ErrNotFoundUserLocation = link.ErrNotFoundUserLocation
)

// Config 的地址与命名空间由项目配置提供。RedisURL 指向定位和退出确认共用的数据库。
type Config struct {
	BufferBytes int
	// ConnectionsPerTarget 是单向发送到每个远端实例的连接数，零值使用四条。
	ConnectionsPerTarget int
	Endpoints            []string
	Namespace            string
	// DirectoryPrefix 指向规范化的实例目录。独立工具只读，服务登记由宿主统一提交。
	DirectoryPrefix string
	RedisURL        string
	// UnaryMetrics 仅控制实例级业务 Unary 的指标。
	UnaryMetrics bool
}

// Locator 是业务使用的权威位置操作。节点视图的缓存不作为首次绑定依据。
type Locator interface {
	location.Bindings
	LocateGate(context.Context, int64) (string, error)
	BindGate(context.Context, int64, string) error
	UnbindGate(context.Context, int64, string) error
	// BindNode 直接指定归属，仅用于调用方独占的新实体编号。可变关联由目标 EntityHost.BindLocal 申请。
	BindNode(context.Context, int64, string, string) error
}

type access = core.Access

// Owner 仅供独立宿主或观察工具使用。服务按直接授权分别借用 OneWay、Locator 和 Discovery。
type Owner struct {
	*Locations
	OneWay  *OneWay
	targets interface {
		location.Discovery
		Services(context.Context, string) ([]*ServiceInstance, error)
	}
	close func() error
}

// Validate 预检独立使用时的通信与定位参数。
func (c Config) Validate() error {
	if err := c.ValidateCommunication(); err != nil {
		return err
	}
	return c.ValidateLocator()
}

// ValidateCommunication 只预检通信参数，定位 Redis 由 Locator 所有者预检。
func (c Config) ValidateCommunication() error {
	if _, err := c.codec(); err != nil {
		return err
	}
	// 定向 Tell 首次使用时才创建发送器，不能等到公布后才发现单槽容不下整帧。
	// 其他方向在准备实际入口时还会按各自的帧头校验。
	_, err := oneway.NewBudget(c.ConnectionsPerTarget, c.BufferBytes, oneway.NodeToNode)
	return err
}

func (c Config) codec() (*packet.Codec, error) {
	if c.BufferBytes <= 0 {
		return nil, errors.New("cluster: bufferBytes must be positive")
	}
	if err := oneway.ValidateConnections(c.ConnectionsPerTarget); err != nil {
		return nil, err
	}
	if len(c.Endpoints) == 0 {
		return nil, errors.New("cluster: registry endpoints are required")
	}
	return packet.NewClientCodec(c.BufferBytes)
}

// Open 为独立工具建立本轮观察所需的目录与定位资源。服务运行时不使用这个入口。
func (c Config) Open(ctx context.Context) (*Owner, error) {
	loc, err := c.OpenLocator(ctx)
	if err != nil {
		return nil, err
	}
	o := &Owner{Locations: loc.Locations}
	var closeNetwork func() error
	if c.DirectoryPrefix != "" {
		// 独立验收权威读取注销结果，不创建 Watch 或通信入口。
		client, err := txetcd.New(ctx, txetcd.Config{Endpoints: c.Endpoints})
		if err != nil {
			return nil, errors.Join(err, loc.Close())
		}
		o.targets = observer{client, c.DirectoryPrefix}
		closeNetwork = client.Close
	} else {
		wire, err := c.OpenOneWay(ctx, nil, "", nil)
		if err != nil {
			return nil, errors.Join(err, loc.Close())
		}
		// 独立宿主打开后，后续 Gate 必须沿用本次启动的地址快照。
		if _, err := wire.deployment(); err != nil {
			return nil, errors.Join(err, wire.Close(), loc.Close())
		}
		o.OneWay = wire.OneWay
		o.targets = core.Members(o.OneWay)
		closeNetwork = wire.Close
	}
	o.close = sync.OnceValue(func() error { return errors.Join(closeNetwork(), loc.Close()) })
	return o, nil
}

// Members 按通信方向观察独立宿主或从统一实例登记读取权威快照。
func (o *Owner) Members(ctx context.Context, kind string) ([]*ServiceInstance, error) {
	return o.targets.Services(ctx, kind)
}

func (o *Owner) Authority() location.Authority {
	return o.Locations.Authority(struct{ location.Discovery }{o.targets})
}

// Close 同时释放独立工具的目录和定位资源。
func (o *Owner) Close() error { return o.close() }

// ConfirmExit 由独立宿主在完整排水和写回成功后调用。
func (o *Owner) ConfirmExit(ctx context.Context, id string) error { return o.exits.Confirm(ctx, id) }

// OneWay 为实例借出的投递能力。只有显式接收 Actor 消息时才挂接接收入口。
type OneWay struct {
	access
	ready      atomic.Bool
	input      *node.Node
	deployment func() (core.ListenAddresses, error)
}

// OneWayOwner 由模组独占，业务只得到 OneWay。
type OneWayOwner struct{ *OneWay }

// OpenOneWay 仅准备单向通信。监听配置由选择接收的入口按需读取。
func (c Config) OpenOneWay(ctx context.Context, reg *membership.Handle, id string, failure func(string)) (*OneWayOwner, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	codec, err := c.codec()
	if err != nil {
		return nil, err
	}
	if reg == nil {
		if c.DirectoryPrefix != "" {
			return nil, errors.New("cluster: 受管单向通信缺少发现目录")
		}
		reg, err = membership.Open(c.Endpoints, c.Namespace)
		if err != nil {
			return nil, err
		}
	}
	var channel *link.OneWay
	if id != "" {
		channel = link.NewOneWay(reg, link.Options{ID: id, Codec: codec, Connections: c.ConnectionsPerTarget, OnFailure: failure})
	}
	return &OneWayOwner{&OneWay{access: core.NewAccess(channel, reg, codec, c.ConnectionsPerTarget), deployment: sync.OnceValues(loadDeployment)}}, nil
}

// AttachActors 在服务 Init 前把路由表绑定到本实例的执行内核。
func (o *OneWayOwner) AttachActors(engine *actorruntime.Engine, loc *Locations, client rpc.Client, failure func(string)) (*node.Node, error) {
	listen, err := o.deployment()
	if err != nil {
		return nil, err
	}
	o.input = node.Attach(node.Options{Address: listen.Node, Members: core.Members(o.OneWay), Locator: core.Locator(loc), RPCClient: client,
		Codec: core.Codec(o.OneWay), Connections: core.ConnectionsPerTarget(o.OneWay), Failure: failure, OneWay: core.OneWay(o.OneWay)}, engine)
	return o.input, nil
}

// Open 在接收资源准备完成后开放发送，避免 Init 提前占用接收侧共用的连接。
func (o *OneWayOwner) Open(ctx context.Context) error {
	if o.input != nil {
		if err := o.input.PrepareCommunication(ctx); err != nil {
			return err
		}
	}
	o.ready.Store(true)
	return nil
}

// Close 先关闭接收者，再释放发送器和目录订阅。
func (o *OneWayOwner) Close() error {
	o.ready.Store(false)
	var err error
	if o.input != nil {
		err = o.input.CloseCommunication()
	} else if w := core.OneWay(o.OneWay); w != nil {
		err = w.Close()
	}
	return errors.Join(err, core.Members(o.OneWay).Close())
}

// Tell 只向已定位的实例投递。成功只表示本地接纳，提交后不得再修改正文。
func (w *OneWay) Tell(ctx context.Context, id string, uid int64, m packet.Message) error {
	if !w.ready.Load() {
		return lifecycle.ErrNotReady
	}
	if w.input != nil && w.input.State() == Shut {
		return actorruntime.ErrNodeShutdown
	}
	return core.OneWay(w).Tell(ctx, id, uid, m)
}

func (w *OneWay) BufferBytes() int { return core.Codec(w).BufferBytes() }

// Members 只读指定方向的通信目标。实体承载资格需向 Discovery 查询。
func (w *OneWay) Members(ctx context.Context, kind string) ([]*ServiceInstance, error) {
	return core.Members(w).Services(ctx, kind)
}

// State 反映本地通信入口状态，不能用来判断远端是否已经看见登记。
func (w *OneWay) State() State {
	if w.input != nil {
		return w.input.State()
	}
	if w.ready.Load() {
		return Work
	}
	return Shut
}

// HasGate 查询接收方的下行目标表。
func (w *OneWay) HasGate(id string) bool {
	return w.ready.Load() && w.input != nil && w.input.HasGate(id)
}

// HasNode 查询接收方维护的单向目标表，不包括仅提供 Unary 的实体宿主。
func (w *OneWay) HasNode(id string) bool {
	return w.ready.Load() && w.input != nil && w.input.HasNode(id)
}

// BindGate 通过实例的 Unary 客户端请求 Gate 确认玩家与连接的关联。
func (w *OneWay) BindGate(ctx context.Context, gid string, cid, uid int64) error {
	if !w.ready.Load() || w.input == nil {
		return lifecycle.ErrNotReady
	}
	return w.input.BindGate(ctx, gid, cid, uid)
}

// Gates 在实际发送时借出下行与确认入口。准备完成前取得的视图始终返回 ErrNotReady。
func (w *OneWay) Gates() link.GateSender {
	var gates *link.Gates
	if w.ready.Load() && w.input != nil {
		gates = w.input.GateClient()
	}
	// 仅借出发送能力，不允许业务通过类型断言取得关闭权。
	return struct{ link.GateSender }{gates}
}

// 仅无常驻目录的独立工具需要单次读取。宿主不会回退到此前缀查询。
type observer struct {
	client *txetcd.Client
	prefix string
}

func (o observer) EntityTargets(ctx context.Context, service, owner string) ([]*ServiceInstance, error) {
	return discovery.ReadEntityTargets(ctx, o.client, o.prefix, service, owner)
}

func (o observer) Services(ctx context.Context, kind string) ([]*ServiceInstance, error) {
	d, err := discovery.ReadDirectory(ctx, o.client, o.prefix)
	if err != nil {
		return nil, err
	}
	return d.Members(kind)
}
