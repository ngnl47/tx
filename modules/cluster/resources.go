// Package cluster 为使用者提供成员发现、实体定位与定向 RPC。服务只借用视图。
package cluster

import (
	"context"
	"errors"
	"sync"

	core "github.com/ngnl47/tx/internal/cluster"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/ngnl47/tx/metrics"
	"github.com/ngnl47/tx/modules/actor/location"
	"github.com/ngnl47/tx/tracing"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"
)

type (
	Client          = core.Client
	ServiceInstance = registry.ServiceInstance
	Discovery       = location.Discovery
	Session         = drpc.Session
	State           = drpc.State
)

const (
	Node = "node"
	Gate = "gate"
	Mesh = "mesh"
	Work = drpc.Work
	Busy = drpc.Busy
	Hang = drpc.Hang
	Shut = drpc.Shut
	Conn = drpc.Conn
	User = drpc.User
)

var (
	ErrNotFoundEndpoint     = link.ErrNotFoundEndpoint
	ErrNotFoundUserLocation = link.ErrNotFoundUserLocation
)

// Config 的地址与命名空间由项目配置提供。RedisURL 指向定位和退出确认共用的数据库。
type Config struct {
	BufferBytes int
	Endpoints   []string
	Namespace   string
	RedisURL    string
	MeshMetrics bool
}

// Locator 是业务使用的权威位置操作。节点视图的缓存不作为首次绑定依据。
type Locator interface {
	location.Bindings
	LocateGate(context.Context, int64) (string, error)
	BindGate(context.Context, int64, string) error
	UnbindGate(context.Context, int64, string) error
	BindNode(context.Context, int64, string, string) error
}

type access = core.Access

// Resources 不提供注销、关闭或正常退出登记。资源只由创建者回收。
type Resources struct {
	access
	Registry    Discovery
	Locator     Locator
	exits       *location.RedisExits
	bufferBytes int
	release     bool
}

// Owner 仅由所属实例的模组或独立工具持有，服务借用 Resources。
type Owner struct {
	*Resources
	close func() error
}

// Validate 只预检当前实例的静态参数，不读取部署文件或建立连接。
func (c Config) Validate() error {
	_, _, err := c.parse()
	return err
}

func (c Config) parse() (*packet.Codec, *redis.Options, error) {
	if c.BufferBytes <= 0 {
		return nil, nil, errors.New("cluster: bufferBytes must be positive")
	}
	codec, err := packet.NewClientCodec(c.BufferBytes)
	if err != nil {
		return nil, nil, err
	}
	opts, err := redis.ParseURL(c.RedisURL)
	if err != nil {
		return nil, nil, err
	}
	if len(c.Endpoints) == 0 {
		return nil, nil, errors.New("cluster: registry endpoints are required")
	}
	return codec, opts, nil
}

// Open 按本次启动的配置建立集群资源，不依赖进程全局的编解码器。
func (c Config) Open(ctx context.Context) (*Owner, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	codec, opts, err := c.parse()
	if err != nil {
		return nil, err
	}
	listen, release, err := loadDeployment()
	if err != nil {
		return nil, err
	}
	reg, err := registry.Open(c.Endpoints, c.Namespace)
	if err != nil {
		return nil, err
	}
	client := redis.NewClient(opts)
	loc := locator.New(ctx, client, c.Namespace)
	dial, serve := meshOptions(c.MeshMetrics)
	mesh := core.NewMesh(reg, dial...)
	resources := &Resources{
		access:      core.NewAccess(reg, loc, mesh, codec, serve, listen),
		Registry:    struct{ Discovery }{reg},
		Locator:     struct{ Locator }{loc},
		exits:       location.NewRedisExits(client, c.Namespace+"/normal-exits/"),
		bufferBytes: c.BufferBytes,
		release:     release,
	}
	return &Owner{
		Resources: resources,
		close: sync.OnceValue(func() error {
			// 先等观察与订阅退出，再释放它们借用的 Redis 和 Registry。
			return errors.Join(mesh.Close(), loc.Close(), client.Close(), reg.Close())
		}),
	}, nil
}

// Close 先等借用 Registry 和 Redis 的观察者、连接及订阅结束，再释放底层客户端。
func (o *Owner) Close() error { return o.close() }

// ConfirmExit 由宿主在完整排水和写回成功后调用。
func (o *Owner) ConfirmExit(ctx context.Context, nid string) error {
	return o.exits.Confirm(ctx, nid)
}

// Confirmed 只读正常退出记录，不能从成员缺席推断已经退出。
func (r *Resources) Confirmed(ctx context.Context, nid string) (bool, error) {
	return r.exits.Confirmed(ctx, nid)
}

func (r *Resources) Authority() location.Authority {
	return location.Authority{Bindings: r.Locator, Discovery: r.Registry, Exits: r}
}

func (r *Resources) BufferBytes() int    { return r.bufferBytes }
func (r *Resources) IsReleaseMode() bool { return r.release }

// MeshClient 只借出定向调用，由打开 Cluster 的所有者关闭。
func (r *Resources) MeshClient(target string) (Client, error) {
	return core.BorrowClient(core.ClientMesh(r).Client(target))
}

func meshOptions(enabled bool) (dial []grpc.DialOption, serve []grpc.ServerOption) {
	if enabled {
		client, server := metrics.MeshUnaryInterceptors()
		// 统计在恢复链之外，确保业务 panic 按 Internal 计数。
		dial = append(dial, grpc.WithChainUnaryInterceptor(client))
		serve = append(serve, grpc.UnaryInterceptor(server))
	}
	if provider := tracing.Provider(); provider != nil {
		options := []otelgrpc.Option{otelgrpc.WithTracerProvider(provider), otelgrpc.WithMeterProvider(noop.NewMeterProvider()), otelgrpc.WithPropagators(propagation.TraceContext{})}
		dial = append(dial, grpc.WithStatsHandler(otelgrpc.NewClientHandler(options...)))
		serve = append(serve, grpc.StatsHandler(otelgrpc.NewServerHandler(options...)))
	}
	return dial, serve
}
