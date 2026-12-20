package cluster

import (
	"context"

	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport/mesh"
	"github.com/ngnl47/tx/internal/transport/packet"
	"google.golang.org/grpc"
)

// Client 只借出单次 RPC 能力，调用方无权重新解析地址或关闭共享连接。
type Client interface {
	Call(context.Context, string, string, any, any, ...grpc.CallOption) error
}

// BorrowClient 隐藏原生连接的其他方法，业务无法通过类型断言取得关闭权。
func BorrowClient(c *mesh.Client, err error) (Client, error) {
	if err != nil {
		return nil, err
	}
	return struct{ Client }{c}, nil
}

// ListenAddresses 是一次集群启动使用的内部监听地址。空地址由监听层分配动态端口。
type ListenAddresses struct{ Gate, Node, Mesh string }

// Access 由进程资源的公开视图嵌入。原生句柄仅供 tx 内部装配，外部没有对应的访问方法。
type Access struct {
	registry *registry.Registry
	locator  *locator.Locator
	mesh     *Mesh
	codec    *packet.Codec
	serve    []grpc.ServerOption
	listen   ListenAddresses
}

func NewAccess(r *registry.Registry, l *locator.Locator, m *Mesh, c *packet.Codec, opts []grpc.ServerOption, listen ListenAddresses) Access {
	return Access{registry: r, locator: l, mesh: m, codec: c, serve: opts, listen: listen}
}

type borrower interface{ access() *Access }

func (a *Access) access() *Access { return a }

func Registry(r borrower) *registry.Registry       { return r.access().registry }
func Locator(r borrower) *locator.Locator          { return r.access().locator }
func ClientMesh(r borrower) *Mesh                  { return r.access().mesh }
func Codec(r borrower) *packet.Codec               { return r.access().codec }
func ServerOptions(r borrower) []grpc.ServerOption { return r.access().serve }
func Listeners(r borrower) ListenAddresses         { return r.access().listen }
