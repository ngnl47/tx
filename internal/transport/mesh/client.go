package mesh

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
)

// Client 只连接一个指定目标。每个 ClientConn 独占自己的解析器，由成员观察方更新。
type Client struct {
	conn     *grpc.ClientConn
	resolver *manual.Resolver
}

func NewClient(target, address string, opts ...grpc.DialOption) (*Client, error) {
	r := manual.NewBuilderWithScheme("direct")
	r.InitialState(state(address))
	options := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithResolvers(r)}
	conn, err := grpc.NewClient("direct://"+target, append(options, opts...)...)
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn, resolver: r}, nil
}

func state(address string) resolver.State {
	if address == "" {
		return resolver.State{}
	}
	return resolver.State{Addresses: []resolver.Address{{Addr: address}}}
}

// Resolve 接受空地址撤销旧端点。更新不改变调用者持有的客户端身份。
func (c *Client) Resolve(address string) { c.resolver.UpdateState(state(address)) }

func (c *Client) Call(ctx context.Context, service, method string, request, reply any, opts ...grpc.CallOption) error {
	return c.conn.Invoke(ctx, "/"+service+"/"+method, request, reply, opts...)
}

func (c *Client) Close() error { return c.conn.Close() }
