package server_test

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/modules/gate"
	txrpc "github.com/ngnl47/tx/modules/rpc"
	txruntime "github.com/ngnl47/tx/runtime"
	"github.com/ngnl47/tx/server"
	"google.golang.org/grpc"
	pb "google.golang.org/grpc/interop/grpc_testing"
)

type rpcReceiver struct {
	pb.UnimplementedLoadBalancerStatsServiceServer
	CMods struct{ RPC txrpc.Registrar }

	t        *testing.T
	instance discovery.Instance
	provider txruntime.Provider
}

func (s *rpcReceiver) Init(ctx context.Context) error {
	c := server.ServiceContext(ctx)
	s.instance, s.provider = c.Instance(), c.Runtime()
	denied(s.t, "rpc-client", func() { c.CModRPCClient() })
	if c.CModRPC().Endpoint() != s.CMods.RPC.Endpoint() {
		return errors.New("动态与静态登记入口使用了不同监听")
	}
	if _, ok := s.CMods.RPC.(interface{ Stop(context.Context) error }); ok {
		return errors.New("服务取得了宿主关闭权")
	}
	return s.CMods.RPC.Register(func(r grpc.ServiceRegistrar) error {
		pb.RegisterLoadBalancerStatsServiceServer(r, s)
		return nil
	})
}

func (s *rpcReceiver) GetClientStats(ctx context.Context, req *pb.LoadBalancerStatsRequest) (*pb.LoadBalancerStatsResponse, error) {
	if txruntime.ProviderFrom(ctx) != s.provider {
		return nil, errors.New("调用未绑定接收实例的 Provider")
	}
	return &pb.LoadBalancerStatsResponse{RpcsByPeer: map[string]int32{s.instance.ID: req.NumRpcs}}, nil
}

type rpcCaller struct {
	CMods struct{ RPCClient txrpc.Client }
	t     *testing.T
}

func (s *rpcCaller) Init(ctx context.Context) error {
	c := server.ServiceContext(ctx)
	denied(s.t, "rpc", func() { c.CModRPC() })
	denied(s.t, "discovery", func() { c.CModDiscovery() })
	instance := c.Instance()
	if _, published := instance.Endpoints["rpc"]; published || instance.Endpoint != "" {
		return errors.New("纯出站服务公布了 RPC 监听")
	}
	if c.CModRPCClient() != s.CMods.RPCClient {
		return errors.New("动态与静态客户端授权不一致")
	}
	if _, ok := s.CMods.RPCClient.(interface{ Close(context.Context) error }); ok {
		return errors.New("服务取得了连接池关闭权")
	}
	return nil
}

type rpcForwarder struct {
	CMods struct{ RPCClient txrpc.Client }
}

func (*rpcForwarder) Start(cmod.Context) error { return nil }

func (m *rpcForwarder) project() server.Project {
	return server.Project{CMods: []cmod.Registration{cmod.Define(
		cmod.Spec{Name: "forwarder", Requires: []cmod.Requirement{cmod.Require("rpc-client")}},
		func(cmod.Unit) (*rpcForwarder, error) { return m, nil },
	)}}
}

func TestAssemblyRPCClientRequiresDirectGrant(t *testing.T) {
	m := &rpcForwarder{}
	app, err := m.project().New(server.Config{AppID: "grant"}).Services(
		registration("caller", &rpcCaller{t: t}, cmod.Require("forwarder")),
	).Build()
	if err != nil {
		t.Fatal(err)
	}
	err = app.Start(t.Context(), server.RunOptions{Services: []string{"caller"}})
	if err == nil {
		_ = app.Stop(t.Context())
	}
	if err == nil || !strings.Contains(err.Error(), "CMods.RPCClient") || m.CMods.RPCClient != nil {
		t.Fatalf("间接声明未在资源启动前被拒绝，错误 %v", err)
	}
}

type grantGate struct {
	*gate.Gate
	id string
}

func (g *grantGate) Init(ctx context.Context) error {
	view := server.ServiceContext(ctx)
	g.id = view.Instance().ID
	var err error
	g.Gate, err = gate.New(gate.Options{
		ID: g.id, Listen: "127.0.0.1:0", Locator: view.CModLocator(), OneWay: view.CModOneWay(), RPC: view.CModRPC(),
	})
	return err
}

func (g *grantGate) Drain(ctx context.Context) error {
	if g.Gate == nil {
		return nil
	}
	return g.Shutdown(ctx)
}

func (g *grantGate) Stop(ctx context.Context) error { return g.Drain(ctx) }

// 三个服务共用进程目录，只有直接声明 rpc-client 的服务能发起 Gate 确认命令。
func TestGateCommandsRequireDirectRPCClient(t *testing.T) {
	cfg := server.Config{AppID: "gate-grant", Cluster: testClusterConfig(t)}
	cfg.Discovery.Etcd = discovery.EtcdConfig{
		Endpoints: cfg.Cluster.Endpoints, Prefix: "/" + cfg.Cluster.Namespace, LeaseTTL: 5 * time.Second,
	}
	direct, indirect, plain := &nodeFixture{}, &nodeFixture{}, &nodeFixture{}
	peer, forwarder := &grantGate{}, &rpcForwarder{}
	app, err := forwarder.project().New(cfg).Services(
		nodeRegistration("direct", direct, cmod.Require("rpc-client")),
		nodeRegistration("indirect", indirect, cmod.Require("forwarder")),
		nodeRegistration("plain", plain),
		registration("gate", peer, cmod.Require("locator"), cmod.Require("oneway"), cmod.Require("rpc"), cmod.Require("discovery")),
	).Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err = app.Start(ctx, server.RunOptions{Services: []string{"direct", "indirect", "plain", "gate"}}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := app.Stop(ctx); err != nil {
			t.Error(err)
		}
	}()
	if forwarder.CMods.RPCClient == nil {
		t.Fatal("项目模组应独立取得客户端")
	}
	target := actor.Target{Kind: actor.Conn, GID: peer.id, ID: 42}
	for _, service := range []*nodeFixture{indirect, plain} {
		n := service.CMods.OneWay
		online, err := n.Gates().IsOnline(ctx, target)
		if online || !errors.Is(err, link.ErrRPCClientRequired) {
			t.Fatalf("服务 %s 无权调用，在线=%v 错误=%v", service.CMods.ActorRuntime.Name(), online, err)
		}
	}
	if online, err := direct.CMods.OneWay.Gates().IsOnline(ctx, target); online || err != nil {
		t.Fatalf("服务直接获得客户端，应确认 CID 不在线，在线=%v 错误=%v", online, err)
	}
}

// 同名方法分别归两个实例。项目模组可以调用，装配它的服务不能取得同一客户端。
func TestAssemblyInstanceUnary(t *testing.T) {
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	if endpoint == "" {
		t.Skip("需要隔离的 etcd")
	}
	for _, names := range [][]string{{"left", "right", "caller"}, {"caller", "right", "left"}} {
		t.Run(strings.Join(names, "+"), func(t *testing.T) {
			cfg := server.Config{AppID: "rpc-instance"}
			cfg.Discovery.Etcd = discovery.EtcdConfig{
				Endpoints: []string{endpoint}, Prefix: "/tx/tests/rpc-instance/" + rand.Text(),
				LeaseTTL: 5 * time.Second,
			}
			left, right := &rpcReceiver{t: t}, &rpcReceiver{t: t}
			caller, forwarder := &rpcCaller{t: t}, &rpcForwarder{}
			app, err := forwarder.project().New(cfg).Services(
				registration("left", left, cmod.Require("rpc"), cmod.Require("discovery")),
				registration("right", right, cmod.Require("rpc"), cmod.Require("forwarder")),
				registration("caller", caller, cmod.Require("rpc-client")),
			).Build()
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			opts := server.RunOptions{
				Services: names, RPCListen: "127.0.0.1:0",
				ServiceEndpoints: map[string]map[string]string{
					"left":   {"rpc": "127.0.0.1:0"},
					"caller": {"rpc": "127.0.0.1:9102"},
				},
			}
			if err := app.Start(ctx, opts); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := app.Stop(t.Context()); err != nil {
					t.Error(err)
				}
			}()
			if left.instance.ID == right.instance.ID || left.instance.Endpoint == right.instance.Endpoint {
				t.Fatal("组合部署复用了实例身份或监听")
			}
			if left.provider == right.provider || caller.CMods.RPCClient == forwarder.CMods.RPCClient {
				t.Fatal("组合部署复用了 Provider 或客户端")
			}
			for _, dst := range []*rpcReceiver{left, right} {
				if ep, duplicate := dst.instance.Endpoints["rpc"]; duplicate || dst.instance.Endpoint != dst.CMods.RPC.Endpoint() {
					t.Errorf("实例 RPC 端点不唯一或与监听不符，Endpoint=%q，Endpoints[rpc]=%q", dst.instance.Endpoint, ep)
				}
				for _, source := range []txrpc.Client{caller.CMods.RPCClient, forwarder.CMods.RPCClient} {
					client := pb.NewLoadBalancerStatsServiceClient(source.Target(dst.instance.ID))
					got, err := client.GetClientStats(ctx, &pb.LoadBalancerStatsRequest{NumRpcs: 5})
					if err != nil || got.GetRpcsByPeer()[dst.instance.ID] != 5 {
						t.Fatalf("首次定向调用 %s，返回 %v，错误 %v", dst.instance.ID, got, err)
					}
				}
			}
		})
	}
}
