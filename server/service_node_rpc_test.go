package server_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster"

	"github.com/dobyte/due/v2/cluster/node"
	dueproto "github.com/dobyte/due/v2/encoding/proto"
	"github.com/ngnl47/tx/modules/actor/call"
	"github.com/ngnl47/tx/modules/actor/lifecycle"
	"github.com/ngnl47/tx/server"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// 组合与拆分均走原生 Node；首条 Call 和有序 Tell 不经旧宿主或 Slot 控制面。
func TestServiceNodesFormalRPC(t *testing.T) {
	for _, combined := range []bool{true, false} {
		t.Run(fmt.Sprint(combined), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			members := newRPCNodeRegistry()
			bindings := &locatedCloseRecords{nodes: make(map[int64]string)}
			network := &nodeTestTransport{members: members, clients: map[string]*grpc.ClientConn{}}
			defer network.Close()
			proxies := map[string]*node.Proxy{}
			seen := make(chan byte, 4)
			var roomCalls, wireTells atomic.Int32
			registration := func(name string, uid int64) server.ServiceRegistration {
				return server.ServiceRegistration{
					Spec: server.ServiceSpec{Name: name, Requires: []server.CModID{server.CModNode}},
					Node: &server.NodeSpec{Factory: func(_ server.Context, id server.NodeIdentity) (*node.Node, error) {
						n := node.NewNode(node.WithID(id.ID), node.WithName(id.Name), node.WithAddr("127.0.0.1:0"), node.WithRegistry(members), node.WithLocator(bindings), node.WithCodec(dueproto.DefaultCodec), node.WithLinkerConnNum(1), node.WithTransporter(network))
						proxies[name] = n.Proxy()
						if name == "pvp" {
							n.Proxy().Router().SetPreRouteHandler(func(node.Context) { wireTells.Add(1) })
						}
						return n, nil
					}},
					Factory: func(c server.Context) (server.Service, error) {
						p := c.CModNode()
						entities, err := lifecycle.New(p, name, 4, func(ctx context.Context, id int64) error {
							if id != uid {
								return fmt.Errorf("目标 %d 不属于当前服务", id)
							}
							return nil
						})
						if err != nil {
							return nil, err
						}
						kind := entities.Kind()
						if err = kind.AddMethod(101, func(c node.Context, input any) ([]byte, error) {
							if err := call.RequireSource(c.Context(), call.Cluster); err != nil {
								return nil, err
							}
							in, ok := input.(*wrapperspb.BytesValue)
							if !ok || in == nil || c.Actor().ID() != uid {
								return nil, fmt.Errorf("请求类型或目标错误")
							}
							if name == "game" {
								if string(in.Value) == "local" {
									return in.Value, nil
								}
								client, err := network.NewClient("direct://" + proxies["pvp"].GetID())
								if err != nil {
									return nil, err
								}
								out := new(wrapperspb.BytesValue)
								if err = client.Call(c.Context(), "test.Actor", "Echo", in, out); err != nil {
									return nil, err
								}
								return out.Value, nil
							}
							roomCalls.Add(1)
							return in.Value, nil
						}); err != nil {
							return nil, err
						}
						if err = kind.AddMethod(102, func(c node.Context, _ any) ([]byte, error) {
							message := new(wrapperspb.BytesValue)
							if err := c.Parse(message); err != nil {
								t.Error(err)
								return nil, err
							}
							roomCalls.Add(1)
							seen <- message.Value[0]
							return nil, nil
						}); err != nil {
							return nil, err
						}
						if err = kind.Expose(102, node.ActorRoute{RouteOptions: node.StatefulRoute, Handler: func(c node.Context) {
							if err := c.Next(); err != nil {
								t.Error(err)
							}
						}}); err != nil {
							return nil, err
						}
						p.AddServiceProvider("test.Actor", &nativeEchoDesc, &nativeEchoService{entities: entities, uid: uid})
						return initService{}, nil
					},
				}
			}
			start := func(selected ...string) *server.Server {
				app, err := server.New(server.Config{AppID: "native-nodes"}).Services(registration("game", 1), registration("pvp", 2)).Build()
				if err != nil {
					t.Fatal(err)
				}
				if err = app.Start(ctx, server.RunOptions{Services: selected}); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := app.Stop(context.Background()); err != nil {
						t.Error(err)
					}
				})
				return app
			}
			var apps []*server.Server
			if combined {
				apps = append(apps, start("pvp", "game"))
			} else {
				apps = append(apps, start("game"), start("pvp"))
			}
			if err := proxies["pvp"].BindNode(ctx, 2); err != nil {
				t.Fatal(err)
			}
			if proxies["game"].GetID() == proxies["pvp"].GetID() {
				t.Fatal("双 Node 共享身份")
			}
			caller, err := network.NewClient("direct://" + proxies["game"].GetID())
			if err != nil {
				t.Fatal(err)
			}
			out := new(wrapperspb.BytesValue)
			if err = caller.Call(ctx, "test.Actor", "Echo", wrapperspb.Bytes([]byte("first")), out); err != nil || string(out.Value) != "first" || roomCalls.Load() != 1 || network.calls.Load() != 2 {
				t.Fatalf("冷激活/跨 Node Call: %v %v room=%d wire=%d", out, err, roomCalls.Load(), network.calls.Load())
			}
			sender := nativeGateClient(t, ctx, "gate-client", 2, members, bindings)
			for i := byte(0); i < 3; i++ {
				if err := proxies["game"].Deliver(ctx, &cluster.DeliverArgs{NID: proxies["pvp"].GetID(), UID: 2, Message: &cluster.Message{Route: 102, Data: wrapperspb.Bytes([]byte{i})}}); err != nil {
					t.Fatal(err)
				}
			}
			for i := byte(0); i < 3; i++ {
				select {
				case got := <-seen:
					if got != i {
						t.Fatalf("Tell 顺序: %d != %d", got, i)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			// 不同发送源不承诺混发全序；先确认前三条，再验证无 Node 的 Gate 入口。
			body, err := proto.Marshal(wrapperspb.Bytes([]byte{3}))
			if err != nil {
				t.Fatal(err)
			}
			sendNativeFrame(t, sender, 102, body)
			select {
			case got := <-seen:
				if got != 3 {
					t.Fatalf("Gate Tell: %d", got)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if wireTells.Load() != 4 || roomCalls.Load() != 5 {
				t.Fatalf("重复/绕过原生接纳: wire=%d room=%d", wireTells.Load(), roomCalls.Load())
			}
			roomClient, err := network.NewClient("direct://" + proxies["pvp"].GetID())
			if err != nil {
				t.Fatal(err)
			}
			if err = apps[len(apps)-1].Stop(ctx); err != nil {
				t.Fatal(err)
			}
			short, stop := context.WithTimeout(ctx, 80*time.Millisecond)
			err = roomClient.Call(short, "test.Actor", "Echo", wrapperspb.Bytes([]byte("late")), new(wrapperspb.BytesValue))
			stop()
			if err == nil || roomCalls.Load() != 5 {
				t.Fatalf("关闭后仍接纳: %v room=%d", err, roomCalls.Load())
			}
			if !combined {
				// 这里只关闭独立 PVP 进程；另一个 Game 进程仍可处理自己的请求。
				out := new(wrapperspb.BytesValue)
				if err := caller.Call(ctx, "test.Actor", "Echo", wrapperspb.Bytes([]byte("local")), out); err != nil || string(out.Value) != "local" {
					t.Fatalf("PVP 进程关闭影响 Game: %v %v", out, err)
				}
			}
		})
	}
}

type nativeEchoService struct {
	entities *lifecycle.Entities
	uid      int64
}

func (s *nativeEchoService) Echo(ctx context.Context, in *wrapperspb.BytesValue) (*wrapperspb.BytesValue, error) {
	a, _, err := s.entities.Activate(ctx, s.uid)
	if err != nil {
		return nil, err
	}
	// 直接交出 gRPC 已解码的独立对象，不在邮箱边界二次序列化。
	out, err := call.Do(call.WithSource(ctx, call.Cluster), a, call.Request{UID: s.uid, Route: 101, Input: in})
	return wrapperspb.Bytes(out), err
}

var nativeEchoDesc = grpc.ServiceDesc{ServiceName: "test.Actor", HandlerType: (*interface {
	Echo(context.Context, *wrapperspb.BytesValue) (*wrapperspb.BytesValue, error)
})(nil), Methods: []grpc.MethodDesc{{MethodName: "Echo", Handler: func(s any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(wrapperspb.BytesValue)
	if err := decode(in); err != nil {
		return nil, err
	}
	run := func(ctx context.Context, in any) (any, error) {
		return s.(*nativeEchoService).Echo(ctx, in.(*wrapperspb.BytesValue))
	}
	if interceptor == nil {
		return run(ctx, in)
	}
	return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: s, FullMethod: "/test.Actor/Echo"}, run)
}}}}
