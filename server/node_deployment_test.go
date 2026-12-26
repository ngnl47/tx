package server_test

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/server"
	"google.golang.org/grpc"
	pb "google.golang.org/grpc/interop/grpc_testing"
)

// 同进程两次启动互换监听地址。单向地址来自部署文件，业务端点由实例宿主公布。
func TestNodeDeploymentRestart(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TX_CLUSTER_CONFIG", dir)
	observer := openUnaryNetwork(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	verify := func(address, host string) {
		t.Helper()
		h, p, err := net.SplitHostPort(address)
		check(err)
		if h != host || p == "" || p == "0" {
			t.Fatalf("公布地址=%s，期望主机 %s 和实际端口", address, host)
		}
		conn, err := net.DialTimeout("tcp", address, time.Second)
		check(err)
		check(conn.Close())
	}
	run := func(node, unary string) {
		cfg := fmt.Sprintf("[cluster.node]\naddr = '%s:0'\n", node)
		check(os.WriteFile(filepath.Join(dir, "etc.toml"), []byte(cfg), 0600))
		var directory discovery.Directory
		game := &nodeFixture{init: func(_ *actor.Runtime, c server.Context) error {
			directory = c.CModDiscovery()
			return c.CModRPC().Register(func(r grpc.ServiceRegistrar) error {
				pb.RegisterLoadBalancerStatsServiceServer(r, pb.UnimplementedLoadBalancerStatsServiceServer{})
				return nil
			})
		}}
		app, err := server.New(observer.configFor("node-address")).Services(
			nodeRegistration("game", game, cmod.Require("rpc"), cmod.Require("discovery")),
		).Build()
		check(err)
		check(app.Start(ctx, server.RunOptions{Services: []string{"game"}, RPCListen: unary + ":0", InstanceEndpoint: unary + ":0"}))
		defer func() {
			check(app.Stop(ctx))
			if members := observer.members(t); len(members) != 0 {
				t.Fatalf("退出后仍有登记 %v", members)
			}
		}()
		members := observer.members(t)
		if len(members) != 1 || members[0].ID != game.CMods.ActorRuntime.ID() {
			t.Fatalf("通信登记 %v", members)
		}
		u, err := url.Parse(members[0].Endpoint)
		check(err)
		if u.Scheme != "oneway" {
			t.Fatal(u)
		}
		verify(u.Host, node)
		instance, ok := directory.LookupInstance(members[0].ID)
		if !ok {
			t.Fatal("同一实例缺少业务登记")
		}
		verify(instance.Endpoint, unary)
	}
	run("127.0.0.1", "localhost")
	run("localhost", "127.0.0.1")
}
