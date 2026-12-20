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

	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/server"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// 同进程重新启动时交换两个内部监听的主机名。用独立观察者核对公布值与实际监听。
func TestNodeDeploymentRestart(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("DUE_ETC", dir)
	observer := openNetwork(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	verify := func(kind, scheme, host string) {
		t.Helper()
		members, err := observer.Registry.Services(ctx, kind)
		check(err)
		if len(members) != 1 {
			t.Fatalf("%s 登记数量=%d", kind, len(members))
		}
		u, err := url.Parse(members[0].Endpoint)
		check(err)
		if u.Scheme != scheme || u.Hostname() != host || u.Port() == "" || u.Port() == "0" {
			t.Fatalf("%s 公布地址=%s，期望 %s://%s 和实际端口", kind, u, scheme, host)
		}
		conn, err := net.DialTimeout("tcp", u.Host, time.Second)
		check(err)
		conn.Close()
	}
	run := func(node, mesh string) {
		cfg := fmt.Sprintf("[cluster.node]\naddr = '%s:0'\n[transport.grpc.server]\naddr = '%s:0'\n", node, mesh)
		check(os.WriteFile(filepath.Join(dir, "etc.toml"), []byte(cfg), 0600))
		app, err := server.New(server.Config{AppID: "node-address", Cluster: observer.config}).Services(server.ServiceRegistration{
			Spec: server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode}},
			Factory: func(c server.Context) (server.Service, error) {
				return initService{}, c.CModNode().RegisterService(&healthpb.Health_ServiceDesc, health.NewServer())
			},
		}).Build()
		check(err)
		check(app.Start(ctx, server.RunOptions{Services: []string{"game"}}))
		defer func() {
			check(app.Stop(ctx))
			for _, kind := range []string{cluster.Node, cluster.Mesh} {
				members, err := observer.Registry.Services(ctx, kind)
				check(err)
				if len(members) != 0 {
					t.Fatalf("退出后仍有 %s 登记 %v", kind, members)
				}
			}
		}()
		verify(cluster.Node, "drpc", node)
		verify(cluster.Mesh, "grpc", mesh)
	}
	run("127.0.0.1", "localhost")
	run("localhost", "127.0.0.1")
}
