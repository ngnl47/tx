package tests

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/modules/discovery"
	txserver "github.com/ngnl47/tx/server"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestEtcdRegistryLifecycleIntegration(t *testing.T) {
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	if endpoint == "" {
		t.Skip("set TX_ETCD_ENDPOINT to run the etcd integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	registry, err := discovery.NewEtcdRegistry(ctx, discovery.EtcdConfig{
		Endpoints:   []string{endpoint},
		Prefix:      fmt.Sprintf("/tx/tests/discovery-%d", time.Now().UnixNano()),
		LeaseTTL:    5 * time.Second,
		DialTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("create etcd registry: %v", err)
	}
	defer registry.Close()

	directory := discovery.NewServiceDirectory()
	watchCtx, stopWatch := context.WithCancel(ctx)
	watchResult := make(chan error, 1)
	go func() {
		watchResult <- registry.Watch(watchCtx, directory)
	}()

	registration, err := registry.Register(ctx, "txgame", discovery.Instance{
		Services: []string{"game"},
		Endpoint: "127.0.0.1:9000",
		Version:  "test",
		Status:   discovery.StatusStarting,
	})
	if err != nil {
		stopWatch()
		t.Fatalf("register etcd instance: %v", err)
	}
	defer registration.Close(context.Background())
	instanceID := registration.Instance().ID

	if _, ok := directory.NextInstance("game"); ok {
		t.Fatal("starting instance must not be selected by service route")
	}
	if _, ok := directory.LookupInstance(instanceID); ok {
		t.Fatal("starting instance must not be selected by exact route")
	}

	if err := registration.SetStatus(ctx, discovery.StatusRunning); err != nil {
		t.Fatalf("mark instance running: %v", err)
	}
	waitDirectory(t, ctx, directory, func() bool {
		instance, ok := directory.NextInstance("game")
		return ok && instance.ID == instanceID
	})

	if err := registration.SetStatus(ctx, discovery.StatusStopping); err != nil {
		t.Fatalf("mark instance stopping: %v", err)
	}
	waitDirectory(t, ctx, directory, func() bool {
		instance, ok := directory.LookupInstance(instanceID)
		return ok && instance.Status == discovery.StatusStopping
	})
	if _, ok := directory.NextInstance("game"); ok {
		t.Fatal("stopping instance must not be selected by service route")
	}

	if err := registration.Close(ctx); err != nil {
		t.Fatalf("close registration: %v", err)
	}
	waitDirectory(t, ctx, directory, func() bool {
		_, ok := directory.LookupInstance(instanceID)
		return !ok
	})

	stopWatch()
	if err := <-watchResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("watch error = %v, want context canceled", err)
	}
}

func TestConcurrentRuntimesUseDifferentInstanceIDs(t *testing.T) {
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	if endpoint == "" {
		t.Skip("set TX_ETCD_ENDPOINT to run the etcd integration test")
	}
	prefix := uniqueDiscoveryPrefix(t, "concurrent-runtime")
	type result struct {
		runtime *discovery.Runtime
		err     error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			runtime, err := openIntegrationRuntime(t.Context(), endpoint, "txgame", prefix, 2*time.Second)
			results <- result{runtime: runtime, err: err}
		}()
	}
	first := <-results
	second := <-results
	if first.err != nil || second.err != nil {
		if first.runtime != nil {
			_ = first.runtime.Close(context.Background())
		}
		if second.runtime != nil {
			_ = second.runtime.Close(context.Background())
		}
		t.Fatalf("runtime claims failed: first=%v second=%v", first.err, second.err)
	}
	t.Cleanup(func() {
		_ = first.runtime.Close(context.Background())
		_ = second.runtime.Close(context.Background())
	})
	if first.runtime.Instance().ID == second.runtime.Instance().ID {
		t.Fatalf("InstanceID duplicated: %q", first.runtime.Instance().ID)
	}
}

func TestFrameworkDiscoveryAutomaticIdentityAssignsDistinctInstanceIDs(t *testing.T) {
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	if endpoint == "" {
		t.Skip("set TX_ETCD_ENDPOINT to run the etcd integration test")
	}
	prefix := uniqueDiscoveryPrefix(t, "framework-auto-identity")
	firstGame, secondGame := &frameworkDiscoveryIdentityService{name: "game"}, &frameworkDiscoveryIdentityService{name: "game"}
	first := newFrameworkDiscoveryServer(t, endpoint, prefix, "127.0.0.1:9101", firstGame)
	second := newFrameworkDiscoveryServer(t, endpoint, prefix, "127.0.0.1:9102", secondGame)
	if err := first.Start(t.Context(), txserver.RunOptions{Services: []string{"game"}, InstanceEndpoint: "127.0.0.1:9101"}); err != nil {
		t.Fatalf("start first framework server: %v", err)
	}
	t.Cleanup(func() { _ = first.Stop(context.Background()) })
	if err := second.Start(t.Context(), txserver.RunOptions{Services: []string{"game"}, InstanceEndpoint: "127.0.0.1:9102"}); err != nil {
		t.Fatalf("start second framework server: %v", err)
	}
	t.Cleanup(func() { _ = second.Stop(context.Background()) })
	firstID := firstGame.instanceID
	secondID := secondGame.instanceID
	assertGeneratedInstanceIDShape(t, firstID, "txgame")
	assertGeneratedInstanceIDShape(t, secondID, "txgame")
	if firstID == "" || secondID == "" {
		t.Fatalf("automatic InstanceID values = %q, %q", firstID, secondID)
	}
	if firstID == secondID {
		t.Fatalf("automatic InstanceID duplicated: %q", firstID)
	}
}

func TestFrameworkDiscoveryAutomaticIdentityIsDistinctAcrossServices(t *testing.T) {
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	if endpoint == "" {
		t.Skip("set TX_ETCD_ENDPOINT to run the etcd integration test")
	}
	first := &frameworkDiscoveryIdentityService{name: "game"}
	second := &frameworkDiscoveryIdentityService{name: "login"}
	server := newFrameworkDiscoveryServer(t, endpoint, uniqueDiscoveryPrefix(t, "framework-shared-identity"), "127.0.0.1:9103", first, second)
	if err := server.Start(t.Context(), txserver.RunOptions{Services: []string{"game", "login"}, InstanceEndpoint: "127.0.0.1:9103"}); err != nil {
		t.Fatalf("start framework server: %v", err)
	}
	t.Cleanup(func() { _ = server.Stop(context.Background()) })
	assertGeneratedInstanceIDShape(t, first.instanceID, "txgame")
	assertGeneratedInstanceIDShape(t, second.instanceID, "txgame")
	if first.instanceID == "" || second.instanceID == "" {
		t.Fatalf("service InstanceID values = %q, %q", first.instanceID, second.instanceID)
	}
	if first.instanceID == second.instanceID {
		t.Fatalf("service InstanceID values duplicated: %q, %q", first.instanceID, second.instanceID)
	}
}

func assertGeneratedInstanceIDShape(t *testing.T, value, appID string) {
	t.Helper()
	prefix := appID + "-"
	if !strings.HasPrefix(value, prefix) {
		t.Fatalf("InstanceID = %q, want AppID prefix %q", value, prefix)
	}
	if _, err := uuid.Parse(strings.TrimPrefix(value, prefix)); err != nil {
		t.Fatalf("InstanceID = %q, want AppID + UUID: %v", value, err)
	}
}

func TestEtcdRuntimeCloseRevokesMemberLeaseImmediately(t *testing.T) {
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	if endpoint == "" {
		t.Skip("set TX_ETCD_ENDPOINT to run the etcd integration test")
	}
	for _, running := range []bool{false, true} {
		t.Run(fmt.Sprintf("running-%t", running), func(t *testing.T) {
			prefix := uniqueDiscoveryPrefix(t, "runtime-close")
			runtime := newIntegrationRuntime(t, "txgame", prefix, 5*time.Second)
			if running {
				if err := runtime.MarkRunning(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			client, err := clientv3.New(clientv3.Config{Endpoints: []string{endpoint}, DialTimeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			key := prefix + "/instances/" + runtime.Instance().ID
			member, err := client.Get(t.Context(), key)
			if err != nil {
				t.Fatal(err)
			}
			if len(member.Kvs) != 1 || member.Kvs[0].Lease == 0 {
				t.Fatalf("成员未绑定租约: %v", member.Kvs)
			}
			leaseID := clientv3.LeaseID(member.Kvs[0].Lease)
			if err := runtime.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			remaining, err := client.Get(t.Context(), prefix+"/", clientv3.WithPrefix())
			if err != nil {
				t.Fatal(err)
			}
			if len(remaining.Kvs) != 0 {
				t.Fatalf("Close 后残留成员或 work slot: %v", remaining.Kvs)
			}
			lease, err := client.TimeToLive(t.Context(), leaseID)
			if err != nil {
				t.Fatal(err)
			}
			if lease.TTL != -1 {
				t.Fatalf("Close 后租约仍存在: TTL=%d", lease.TTL)
			}
			if err := runtime.Err(); !errors.Is(err, discovery.ErrRuntimeClosed) {
				t.Fatalf("Runtime.Err = %v", err)
			}
		})
	}
}

func uniqueDiscoveryPrefix(t *testing.T, suffix string) string {
	t.Helper()
	return fmt.Sprintf("/tx/tests/%s-%d", suffix, time.Now().UnixNano())
}

func newIntegrationRuntime(t *testing.T, appID, prefix string, leaseTTL time.Duration) *discovery.Runtime {
	t.Helper()
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	runtime, err := openIntegrationRuntime(t.Context(), endpoint, appID, prefix, leaseTTL)
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	t.Cleanup(func() { _ = runtime.Close(context.Background()) })
	return runtime
}

func openIntegrationRuntime(ctx context.Context, endpoint, appID, prefix string, leaseTTL time.Duration) (*discovery.Runtime, error) {
	return discovery.NewRuntime(ctx, discovery.EtcdConfig{
		Endpoints:   []string{endpoint},
		Prefix:      prefix,
		LeaseTTL:    leaseTTL,
		DialTimeout: time.Second,
	}, appID, discovery.Instance{
		Services: []string{"login"},
		Endpoint: "127.0.0.1:9000",
		Status:   discovery.StatusStarting,
	})
}

type frameworkDiscoveryIdentityService struct {
	name       string
	instanceID string
}

func (service *frameworkDiscoveryIdentityService) Init(ctx context.Context) error {
	service.instanceID = txserver.ServiceContext(ctx).Instance().ID
	return nil
}

func newFrameworkDiscoveryServer(t *testing.T, endpoint, prefix, instanceEndpoint string, services ...*frameworkDiscoveryIdentityService) *txserver.Server {
	t.Helper()
	builder := txserver.New(txserver.Config{
		AppID: "txgame",
		Discovery: txserver.DiscoveryConfig{Etcd: discovery.EtcdConfig{
			Endpoints: []string{endpoint}, Prefix: prefix, LeaseTTL: 2 * time.Second, DialTimeout: time.Second,
		}},
	})
	for _, s := range services {
		builder.Services(txserver.ServiceRegistration{
			Spec:     txserver.ServiceSpec{Name: s.name, Requires: []cmod.Requirement{cmod.Require("discovery")}},
			Instance: s,
		})
	}
	server, err := builder.Build()
	if err != nil {
		t.Fatalf("new framework server for %s: %v", instanceEndpoint, err)
	}
	return server
}

func waitDirectory(t *testing.T, ctx context.Context, directory *discovery.ServiceDirectory, condition func() bool) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if condition() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("wait discovery directory: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}
