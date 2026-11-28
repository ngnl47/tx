package server_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster/node"
	"github.com/dobyte/due/v2/registry"
	"github.com/ngnl47/tx/server"
)

// due 的 Destroy 只记录注销错误；正式 Run 必须取得组件保存的结果。
func TestRunReturnsDueDeregisterError(t *testing.T) {
	t.Chdir(t.TempDir())
	want := errors.New("etcd 删除和撤租均未确认")
	members := &shutdownRegistry{nodeRegistry: &nodeRegistry{}, failure: want}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	app, err := server.New(server.Config{AppID: "due-close-result"}).CMods(members).
		Services(server.ServiceRegistration{
			Node: &server.NodeSpec{Requires: []server.CModID{members.Spec().ID}, Factory: func(_ server.Context, id server.NodeIdentity) (*node.Node, error) {
				return node.NewNode(node.WithID(id.ID), node.WithName(id.Name), node.WithAddr("127.0.0.1:0"),
					node.WithRegistry(members), node.WithLocator(nodeLocator{})), nil
			}},
			Spec:    server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode}},
			Factory: func(server.Context) (server.Service, error) { return &stopAfterStart{cancel}, nil },
		}).Build()
	if err != nil {
		t.Fatal(err)
	}
	err = app.Run(ctx, server.RunOptions{Services: []string{"game"}})
	if os.Getenv("TX_DUE_DEREGISTER_EXIT_CHILD") == "1" {
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	if !errors.Is(err, want) || members.removed.Load() != 1 || !members.stopped.Load() {
		t.Fatalf("Run=%v, 注销次数=%d, 资源关闭=%v", err, members.removed.Load(), members.stopped.Load())
	}
	childCtx, stopChild := context.WithTimeout(t.Context(), 10*time.Second)
	defer stopChild()
	child := exec.CommandContext(childCtx, os.Args[0], "-test.run=^TestRunReturnsDueDeregisterError$")
	child.Dir = t.TempDir()
	child.Env = append(os.Environ(), "TX_DUE_DEREGISTER_EXIT_CHILD=1")
	output, err := child.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(string(output), want.Error()) {
		t.Fatalf("子进程退出=%v output=%s", err, output)
	}
}

type stopAfterStart struct{ cancel context.CancelFunc }

func (*stopAfterStart) Init(context.Context) error { return nil }
func (s *stopAfterStart) Start(context.Context) error {
	time.AfterFunc(10*time.Millisecond, s.cancel)
	return nil
}

type shutdownRegistry struct {
	*nodeRegistry
	failure error
	removed atomic.Int32
	stopped atomic.Bool
	mu      sync.Mutex
	result  error
}

func (*shutdownRegistry) Spec() server.CModSpec          { return server.CModSpec{ID: "members"} }
func (*shutdownRegistry) Start(server.CModContext) error { return nil }
func (r *shutdownRegistry) Stop(context.Context) error   { r.stopped.Store(true); return nil }
func (r *shutdownRegistry) Deregister(context.Context, *registry.ServiceInstance) error {
	r.removed.Add(1)
	r.mu.Lock()
	r.result = r.failure
	r.mu.Unlock()
	return r.failure
}
func (r *shutdownRegistry) ShutdownError() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.result
}

// 已发生的注销错误不能因业务 Flush 失败、尚未走到 CMod.Stop 而丢失。
func TestShutdownJoinsRecordedErrorWithFlushFailure(t *testing.T) {
	t.Chdir(t.TempDir())
	removeErr, flushErr := errors.New("Gate 注销失败"), errors.New("bucket 17 写回失败")
	members := &shutdownRegistry{failure: removeErr}
	svc := &failedFlushService{members: members, err: flushErr}
	app, err := server.New(server.Config{AppID: "joined-close-result"}).CMods(members).Services(server.ServiceRegistration{
		Spec:    server.ServiceSpec{Name: "world", Requires: []server.CModID{members.Spec().ID}},
		Factory: func(server.Context) (server.Service, error) { return svc, nil },
	}).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context(), server.RunOptions{Services: []string{"world"}}); err != nil {
		t.Fatal(err)
	}
	err = app.Stop(t.Context())
	if !errors.Is(err, removeErr) || !errors.Is(err, flushErr) || members.stopped.Load() {
		t.Fatalf("Stop=%v, 依赖提前关闭=%v", err, members.stopped.Load())
	}
	// 测试宿主不退出，显式恢复写入后释放自己的资源；注销不再发起。
	svc.err = nil
	err = app.Stop(t.Context())
	if !errors.Is(err, removeErr) || !members.stopped.Load() || members.removed.Load() != 1 {
		t.Fatalf("cleanup=%v", err)
	}
}

type failedFlushService struct {
	members    *shutdownRegistry
	err        error
	removeOnce sync.Once
}

func (*failedFlushService) Init(context.Context) error { return nil }
func (s *failedFlushService) Drain(ctx context.Context) error {
	s.removeOnce.Do(func() { _ = s.members.Deregister(ctx, &registry.ServiceInstance{Kind: "gate", ID: "gate-1"}) })
	return nil
}
func (s *failedFlushService) Flush(context.Context) error { return s.err }
