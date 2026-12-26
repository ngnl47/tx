package server_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/server"
)

// 等待本次启动真正提交，避免以固定延迟把运行期退出测成启动回滚。
func afterRunning(ctx context.Context, app *server.Server, name string, trigger func()) {
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if status, ok := app.ServiceStatus(name); ok && status.State == lifecycle.ServiceRunning {
					trigger()
					return
				}
			}
		}
	}()
}

// 独立连接走 Gate 的首次分配路径。用同步钩子固定窗口，不靠 Watch 到达时间判断登记。
func TestNodeStartupRollbackNeverStrandsOwner(t *testing.T) {
	for _, phase := range []string{"Start", "OpenInput"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			gate := openNetwork(t)
			const uid = 7301
			want := errors.New("后续服务启动失败")
			var nid, selected string
			var resolveErr error
			fail := func() error {
				selected, resolveErr = gate.Authority().Resolve(ctx, uid, "game", true)
				return want
			}
			var events []string
			input := &projectInput{name: "inbox", events: &events, open: fail}
			other := &nodeFixture{start: func(context.Context) error {
				if phase == "Start" {
					return fail()
				}
				return nil
			}}
			app, err := fixtureProject("inbox", input).New(server.Config{AppID: "rollback", Cluster: gate.config}).Services(
				nodeRegistration("game", &nodeFixture{init: func(n *actor.Runtime, _ server.Context) error {
					nid = n.ID()
					return nil
				}}),
				nodeRegistration("pvp", other, cmod.Require("inbox")),
			).Build()
			if err != nil {
				t.Fatal(err)
			}
			if err = app.Start(ctx, server.RunOptions{Services: []string{"game", "pvp"}}); !errors.Is(err, want) {
				t.Fatalf("启动失败原因 %v", err)
			}
			if selected != "" || !errors.Is(resolveErr, cluster.ErrNotFoundEndpoint) {
				t.Errorf("启动回滚前 Gate 已取得首次归属 %q，err=%v", selected, resolveErr)
			}
			if owner, err := gate.Locator.LocateNode(ctx, uid, "game"); err != nil || owner != "" {
				t.Errorf("回滚后仍有 Redis 归属 %q，err=%v", owner, err)
			}
			if ok, err := gate.Confirmed(ctx, nid); ok || err != nil || nid == "" || len(gate.members(t)) != 0 {
				t.Fatalf("回滚不应留下成员或正常退出证明 nid=%q confirmed=%v err=%v", nid, ok, err)
			}
			// 同一 UID 能在替代实例正常启动后绑定，无需人工删除旧位置。
			replacement := &nodeFixture{}
			next, err := server.New(server.Config{AppID: "replacement", Cluster: gate.config}).Services(nodeRegistration("game", replacement)).Build()
			if err != nil {
				t.Fatal(err)
			}
			if err = next.Start(ctx, server.RunOptions{Services: []string{"game"}}); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := next.Stop(ctx); err != nil {
					t.Error(err)
				}
			}()
			if got, err := gate.Authority().Resolve(ctx, uid, "game", true); err != nil || got != replacement.CMods.ActorRuntime.ID() {
				t.Fatalf("替代实例无法接管 uid=%d，owner=%q err=%v", uid, got, err)
			}
		})
	}
}

// StartInput 已在提交点之后。同步 panic 时先完成运行期排水，才能允许下一代接管。
func TestCommittedInputPanicDrainsPublishedOwner(t *testing.T) {
	gate := openNetwork(t)
	ctx := t.Context()
	const uid = 1001
	failure := errors.New("启动领取时 panic")
	var events []string
	var owner string
	var bindErr error
	input := &projectInput{name: "input", events: &events, open: func() error { return nil }, start: func() {
		owner, bindErr = gate.Authority().Resolve(ctx, uid, "game", true)
		panic(failure)
	}}
	flushed := false
	service := &nodeFixture{flush: func(context.Context) error { flushed = true; return nil }}
	app, err := fixtureProject("input", input).New(server.Config{AppID: "input-panic", Cluster: gate.config}).Services(nodeRegistration("game", service, cmod.Require("input"))).Build()
	if err != nil {
		t.Fatal(err)
	}
	defer app.Stop(ctx)
	func() {
		defer func() {
			if v := recover(); v != failure {
				t.Fatalf("未保留原始 panic %v", v)
			}
		}()
		_ = app.Start(ctx, server.RunOptions{Services: []string{"game"}})
	}()
	if bindErr != nil || owner == "" || !flushed {
		t.Fatalf("首次归属 %q, err=%v, flush=%v", owner, bindErr, flushed)
	}
	if confirmed, err := gate.Confirmed(ctx, owner); !confirmed || err != nil {
		t.Fatalf("已公布实例收尾后缺少退出证明 %v, %v", confirmed, err)
	}
}
