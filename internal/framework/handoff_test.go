package framework

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/modules/control"
	controlpb "github.com/ngnl47/tx/modules/control/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// 运维侧可仅凭 WaitDrained 决定下一步。即使未调用 Stop，也必须得到真实的持久化结果。
func TestControlDrainedRequiresFinalWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	writes, stops := 0, 0
	failure := errors.New("final write rejected")
	app, err := New(Config{AppID: "handoff"}, WithService(flushTestService{
		testService: testService{spec: Spec{Name: "game"}, stop: func(context.Context) error { stops++; return nil }},
		flush: func(context.Context) error {
			writes++
			if writes == 1 {
				return failure
			}
			return nil
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(ctx, RunOptions{Services: []string{"game"}, ControlListen: "127.0.0.1:0"}); err != nil {
		t.Fatal(err)
	}
	defer app.Stop(context.Background())
	conn, err := grpc.NewClient(app.control.Endpoint(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := controlpb.NewLifecycleServiceClient(conn)
	if _, err = client.Drain(ctx, &controlpb.Empty{}); err != nil {
		t.Fatal(err)
	}
	if res, waitErr := client.WaitDrained(ctx, &controlpb.Empty{}); waitErr == nil || !strings.Contains(waitErr.Error(), failure.Error()) || app.Status().State != control.StateFailed {
		t.Fatalf("写回失败应保留依赖并报告失败，实际 %v err=%v writes=%d", res, waitErr, writes)
	}
	if stops != 0 || writes != 1 || app.Context() == nil {
		t.Fatalf("写回失败时资源状态错误 writes=%d stops=%d", writes, stops)
	}
	if _, err = client.Drain(ctx, &controlpb.Empty{}); err != nil {
		t.Fatal(err)
	}
	if res, waitErr := client.WaitDrained(ctx, &controlpb.Empty{}); waitErr != nil || res.GetState() != controlpb.LifecycleState_LIFECYCLE_STATE_DRAINED || app.Status().State != control.StateDrained || writes != 2 || stops != 0 {
		t.Fatalf("重试完成后的交接状态错误 %v err=%v writes=%d stops=%d", res, waitErr, writes, stops)
	}
	if err = app.Stop(ctx); err != nil || stops != 1 || writes != 2 {
		t.Fatalf("物理关闭应只释放一次 err=%v writes=%d stops=%d", err, writes, stops)
	}
}

// 模拟交接已完成、运维响应尚未交给 gRPC 编码时恰好收到关闭请求。
type pendingControlReply struct {
	*Server
	entered, release chan struct{}
}

func (r *pendingControlReply) WaitDrained(ctx context.Context) error {
	if err := r.Server.WaitDrained(ctx); err != nil {
		return err
	}
	close(r.entered)
	select {
	case <-r.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestStopWaitsForDrainedReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var stopped int
	app, err := New(Config{AppID: "control-reply"}, WithService(testService{
		spec: Spec{Name: "game"},
		stop: func(context.Context) error { stopped++; return nil },
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(ctx, RunOptions{Services: []string{"game"}}); err != nil {
		t.Fatal(err)
	}
	defer app.Stop(context.Background())
	reply := &pendingControlReply{app, make(chan struct{}), make(chan struct{})}
	root := app.runtime.lifecycle
	app.control, err = control.StartServer(root, "127.0.0.1:0", control.ServerOptions{Lifecycle: reply})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(app.control.Endpoint(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := controlpb.NewLifecycleServiceClient(conn)
	if _, err = client.Drain(ctx, &controlpb.Empty{}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		result, err := client.WaitDrained(ctx, &controlpb.Empty{})
		if err == nil && result.GetState() != controlpb.LifecycleState_LIFECYCLE_STATE_DRAINED {
			err = errors.New("控制口未返回 Drained")
		}
		done <- err
	}()
	select {
	case <-reply.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	short, leave := context.WithTimeout(ctx, 30*time.Millisecond)
	defer leave()
	err = app.Stop(short)
	close(reply.release)
	if !errors.Is(err, context.DeadlineExceeded) || stopped != 1 || root.Err() != nil {
		t.Errorf("等待控制响应时应已关闭服务且保留根，Stop=%v 服务停止次数=%d root=%v", err, stopped, root.Err())
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if err = app.Stop(ctx); err != nil || stopped != 1 || root.Err() == nil {
		t.Fatalf("续做应交付控制响应后取消根，Stop=%v 服务停止次数=%d root=%v", err, stopped, root.Err())
	}
}

func TestMissingHandoffFailsBeforeServiceInit(t *testing.T) {
	for _, id := range []CModID{CModEntityHost, CModProcedure} {
		t.Run(string(id), func(t *testing.T) {
			var events []string
			mod := &cmodLifecycleFake{id: id, events: &events}
			app, err := New(Config{AppID: "missing"}, WithService(testService{
				spec: Spec{Name: "game"}, mods: []CMod{Borrow(id, mod, nil)},
				start: func(Context) error { t.Fatal("缺少收尾接线时仍初始化了业务"); return nil },
			}))
			if err != nil {
				t.Fatal(err)
			}
			if err = app.Start(t.Context(), RunOptions{Services: []string{"game"}}); err == nil || !strings.Contains(err.Error(), "缺少") || len(events) != 0 {
				t.Fatalf("未报告接线错误 %v", err)
			}
		})
	}
}

// 正常退出证明不能由回滚或致命退出签发。
func TestAbnormalExitNeverConfirmsHandoff(t *testing.T) {
	for _, startup := range []bool{false, true} {
		var events []string
		node := &progressCMod{cmodLifecycleFake: cmodLifecycleFake{id: "game", events: &events}}
		failure := errors.New("业务身份失效")
		app, err := New(Config{AppID: "abnormal"}, WithService(testService{spec: Spec{Name: "game"}, mods: []CMod{Borrow(CModEntityHost, node, nil)}, start: func(Context) error {
			if startup {
				return failure
			}
			return nil
		}}))
		if err != nil {
			t.Fatal(err)
		}
		err = app.Start(t.Context(), RunOptions{Services: []string{"game"}})
		if startup {
			if !errors.Is(err, failure) {
				t.Fatal(err)
			}
		} else {
			if err != nil {
				t.Fatal(err)
			}
			app.reportFatal(failure)
			waitClosed(t, app.stopDone)
			if !errors.Is(app.stopErr, failure) || app.Status().State != control.StateFailed {
				t.Fatalf("致命关闭 %v %v", app.stopErr, app.Status())
			}
		}
		for _, event := range events {
			if event == "confirm:game" {
				t.Fatalf("异常退出签发了正常证明 %v", events)
			}
		}
	}
}
