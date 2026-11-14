package actorhost

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestIdleClosingAcceptsOrderedMessagesAfterCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cleanup := make(chan struct{})
		var release sync.Once
		loads := 0
		var handled []string
		r := New(2, time.Minute, func(Context) (*Behavior, error) {
			loads++
			first := loads == 1
			return &Behavior{
				IdlePassivation: time.Second,
				Receive: func(_ Context, message any) (any, error) {
					handled = append(handled, message.(string))
					return message, nil
				},
				OnDeactivateAfter: func(Context) error {
					if first {
						<-cleanup
					}
					return nil
				},
			}, nil
		})
		defer func() {
			release.Do(func() { close(cleanup) })
			if err := r.Drain(context.Background()); err != nil {
				t.Error(err)
			}
		}()
		id := Identity{"role", "idle"}
		if _, err := r.Call(context.Background(), id, "first"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if r.Probe(id).State != Closing {
			t.Fatal("尚未进入 idle 清理")
		}
		var waiting []*Future
		for _, message := range []string{"second", "third"} {
			future, err := r.Submit(id, message)
			if err != nil {
				t.Fatalf("idle 清理期间应接纳后续消息 %q: %v", message, err)
			}
			waiting = append(waiting, future)
		}
		if _, err := r.Submit(id, "overflow"); !errors.Is(err, ErrMailboxFull) {
			t.Fatalf("清理期间应保留原邮箱容量: %v", err)
		}
		synctest.Wait()
		if loads != 1 || !reflect.DeepEqual(handled, []string{"first"}) {
			t.Fatalf("旧清理未完成便启动下一代: loads=%d handled=%v", loads, handled)
		}
		if state := r.Probe(id); state.State != Closing || state.PendingMessages != 2 {
			t.Fatalf("清理期间待办未如实保留: %+v", state)
		}
		release.Do(func() { close(cleanup) })
		for index, future := range waiting {
			if value, err := future.Await(context.Background()); err != nil || value != []string{"second", "third"}[index] {
				t.Fatalf("后续消息结果异常: value=%v err=%v", value, err)
			}
		}
		synctest.Wait()
		if loads != 2 || !reflect.DeepEqual(handled, []string{"first", "second", "third"}) {
			t.Fatalf("消息未按一次 FIFO 执行: loads=%d handled=%v", loads, handled)
		}
	})
}

func TestIdleHandoffDrainWaitsForWorkReplyAndCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		oldCleanup, work, reply, finalCleanup := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
		loads, handled, replied := 0, 0, 0
		r := New(2, time.Minute, func(Context) (*Behavior, error) {
			loads++
			first := loads == 1
			return &Behavior{
				IdlePassivation: time.Second,
				Receive: func(_ Context, value any) (any, error) {
					handled++
					if !first {
						<-work
					}
					return value, nil
				},
				OnDeactivateAfter: func(Context) error {
					if first {
						<-oldCleanup
					} else {
						<-finalCleanup
					}
					return nil
				},
			}, nil
		})
		defer func() {
			for _, gate := range []chan struct{}{oldCleanup, work, reply, finalCleanup} {
				select {
				case <-gate:
				default:
					close(gate)
				}
			}
			if err := r.Drain(context.Background()); err != nil {
				t.Error(err)
			}
		}()
		id := Identity{"role", "drain-idle"}
		if _, err := r.Call(context.Background(), id, "first"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		next, err := r.SubmitWithReply(id, "next", func(any, error) { replied++; <-reply })
		if err != nil {
			t.Fatal(err)
		}
		drained := make(chan error, 1)
		go func() { drained <- r.Drain(context.Background()) }()
		synctest.Wait()
		assertWaiting := func(stage string) {
			t.Helper()
			select {
			case err := <-drained:
				t.Fatalf("%s 完成前 Drain 已返回: %v", stage, err)
			default:
			}
		}
		assertWaiting("旧代清理")
		if _, err := r.Submit(id, "after drain"); !errors.Is(err, ErrDraining) {
			t.Fatalf("Drain 未关闭新准入: %v", err)
		}
		close(oldCleanup)
		synctest.Wait()
		if loads != 2 || handled != 2 {
			t.Fatalf("Drain 丢弃了已接纳的新代消息: loads=%d handled=%d", loads, handled)
		}
		assertWaiting("新代业务")
		close(work)
		synctest.Wait()
		if replied != 1 {
			t.Fatalf("响应回调次数=%d", replied)
		}
		assertWaiting("响应回调")
		close(reply)
		synctest.Wait()
		assertWaiting("新代最终清理")
		close(finalCleanup)
		if err := <-drained; err != nil {
			t.Fatal(err)
		}
		if value, err := next.Await(context.Background()); err != nil || value != "next" {
			t.Fatalf("已接纳响应丢失: %v %v", value, err)
		}
		if usage := r.ActivationUsage(); usage != (ActivationUsage{}) {
			t.Fatalf("排水后未释放名额: %+v", usage)
		}
	})
}

func TestIdleAdmissionReusesActorSlotAndInitializationReservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cleanup := make(chan struct{})
		var release sync.Once
		loads := 0
		admit := true
		r := New(2, time.Minute, func(Context) (*Behavior, error) {
			loads++
			first := loads == 1
			return &Behavior{IdlePassivation: time.Second,
				Receive: func(_ Context, value any) (any, error) { return value, nil },
				OnDeactivateAfter: func(Context) error {
					if first {
						<-cleanup
					}
					return nil
				}}, nil
		})
		r.SetActivationLimits(ActivationLimits{Actors: 1, Initializations: 1, Admit: func() bool { return admit }})
		defer func() { release.Do(func() { close(cleanup) }); _ = r.Drain(context.Background()) }()
		id := Identity{"role", "one-slot"}
		if _, err := r.Call(context.Background(), id, nil); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if state, err := r.EnsureActivation(id); err != nil || state.State != Closing {
			t.Fatalf("Ensure 不应绕过 idle 清理: state=%+v err=%v", state, err)
		}
		if state, err := r.RetryActivation(id); err != nil || state.State != Closing {
			t.Fatalf("Retry 不应绕过 idle 清理: state=%+v err=%v", state, err)
		}
		if err := r.CheckActivationCapacity(id); err != nil {
			t.Fatalf("已有身份的容量预检失败: %v", err)
		}
		synctest.Wait()
		if loads != 1 || r.Probe(id).State != Closing || r.ActivationUsage() != (ActivationUsage{Actors: 1}) {
			t.Fatalf("控制查询启动工厂或预留了下一代: loads=%d state=%+v usage=%+v", loads, r.Probe(id), r.ActivationUsage())
		}
		admit = false
		if _, err := r.Submit(id, "denied"); !errors.Is(err, ErrCapacity) {
			t.Fatalf("新代未遵守 Admit: %v", err)
		}
		if usage := r.ActivationUsage(); usage != (ActivationUsage{Actors: 1}) {
			t.Fatalf("拒绝后仍预留初始化: %+v", usage)
		}
		admit = true
		first, err := r.Submit(id, "first-next")
		if err != nil {
			t.Fatalf("Actors=1 不应阻止同身份接续: %v", err)
		}
		admit = false
		if err := r.CheckActivationCapacity(id); err != nil {
			t.Fatalf("已有预留的容量预检不应重复检查 Admit: %v", err)
		}
		second, err := r.Submit(id, "second-next")
		if err != nil {
			t.Fatalf("已有预留不应重复检查 Admit 或占用初始化名额: %v", err)
		}
		if usage := r.ActivationUsage(); usage != (ActivationUsage{Actors: 1, Initializing: 1}) {
			t.Fatalf("接续预留未保持单个身份/初始化: %+v", usage)
		}
		release.Do(func() { close(cleanup) })
		for _, future := range []*Future{first, second} {
			if _, err := future.Await(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if loads != 2 || r.ActivationUsage() != (ActivationUsage{Actors: 1}) {
			t.Fatalf("初始化预留未释放或重复加载: loads=%d usage=%+v", loads, r.ActivationUsage())
		}
	})
}

func TestIdleAdmissionRejectsWhileInitializationLimitIsReserved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cleanup, initializing := make(chan struct{}), make(chan struct{})
		idleLoads := 0
		r := New(2, time.Minute, func(ctx Context) (*Behavior, error) {
			if ctx.Identity.ID == "loading" {
				<-initializing
				return &Behavior{Receive: func(Context, any) (any, error) { return nil, nil }}, nil
			}
			idleLoads++
			first := idleLoads == 1
			return &Behavior{IdlePassivation: time.Second,
				Receive: func(_ Context, value any) (any, error) { return value, nil },
				OnDeactivateAfter: func(Context) error {
					if first {
						<-cleanup
					}
					return nil
				}}, nil
		})
		r.SetActivationLimits(ActivationLimits{Initializations: 1})
		defer func() {
			for _, gate := range []chan struct{}{cleanup, initializing} {
				select {
				case <-gate:
				default:
					close(gate)
				}
			}
			_ = r.Drain(context.Background())
		}()
		id := Identity{"role", "idle"}
		if _, err := r.Call(context.Background(), id, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := r.EnsureActivation(Identity{"role", "loading"}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if _, err := r.Submit(id, "denied"); !errors.Is(err, ErrCapacity) {
			t.Fatalf("idle 接续突破初始化限额: %v", err)
		}
		if usage := r.ActivationUsage(); usage != (ActivationUsage{Actors: 2, Initializing: 1}) {
			t.Fatalf("拒绝接续泄漏了初始化预留: %+v", usage)
		}
		close(initializing)
		synctest.Wait()
		next, err := r.Submit(id, "next")
		if err != nil {
			t.Fatalf("初始化名额释放后仍拒绝: %v", err)
		}
		close(cleanup)
		if value, err := next.Await(context.Background()); err != nil || value != "next" {
			t.Fatalf("接续请求未完成: %v %v", value, err)
		}
	})
}

func TestIdleNextActivationFailureCompletesAcceptedRepliesOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cleanup := make(chan struct{})
		var release sync.Once
		loads, handled, replies := 0, 0, 0
		r := New(2, time.Minute, func(Context) (*Behavior, error) {
			loads++
			if loads == 2 {
				return nil, ErrActivationDenied
			}
			return &Behavior{IdlePassivation: time.Second,
				Receive:           func(Context, any) (any, error) { handled++; return nil, nil },
				OnDeactivateAfter: func(Context) error { <-cleanup; return nil }}, nil
		})
		defer func() { release.Do(func() { close(cleanup) }); _ = r.Drain(context.Background()) }()
		id := Identity{"role", "next-denied"}
		if _, err := r.Call(context.Background(), id, nil); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		var accepted []*Future
		for range 2 {
			future, err := r.SubmitWithReply(id, nil, func(_ any, err error) {
				replies++
				if !errors.Is(err, ErrActivationDenied) {
					t.Errorf("响应丢失加载失败: %v", err)
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			accepted = append(accepted, future)
		}
		release.Do(func() { close(cleanup) })
		for _, future := range accepted {
			if _, err := future.Await(context.Background()); !errors.Is(err, ErrActivationDenied) {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if loads != 2 || handled != 1 || replies != 2 || r.Probe(id).State != Failed || r.ActivationUsage() != (ActivationUsage{}) {
			t.Fatalf("下一代失败未完成原请求或未释放名额: loads=%d handled=%d replies=%d state=%+v usage=%+v", loads, handled, replies, r.Probe(id), r.ActivationUsage())
		}
		if _, err := r.Submit(id, nil); !errors.Is(err, ErrActivationDenied) {
			t.Fatalf("失败后不应自动重开: %v", err)
		}
	})
}
