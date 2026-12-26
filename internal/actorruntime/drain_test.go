package actorruntime

import (
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// 在关闭流程扫描各 Kind 时暂停，令最后一个 Actor 在关闭钩子登记前退出。
func TestRuntimeWaitsForCloseHookRegistration(t *testing.T) {
	n := newLocal(t)
	barrier, err := n.RegisterActorKind("barrier", 1, nil)
	check(t, err)
	role, err := n.RegisterActorKind("role", 1, nil)
	check(t, err)
	hooked := make(chan struct{})
	check(t, n.OnClose(func() { close(hooked) }))
	startLocal(t, n)
	a := activate(t, role, 42)

	barrier.mu.Lock()
	unlock := sync.OnceFunc(barrier.mu.Unlock)
	defer unlock()
	closed := make(chan error, 1)
	go func() { closed <- closeEngine(n) }()
	timeout := time.After(4 * time.Second)
	for n.State() == Work {
		select {
		case <-timeout:
			t.Fatal("未进入关闭流程")
		default:
			runtime.Gosched()
		}
	}
	// Kind 遍历顺序不固定，主动请求停止，确保本代可以独立退出。
	a.RequestStop()
	wait(t, a.Done())
	if n.State() != Hang {
		t.Fatal("关闭钩子尚未登记就已退出", n.State())
	}
	unlock()
	check(t, wait(t, closed))
	wait(t, hooked)
}

// 仅有关闭钩子或已接纳任务维持 Hang。交给后继任务后，父任务先退出。
func TestRuntimeWaitsForFollowupTask(t *testing.T) {
	for _, source := range []string{"OnClose", "Task"} {
		t.Run(source, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := newLocal(t)
				resume, finish := make(chan struct{}, 1), make(chan struct{}, 1)
				defer close(resume)
				defer close(finish)
				running := make(chan struct{})
				child := func() {
					close(running)
					<-finish
				}
				parent := func() {
					<-resume
					if err := n.Task(child); err != nil {
						t.Error("收尾任务登记失败", err)
					}
				}
				if source == "OnClose" {
					check(t, n.OnClose(parent))
				}
				startLocal(t, n)
				if source == "Task" {
					check(t, n.Task(parent))
				}
				closed := make(chan error, 1)
				go func() { closed <- closeEngine(n) }()
				synctest.Wait()
				if n.State() != Hang || len(closed) != 0 {
					t.Fatal("父任务仍在执行时关闭", n.State())
				}
				resume <- struct{}{}
				wait(t, running)
				synctest.Wait()
				if n.State() != Hang || len(closed) != 0 {
					t.Fatal("后继任务仍在执行时关闭", n.State())
				}
				finish <- struct{}{}
				check(t, wait(t, closed))
				if err := n.Task(func() {}); err != ErrNodeShutdown {
					t.Fatal("退出后接纳了任务", err)
				}
			})
		})
	}
}
