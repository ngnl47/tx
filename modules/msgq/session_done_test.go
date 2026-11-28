package msgq

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/lifecycle"
)

func TestSessionDoneFollowsLogicalMailbox(t *testing.T) {
	s, err := NewServer(ServerOptions{InstanceID: "gate", Store: &testSessionStore{}, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewLocalSessionClient(s)
	if err != nil {
		t.Fatal(err)
	}
	h := SessionHeader{RoleID: 1, SessionID: 101, ConnectionID: 1}
	stream, err := client.OpenMailboxStream(t.Context(), InitRequest{Header: h}, nil)
	if err != nil {
		t.Fatal(err)
	}
	done, err := s.SessionDone(h.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
		t.Fatal("物理短断结束了 SID")
	default:
	}
	h.ConnectionID++
	restored, err := client.OpenMailboxStream(t.Context(), InitRequest{Header: h, Restore: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	again, err := s.SessionDone(h.SessionID)
	if err != nil || again != done {
		t.Fatalf("恢复改变结束信号: %v", err)
	}
	if err := restored.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	default:
		t.Fatal("终止未通知")
	}
	if _, err := s.SessionDone(h.SessionID); !errors.Is(err, ErrSessionOffline) {
		t.Fatalf("结束后注册=%v", err)
	}
}

func TestSessionDoneRemovalPaths(t *testing.T) {
	for _, path := range []string{"expire", "overflow", "reclaim", "stop", "unbind_failure"} {
		t.Run(path, func(t *testing.T) {
			var store SessionStore = &testSessionStore{}
			if path == "unbind_failure" {
				store = &doneFailingStore{}
			}
			s, err := NewServer(ServerOptions{InstanceID: "gate", Store: store, MaxBacklogMessages: 4, MaxBacklogBytes: 1024, MaxTotalBacklogBytes: 2048, ReplayReclaimWatermark: 512})
			if err != nil {
				t.Fatal(err)
			}
			h := SessionHeader{RoleID: 1, SessionID: 101, ConnectionID: 1}
			if err := s.Init(t.Context(), InitRequest{Header: h}); err != nil {
				t.Fatal(err)
			}
			if err := s.JoinTopics(t.Context(), TopicRequest{Header: h, Topics: []string{"news"}}); err != nil {
				t.Fatal(err)
			}
			done, err := s.SessionDone(h.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			switch path {
			case "expire":
				_, err = s.TerminateDeadSessions(t.Context(), time.Now().Add(4*time.Minute))
			case "overflow":
				_, err = s.PubSession(t.Context(), h.SessionID, make([]byte, 1025))
				if !errors.Is(err, ErrDownMsgOverflow) {
					t.Fatalf("溢出=%v", err)
				}
				err = nil
			case "reclaim":
				// 与真实后台任务共用入口，健康 SID 不被结束。
				healthy := SessionHeader{RoleID: 2, SessionID: 202, ConnectionID: 2}
				if err := s.Init(t.Context(), InitRequest{Header: healthy}); err != nil {
					t.Fatal(err)
				}
				alive, err := s.SessionDone(healthy.SessionID)
				if err != nil {
					t.Fatal(err)
				}
				tasks := lifecycle.NewWaitGroupContext(t.Context())
				if err := s.Start(tasks); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := s.Stop(context.Background()); err != nil {
						t.Error(err)
					}
					tasks.Cancel()
				})
				if _, err := s.PubSession(t.Context(), h.SessionID, make([]byte, 600)); err != nil {
					t.Fatal(err)
				}
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Fatal("后台回收未通知")
				}
				select {
				case <-alive:
					t.Fatal("健康 SID 被结束")
				default:
				}
			case "stop":
				err = s.Stop(t.Context())
			case "unbind_failure":
				err = s.TerminateSession(t.Context(), h)
				if err == nil {
					t.Fatal("外部解绑失败被忽略")
				}
				err = nil
			}
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-done:
			default:
				t.Fatal("本地移除未通知")
			}
			if len(s.topicSnapshot("news")) != 0 || s.ReplayBudgetUsed() != 0 {
				t.Fatal("通知时订阅/预算仍未清理")
			}
		})
	}
}

type doneFailingStore struct{ testSessionStore }

func (*doneFailingStore) Unbind(context.Context, SessionBinding) (bool, error) {
	return false, errors.New("test unbind failed")
}

func TestSessionDoneConcurrentRegistrationAndRemoval(t *testing.T) {
	s, _ := NewServer(ServerOptions{InstanceID: "gate", Store: &testSessionStore{}, MaxBacklogMessages: 4})
	h := SessionHeader{RoleID: 1, SessionID: 101, ConnectionID: 1}
	if err := s.Init(t.Context(), InitRequest{Header: h}); err != nil {
		t.Fatal(err)
	}
	var observers sync.WaitGroup
	start := make(chan struct{})
	for range 16 {
		observers.Go(func() {
			<-start
			done, err := s.SessionDone(h.SessionID)
			if errors.Is(err, ErrSessionOffline) {
				return
			}
			if err != nil {
				t.Error(err)
				return
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Error("并发结束丢失通知")
			}
		})
	}
	close(start)
	if err := s.TerminateSession(t.Context(), h); err != nil {
		t.Fatal(err)
	}
	observers.Wait()
}
