package actorrpc

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/internal/actorhost"
	txactor "github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/rpc"
)

func TestDirectStreamSubmitDuringIdleCleanupDoesNotBlockOtherIdentity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		idA := txactor.Identity{Type: "role", ID: "A"}
		idB := txactor.Identity{Type: "role", ID: "B"}
		type event struct {
			identity txactor.Identity
			command  uint32
		}
		handled := make(chan event, 4)
		cleanupStarted := make(chan struct{})
		releaseCleanup := make(chan struct{})
		var cleanupOnce sync.Once
		local := actorhost.New(4, time.Minute, func(c txactor.Context) (*txactor.Behavior, error) {
			behavior := &txactor.Behavior{Receive: func(c txactor.Context, message any) (any, error) {
				delivery := message.(txactor.Delivery)
				handled <- event{c.Identity, delivery.CommandHash}
				return nil, nil
			}}
			if c.Identity == idA {
				behavior.IdlePassivation = time.Second
				behavior.OnDeactivateAfter = func(txactor.Context) error {
					cleanupOnce.Do(func() {
						close(cleanupStarted)
						<-releaseCleanup
					})
					return nil
				}
			}
			return behavior, nil
		})
		defer func() {
			select {
			case <-releaseCleanup:
			default:
				close(releaseCleanup)
			}
			if err := local.Drain(ctx); err != nil {
				t.Error(err)
			}
		}()
		receiver := NewDirectReceiver("game-a", local)
		submit := func(id txactor.Identity, command uint32) error {
			delivery, err := (txactor.Delivery{MessageType: "ping", CommandHash: command}).ToProto()
			if err != nil {
				return err
			}
			payload, err := directSubmitPayload(actorhost.Target{Instance: "game-a", Identity: id}, delivery, "agent-a")
			if err != nil {
				return err
			}
			return receiver.SubmitStream(ctx, rpc.Delivery{
				Route: rpc.InstanceRoute("game-a"), MessageType: "actor.streamsubmit", Payload: payload,
			})
		}
		expectHandled := func(want event) {
			t.Helper()
			select {
			case got := <-handled:
				if got != want {
					t.Fatalf("执行顺序异常: got=%+v want=%+v", got, want)
				}
			default:
				t.Fatalf("请求尚未执行: %+v", want)
			}
		}
		if err := submit(idA, 1); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		expectHandled(event{idA, 1})
		time.Sleep(time.Second)
		synctest.Wait()
		select {
		case <-cleanupStarted:
		default:
			t.Fatal("A 未进入 idle 清理")
		}

		// 同一接收循环先提交 A 再提交 B，A 的清理不能阻塞 B 的准入。
		submitted := make(chan error, 1)
		go func() {
			for _, request := range []event{{idA, 2}, {idB, 1}, {idA, 3}} {
				if err := submit(request.identity, request.command); err != nil {
					submitted <- err
					return
				}
			}
			submitted <- nil
		}()
		synctest.Wait()
		select {
		case err := <-submitted:
			if err != nil {
				t.Fatalf("idle 清理期间拒绝了新请求: %v", err)
			}
		default:
			t.Fatal("A 的 idle 清理阻塞了共享提交路径")
		}
		expectHandled(event{idB, 1})
		select {
		case got := <-handled:
			t.Fatalf("A 清理完成前执行了后继请求: %+v", got)
		default:
		}

		close(releaseCleanup)
		synctest.Wait()
		expectHandled(event{idA, 2})
		expectHandled(event{idA, 3})
	})
}
