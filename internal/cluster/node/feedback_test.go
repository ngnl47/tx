package node

import (
	"bufio"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport/oneway"
)

// 原 Gate 在握手中停住。拒绝反馈只尝试一次本地提交，另一 Gate 不必等它可写。
func TestStaticFeedbackIsolation(t *testing.T) {
	for _, retire := range []bool{false, true} {
		name := "放行"
		if retire {
			name = "退役"
		}
		t.Run(name, func(t *testing.T) {
			f := setup(t)
			ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			check(t, err)
			defer ln.Close()
			cold := &membership.Member{ID: "cold", Name: "gate", Kind: "gate", State: "work", Endpoint: "oneway://" + ln.Addr().String()}
			check(t, f.Members.Register(f.ctx, cold))
			budget, err := oneway.NewBudget(f.Connections, f.Codec.BufferBytes(), oneway.NodeToGate)
			check(t, err)
			var rejected, discarded atomic.Int32
			f.Failure = func(reason string) {
				switch reason {
				case "send_rejected":
					rejected.Add(1)
				case "send_discarded":
					discarded.Add(1)
				default:
					t.Errorf("意外失败 %s", reason)
				}
			}
			n := New(f.Options)
			defer func() { check(t, n.Destroy()) }()
			held, resume := make(chan struct{}), make(chan struct{})
			defer close(resume)
			healthy := make(chan int32, 1)
			k := localKind(t, n, "role", 1, func(c actorruntime.Context, _ any) ([]byte, error) {
				if c.UID() == 43 && c.Seq() == 1 {
					close(held)
					<-resume
				}
				if c.GID() == "healthy" {
					healthy <- c.Seq()
				}
				return nil, nil
			})
			type feedback struct {
				seq           int32
				cause, submit error
			}
			attempts := make(chan feedback, 5)
			check(t, actorruntime.ExposeStatic(k, 1, actorruntime.RouteOptions{Stateful: true}, false, actorruntime.Admission{
				Enter: func(actorruntime.Context) error { return nil },
				Reject: func(c actorruntime.Context, cause error) {
					err := c.Reply(link.Message{Route: 8, Seq: c.Seq(), Data: []byte(cause.Error())})
					attempts <- feedback{c.Seq(), cause, err}
				},
			}))
			check(t, n.Start(f.ctx))
			activate(t, k, 42)
			busy := activate(t, k, 43)
			check(t, busy.Deliver(43, link.Message{Route: 1, Seq: 1}))
			wait(t, held)
			check(t, busy.Deliver(43, link.Message{Route: 1, Seq: 2}))

			refuse := func(uid int64, seq int32, cause, submit error) {
				t.Helper()
				frame := uplink(1, seq, uid)
				frame.Body.Share(2)
				check(t, n.deliver(cold.ID, oneway.GateToNode, frame))
				got := wait(t, attempts)
				if got.seq != seq || got.cause != cause || !errors.Is(got.submit, submit) {
					t.Fatalf("反馈 %+v，期望 %d %v %v", got, seq, cause, submit)
				}
				checkReleased(t, frame.Body)
			}
			refuse(41, 71, actorruntime.ErrNotFoundActor, nil)
			check(t, ln.SetDeadline(time.Now().Add(4*time.Second)))
			conn, err := ln.Accept()
			check(t, err)
			defer conn.Close()
			refuse(43, 72, actorruntime.ErrActorMailboxFull, nil)
			// 用同 CID 的普通下行占满剩余槽位，避免依赖散列或降低正式额度。
			target := link.Target{Kind: oneway.Conn, GID: cold.ID, ID: 9}
			for i := 2; i < budget.FramesPerSlot; i++ {
				check(t, n.gates.Push(f.ctx, target, link.Message{Route: 9}, false, false))
			}
			refuse(41, 73, actorruntime.ErrNotFoundActor, oneway.ErrFull)
			check(t, n.deliver("healthy", oneway.GateToNode, uplink(1, 74, 42)))
			if wait(t, healthy) != 74 || rejected.Load() != 1 || discarded.Load() != 0 || len(attempts) != 0 {
				t.Fatal("握手前健康消息未执行，或出现额外拒绝、丢弃、反馈")
			}
			if retire {
				check(t, f.Members.Deregister(f.ctx, cold))
				for n.gates.HasGate(cold.ID) || discarded.Load() < int32(budget.FramesPerSlot) {
					select {
					case <-f.ctx.Done():
						t.Fatal("退役后未结清已接纳帧", discarded.Load())
					case <-time.After(time.Millisecond):
					}
				}
				refuse(41, 75, actorruntime.ErrNotFoundActor, link.ErrNotFoundEndpoint)
				if rejected.Load() != 2 || discarded.Load() != int32(budget.FramesPerSlot) || len(attempts) != 0 {
					t.Fatal("退役错误反馈计数不符", rejected.Load(), discarded.Load())
				}
				return
			}
			_, dir, err := oneway.ServerHandshake(f.ctx, conn, oneway.GateReceiver, cold.ID)
			check(t, err)
			check(t, conn.SetReadDeadline(time.Now().Add(4*time.Second)))
			reader := bufio.NewReader(conn)
			causes := []error{actorruntime.ErrNotFoundActor, actorruntime.ErrActorMailboxFull}
			for i := range budget.FramesPerSlot {
				frame, err := oneway.ReadFrame(reader, dir, f.Codec)
				check(t, err)
				if i >= len(causes) {
					frame.Body.Release()
					if frame.Route != 9 {
						t.Fatalf("第 %d 帧出现重复反馈 %d", i+1, frame.Seq)
					}
					continue
				}
				route, seq, body, err := f.Codec.ExtractMessage(frame.Body)
				got := string(body)
				frame.Body.Release()
				check(t, err)
				if frame.Cmd != oneway.Push || frame.Kind != oneway.Conn || frame.Target != 9 || route != 8 || seq != 71+int32(i) || got != causes[i].Error() {
					t.Fatalf("原 CID 错误回包不符 %d/%d/%d %q", frame.Target, route, seq, got)
				}
			}
		})
	}
}
