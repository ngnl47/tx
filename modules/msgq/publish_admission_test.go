package msgq

import (
	"context"
	"errors"
	"testing"
	"time"

	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
)

func TestFullPublishAdmission(t *testing.T) {
	for _, mode := range []string{"space", "cancel", "deadline", "seal"} {
		t.Run(mode, func(t *testing.T) {
			p := &grpcPublishStream{items: make(chan grpcPublishItem, 1)}
			a := &p.admission
			ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
			defer stop()
			if err := p.send(ctx, &msgqpb.PublishRequest{SessionId: 1}); err != nil {
				t.Fatal(err)
			}
			timeout := time.Second
			if mode == "deadline" {
				timeout = 100 * time.Millisecond
			}
			call, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- p.send(call, &msgqpb.PublishRequest{SessionId: 2}) }()
			for !a.pending.Load() {
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				default:
					time.Sleep(time.Millisecond)
				}
			}
			var want error
			switch mode {
			case "space":
				if item := <-p.items; item.request.SessionId != 1 {
					t.Fatal("先入项顺序错误")
				}
				p.spaceAvailable()
			case "cancel":
				cancel()
				want = context.Canceled
			case "deadline":
				want = context.DeadlineExceeded
			case "seal":
				p.mu.Lock()
				p.seal()
				p.mu.Unlock()
				want = ErrSenderClosed
			}
			select {
			case err := <-result:
				if !errors.Is(err, want) {
					t.Fatalf("got %v want %v", err, want)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if a.pending.Load() {
				t.Fatal("等待项未退出")
			}
			item := <-p.items
			id := int64(1)
			if mode == "space" {
				id = 2
			}
			if item.request.SessionId != id {
				t.Fatalf("队列收到 %d，期望 %d", item.request.SessionId, id)
			}
		})
	}
}

// 同一发送方序列实际跨过队满等待与正常排水，只有写者取出 Notify 才能接纳 Pong。
func TestBlockedPublishResumesAndDrainsInOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	w := &heldPublishBatch{ctx: ctx, frames: make(chan *msgqpb.PublishFrame, 1), allow: make(chan error, 1)}
	p := &grpcPublishStream{ctx: ctx, cancel: cancel, batch: w, items: make(chan grpcPublishItem, 1), done: make(chan struct{}), writerDone: make(chan struct{})}
	go p.writeLoop()
	push := func(payload string) error { return p.send(ctx, &msgqpb.PublishRequest{Payload: []byte(payload)}) }
	if err := push("前序"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-w.frames:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := push("Notify"); err != nil {
		t.Fatal(err)
	}
	res := make(chan error, 1)
	go func() { res <- push("Pong") }()
	for !p.admission.pending.Load() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		default:
			time.Sleep(time.Millisecond)
		}
	}
	w.allow <- nil
	select {
	case err := <-res:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	p.mu.Lock()
	p.seal()
	p.mu.Unlock()
	var got []string
	for len(got) < 2 {
		select {
		case f := <-w.frames:
			for _, item := range f.Items {
				got = append(got, string(item.Payload))
			}
			w.allow <- nil
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	select {
	case <-p.writerDone:
	case <-time.After(time.Second):
		t.Fatal("尾批未排空")
	}
	if len(got) != 2 || got[0] != "Notify" || got[1] != "Pong" {
		t.Fatalf("下行顺序 %v", got)
	}
}
