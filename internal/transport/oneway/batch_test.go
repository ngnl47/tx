package oneway

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/internal/transport/buffer"
)

func TestBatchIdleFirstFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := make(chan *buffer.Buffer, 1)
		var b batch
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		sender, peer := net.Pipe()
		defer sender.Close()
		defer peer.Close()
		done := make(chan error, 1)
		go func() {
			if b.take(ctx, queue) {
				done <- b.writeTo(sender)
			}
		}()
		synctest.Wait()

		body := buffer.Wrap([]byte("body"))
		body.Share(2)
		defer body.Release()
		frame, header := buffer.Header(1, body)
		header[0] = '!'
		start := time.Now()
		queue <- frame
		var data [5]byte
		if _, err := io.ReadFull(peer, data[:1]); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if elapsed := time.Since(start); elapsed != 0 || body.Resize(4) {
			t.Fatalf("首帧延迟 %v 或写入中提前归还正文", elapsed)
		}
		if _, err := io.ReadFull(peer, data[1:]); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil || string(data[:]) != "!body" {
			t.Fatalf("写入 %q，错误 %v", data, err)
		}
		if n, size := b.release(); n != 1 || size != len(data) || !body.Resize(4) {
			t.Fatalf("归还 %d 帧 %d 字节，正文应只剩测试持有的一份", n, size)
		}

		stopped := make(chan bool, 1)
		go func() { stopped <- !b.take(ctx, queue) }()
		synctest.Wait()
		cancel()
		if !<-stopped {
			t.Fatal("空队列取消后仍取到帧")
		}
	})
}

func TestBatchCountLimitAndOrder(t *testing.T) {
	queue := make(chan *buffer.Buffer, 65)
	var b batch
	var out bytes.Buffer
	want := make([]byte, cap(queue))
	for i := range want {
		want[i] = byte(i)
		queue <- buffer.Wrap([]byte{byte(i)})
	}
	for _, count := range []int{64, 1} {
		if len(queue) == 0 || !b.take(t.Context(), queue) {
			t.Fatal("提前停止")
		}
		if err := b.writeTo(&out); err != nil {
			t.Fatal(err)
		}
		if n, size := b.release(); n != count || size != count {
			t.Fatalf("归还 %d 帧 %d 字节，预期 %d 帧", n, size, count)
		}
	}
	if !bytes.Equal(out.Bytes(), want) {
		t.Fatalf("跨批顺序错误 %v", out.Bytes())
	}
}

func TestBatchByteLimitAndLargeFrame(t *testing.T) {
	const limit = 4 << 20
	// 第一、二帧合计超限一字节。第二、三帧恰好满批。第四帧须单独写出。
	sizes := []int{limit / 2, limit/2 + 1, limit/2 - 1, limit + 1, 64}
	queue := make(chan *buffer.Buffer, len(sizes))
	bodies := make([]*buffer.Buffer, len(sizes))
	payload := make([]byte, limit)
	for i, size := range sizes {
		body := buffer.Wrap(payload[:size-1])
		body.Share(2)
		defer body.Release()
		bodies[i] = body
		frame, header := buffer.Header(1, body)
		header[0] = byte(i)
		queue <- frame
	}
	var b batch
	pos := 0
	for _, want := range []struct{ count, size int }{{1, limit / 2}, {2, limit}, {1, limit + 1}, {1, 64}} {
		if (len(queue) == 0 && b.carry == nil) || !b.take(t.Context(), queue) {
			t.Fatal("提前停止")
		}
		for i, frame := range b.frames[:b.count] {
			if got := frame.Slice(0, 1)[0]; int(got) != pos+i {
				t.Fatalf("第 %d 帧被 %d 越过", pos+i, got)
			}
		}
		if err := b.writeTo(io.Discard); err != nil {
			t.Fatal(err)
		}
		if n, size := b.release(); n != want.count || size != want.size {
			t.Fatalf("归还 %d 帧 %d 字节，预期 %+v", n, size, want)
		}
		pos += want.count
		for i, body := range bodies {
			if body.Resize(sizes[i]-1) != (i < pos) {
				t.Fatalf("写完 %d 帧后，正文 %d 的所有权错误", pos, i)
			}
		}
	}
}

func TestBatchCancelWithCarry(t *testing.T) {
	const size = 4 << 20
	body := buffer.Wrap(make([]byte, size))
	body.Share(2)
	defer body.Release()
	queue := make(chan *buffer.Buffer, 2)
	queue <- buffer.Wrap([]byte{1})
	queue <- body
	var b batch
	if !b.take(t.Context(), queue) || b.carry == nil {
		t.Fatal("预取帧丢失")
	}
	if err := b.writeTo(io.Discard); err != nil {
		t.Fatal(err)
	}
	if n, total := b.release(); n != 1 || total != 1 || body.Resize(size) {
		t.Fatal("上一批结清时提前归还下一批首帧")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if b.take(ctx, queue) {
		t.Fatal("已退役时不得继续提交预取帧")
	}
	if n, total := b.discard(queue); n != 1 || total != size || !body.Resize(size) {
		t.Fatalf("预取帧未结清，归还 %d 帧 %d 字节", n, total)
	}
}

type batchPartialWriter struct {
	calls int
	err   error
}

func (w *batchPartialWriter) Write(p []byte) (int, error) {
	w.calls++
	return len(p) / 2, w.err
}

func TestBatchPartialWriteAndDiscard(t *testing.T) {
	const size = 2<<20 + 1
	payload := make([]byte, size)
	for _, failure := range []error{io.ErrClosedPipe, nil} {
		queue := make(chan *buffer.Buffer, 3)
		// 三份所有权分别落在本批、下一批首帧、队列。第四份留给测试。
		body := buffer.Wrap(payload)
		body.Share(4)
		queue <- body
		queue <- body
		queue <- body
		var b batch
		if !b.take(t.Context(), queue) || b.carry == nil || len(queue) != 1 {
			t.Fatal("未保留跨批首帧")
		}
		w := batchPartialWriter{err: failure}
		want := failure
		if want == nil {
			want = io.ErrShortWrite
		}
		if err := b.writeTo(&w); err != want || w.calls != 1 {
			t.Fatalf("写入 %d 次，错误 %v，预期 %v", w.calls, err, want)
		}
		if n, total := b.discard(queue); n != 3 || total != 3*size || !body.Resize(size) {
			t.Fatalf("未结清本代，归还 %d 帧 %d 字节", n, total)
		}
		body.Release()
		if len(queue) != 0 || b.carry != nil || b.frames != [64]*buffer.Buffer{} {
			t.Fatal("退役后仍持有帧")
		}
		for _, part := range b.parts[:cap(b.parts)] {
			if part != nil {
				t.Fatal("短写后仍持有底层字节")
			}
		}
	}
}
