package oneway

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/packet"
)

func TestHandshakeInstances(t *testing.T) {
	for _, tc := range []struct {
		dir        Direction
		receiver   Receiver
		from, want string
		wantErr    error
	}{
		{GateToNode, NodeReceiver, "gate", "new", nil},
		{NodeToNode, NodeReceiver, strings.Repeat("s", math.MaxUint16), "new", nil},
		{NodeToGate, GateReceiver, "游戏", "new", nil},
		{NodeToNode, NodeReceiver, "peer", "old", ErrTargetMismatch},
	} {
		client, server := net.Pipe()
		result := make(chan error, 1)
		go func() {
			defer client.Close()
			result <- ClientHandshake(t.Context(), client, tc.dir, tc.from, tc.want)
		}()
		from, dir, err := ServerHandshake(t.Context(), server, tc.receiver, "new")
		server.Close()
		if e := <-result; !errors.Is(err, tc.wantErr) || !errors.Is(e, tc.wantErr) {
			t.Fatalf("方向 %d，服务端 %v，客户端 %v", tc.dir, err, e)
		}
		if err == nil {
			if from != tc.from || dir != tc.dir {
				t.Fatalf("来源或方向不符 %d", dir)
			}
		} else if from != "" || dir != 0 {
			t.Fatal("目标已换代仍交付了来源和方向")
		}
	}
}

func TestServerHandshakeReject(t *testing.T) {
	for _, tc := range []struct {
		name, request string
		receiver      Receiver
		want          error
	}{
		{"旧握手前缀", "\x00\x00\x00\x14\x00\x01", NodeReceiver, transport.ErrInvalidMessage},
		{"错误版本", "TXGD\x02\x01", NodeReceiver, transport.ErrInvalidMessage},
		{"直接投递", "\x00\x00\x00\x13\x0e\x00", NodeReceiver, transport.ErrInvalidMessage},
		{"未知方向", "TXGD\x01\x04", NodeReceiver, transport.ErrInvalidMessage},
		{"下行给Node", "TXGD\x01\x03", NodeReceiver, transport.ErrInvalidMessage},
		{"上行给Gate", "TXGD\x01\x01", GateReceiver, transport.ErrInvalidMessage},
		{"内部给Gate", "TXGD\x01\x02", GateReceiver, transport.ErrInvalidMessage},
		{"应答冒充请求", "TXGD\x01\x81", NodeReceiver, transport.ErrInvalidMessage},
		{"空来源", "TXGD\x01\x01\x00\x00", NodeReceiver, transport.ErrInvalidMessage},
		{"空目标", "TXGD\x01\x01\x00\x01g\x00\x00", NodeReceiver, transport.ErrInvalidMessage},
		{"身份截断", "TXGD\x01\x01\xff\xffg", NodeReceiver, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, server := net.Pipe()
			defer server.Close()
			go func() {
				defer client.Close()
				_, _ = io.WriteString(client, tc.request)
			}()
			from, dir, err := ServerHandshake(t.Context(), server, tc.receiver, "n")
			if !errors.Is(err, tc.want) || from != "" || dir != 0 {
				t.Fatalf("来源 %q，方向 %d，错误 %v", from, dir, err)
			}
		})
	}
}

func TestClientHandshakeWire(t *testing.T) {
	const request = "TXGD\x01\x01\x00\x03门\x00\x01n"
	for _, tc := range []struct {
		reply string
		want  error
	}{
		{"", io.EOF},
		{"\x00\x00\x00\x0d\x00\x01", transport.ErrInvalidMessage},
		{"TXGD\x02\x81", transport.ErrInvalidMessage},
		{"TXGD\x01\x82", transport.ErrInvalidMessage},
		{"TXGD\x01\x81\x00\x00", transport.ErrInvalidMessage},
		{"TXGD\x01\x81\x00\x01x", ErrTargetMismatch},
		{"TXGD\x01\x41\x00\x01n", ErrTargetMismatch},
		{"TXGD\x01\x81\x00\x01nx", nil},
	} {
		client, server := net.Pipe()
		done := make(chan error, 1)
		go func() {
			defer server.Close()
			var b [len(request)]byte
			_, err := io.ReadFull(server, b[:])
			if err == nil && string(b[:]) != request {
				err = transport.ErrInvalidMessage
			}
			if err == nil && tc.reply != "" {
				_, err = io.WriteString(server, tc.reply)
			}
			done <- err
		}()
		err := ClientHandshake(t.Context(), client, GateToNode, "门", "n")
		if err == nil {
			// 反向出现的非握手数据必须留给断开监视者。
			var b [1]byte
			if _, e := io.ReadFull(client, b[:]); e != nil || b[0] != 'x' {
				t.Fatal("应答后多读了数据", e)
			}
		}
		client.Close()
		if e := <-done; e != nil || !errors.Is(err, tc.want) {
			t.Fatalf("应答 %q，握手错误 %v，对端错误 %v", tc.reply, err, e)
		}
	}
}

func TestServerHandshakeKeepsNextFrame(t *testing.T) {
	codec, err := packet.NewClientCodec(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	push, err := hex.DecodeString("0000001a08010100000000000000050000000b00fffffffe7fffffff00ff")
	if err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	// 握手逐字节到达，最后的目标字节与首条下行同一批送达。
	go func() {
		for _, b := range []byte("TXGD\x01\x03\x00\x01n\x00\x01") {
			if _, err := client.Write([]byte{b}); err != nil {
				return
			}
		}
		_, _ = client.Write(append([]byte("g"), push...))
	}()
	done := make(chan error, 1)
	go func() {
		var ack [9]byte
		_, err := io.ReadFull(client, ack[:])
		if err == nil && string(ack[:]) != "TXGD\x01\x83\x00\x01g" {
			err = transport.ErrInvalidMessage
		}
		done <- err
	}()
	from, dir, err := ServerHandshake(t.Context(), server, GateReceiver, "g")
	if err != nil || from != "n" || dir != NodeToGate {
		t.Fatalf("来源 %q，方向 %d，错误 %v", from, dir, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	f, err := ReadFrame(bufio.NewReader(server), dir, codec)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Body.Release()
	if f.Cmd != Push || f.Kind != Conn || f.Target != 5 || f.Route != -2 || f.Seq != math.MaxInt32 {
		t.Fatalf("握手后的第一帧不符 %+v", f)
	}
}

func TestHandshakeLocalValidation(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	for _, id := range []string{"", strings.Repeat("x", math.MaxUint16+1)} {
		for _, pair := range [][2]string{{id, "n"}, {"g", id}} {
			if err := ClientHandshake(t.Context(), client, GateToNode, pair[0], pair[1]); !errors.Is(err, transport.ErrInvalidArgument) {
				t.Fatal(err)
			}
		}
		if _, _, err := ServerHandshake(t.Context(), server, NodeReceiver, id); !errors.Is(err, transport.ErrInvalidArgument) {
			t.Fatal(err)
		}
	}
	if err := ClientHandshake(t.Context(), client, 0, "g", "n"); !errors.Is(err, transport.ErrInvalidArgument) {
		t.Fatal(err)
	}
	if _, _, err := ServerHandshake(t.Context(), server, 0, "n"); !errors.Is(err, transport.ErrInvalidArgument) {
		t.Fatal(err)
	}
}

func TestHandshakeDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		defer server.Close()
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := ClientHandshake(ctx, client, GateToNode, "g", "n")
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Second {
			t.Fatalf("未继承拨号期限 %v，耗时 %v", err, time.Since(start))
		}
	})
	synctest.Test(t, func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		defer server.Close()
		start := time.Now()
		_, _, err := ServerHandshake(t.Context(), server, NodeReceiver, "n")
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != handshakeLimit {
			t.Fatalf("阻塞读 %v，耗时 %v", err, time.Since(start))
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- ClientHandshake(ctx, client, GateToNode, "g", "n") }()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) || time.Since(start) != handshakeLimit {
			t.Fatalf("取消阻塞写 %v，耗时 %v", err, time.Since(start))
		}
	})
}

func TestHandshakeDoesNotOwnConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		defer server.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- ClientHandshake(ctx, client, GateToNode, "g", "n") }()
		if _, _, err := ServerHandshake(ctx, server, NodeReceiver, "n"); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		cancel()
		time.Sleep(31 * time.Second)
		go func() { _, err := io.WriteString(client, "x"); done <- err }()
		var b [1]byte
		if _, err := io.ReadFull(server, b[:]); err != nil || b[0] != 'x' {
			t.Fatal("握手期限影响空闲连接", err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
