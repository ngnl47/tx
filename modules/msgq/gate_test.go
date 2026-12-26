package msgq

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/cluster/gate"
	"github.com/ngnl47/tx/internal/cluster/gatecmd/gatecmdtest"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/client"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/redis/go-redis/v9"
)

// 单个 SID 经两条真实 WS 连接接入。用本地邮箱流读取回放，避免在框架测试中复制登录协议。
func TestGateMailboxResume(t *testing.T) {
	etcd, addr := os.Getenv("TX_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	if etcd == "" || addr == "" {
		t.Skip("需要专用 etcd 和 Redis")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	prefix := "tx-mailbox-" + rand.Text()
	reg, err := membership.Open([]string{etcd}, prefix)
	check(err)
	t.Cleanup(func() { reg.Close() })
	db := redis.NewClient(&redis.Options{Addr: addr, DB: 13})
	t.Cleanup(func() { db.Close() })
	loc := locator.New(ctx, db, prefix)
	t.Cleanup(func() { loc.Close() })

	const gid, uid, sid = "gate", 42, 101
	t.Cleanup(func() {
		if t.Failed() {
			cleanup, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			if err := loc.UnbindGate(cleanup, uid, gid); err != nil {
				t.Error(err)
			}
		}
	})
	box, err := NewServer(ServerOptions{InstanceID: gid, Store: &testSessionStore{}, MaxBacklogMessages: 4})
	check(err)
	local, err := NewLocalSessionClient(box)
	check(err)
	codec, err := packet.New(packet.Config{Order: binary.BigEndian, RouteBytes: 4, SeqBytes: 4, BufferBytes: 1024})
	check(err)
	ws := &network.Server{Protocol: network.WS, Address: "127.0.0.1:0", Options: network.Options{Codec: codec}}
	connected := make(chan int64, 2)
	var streams sync.Map // 原 CID 到 SID 的关联在短断时保留，允许接收迟到响应。
	hooks := gate.Hooks{
		Connect: func(c *network.Conn) { connected <- c.ID() },
		Disconnect: func(c *network.Conn) {
			if s, ok := streams.Load(c.ID()); ok {
				if err := s.(MailboxStreamSession).Close(); err != nil {
					t.Error(err)
				}
			}
		},
		Push: func(ctx context.Context, kind oneway.Session, id int64, _ bool, frame []byte) (bool, error) {
			if kind == oneway.User {
				_, err := box.BroadcastRole(ctx, id, bytes.Clone(frame))
				return true, err
			}
			if _, ok := streams.Load(id); !ok {
				return true, ErrSessionOffline
			}
			_, err := box.PubSession(ctx, sid, bytes.Clone(frame))
			return true, err
		},
		Subscription: func(ctx context.Context, req gate.SubscriptionRequest) ([]int64, error) {
			h := SessionHeader{RoleID: uid, SessionID: sid, ConnectionID: req.Targets[0]}
			return req.Targets, box.JoinTopics(ctx, TopicRequest{Header: h, Topics: []string{req.Channel}})
		},
		BatchPush: func(ctx context.Context, req gate.BatchPushRequest, _ []gate.BatchRecipient, frame []byte) (gate.BatchPushResult, error) {
			result, err := box.BroadcastTopic(ctx, BroadcastTopicRequest{Topic: req.Channel, Payload: bytes.Clone(frame)})
			return gate.BatchPushResult{Accepted: int64(result.Delivered)}, err
		},
	}
	g := gate.New(gate.Options{ID: gid, Address: "127.0.0.1:0", Server: ws, Members: reg, Locator: loc, Connections: 1, Hooks: hooks})
	check(g.Start(ctx))
	t.Cleanup(func() { g.Close() })
	commands := gatecmdtest.New(t)
	commands.Serve(t, gid, g.RegisterCommands)
	gates, err := link.OpenGates(ctx, reg, loc, link.Options{ID: "game", Direction: oneway.NodeToGate, Codec: codec, Connections: oneway.DefaultConnections}, commands.Client)
	check(err)
	t.Cleanup(func() { gates.Close() })

	dialer := client.New(ctx, client.Options{Protocol: network.WS, Codec: codec})
	t.Cleanup(dialer.Close)
	attach := func(restore bool) (int64, MailboxStreamSession) {
		t.Helper()
		_, err := dialer.Dial(ctx, "ws://"+ws.Addr()+"/", client.Hooks{
			Receive: func(client.Message) { t.Error("已接管的帧绕过邮箱直写物理连接") },
		})
		check(err)
		var cid int64
		select {
		case cid = <-connected:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		h := SessionHeader{RoleID: uid, SessionID: sid, ConnectionID: cid}
		stream, err := local.OpenMailboxStream(ctx, InitRequest{Header: h, Restore: restore}, nil)
		check(err)
		streams.Store(cid, stream)
		check(gates.BindGate(ctx, gid, cid, uid))
		return cid, stream
	}
	checkOwner := func(want string) {
		t.Helper()
		if owner, err := loc.LocateGate(ctx, uid); err != nil || owner != want {
			t.Fatalf("UID 归属为 %q，期望 %q，查询错误 %v", owner, want, err)
		}
	}
	read := func(stream MailboxStreamSession, seq int64, body string) {
		t.Helper()
		item, err := stream.Recv()
		check(err)
		frame := buffer.Wrap(item.Payload)
		defer frame.Release()
		route, request, data, err := codec.ExtractMessage(frame)
		if err != nil || item.Seq != seq || route != 7 || request != 19 || string(data) != body {
			t.Fatalf("回放序号 %d，原始帧 %d/%d/%q，期望 %d 及 %q，解包错误 %v", item.Seq, route, request, data, seq, body, err)
		}
	}
	msg := func(body string) link.Message { return link.Message{Route: 7, Seq: 19, Data: []byte(body)} }
	user := link.Target{Kind: oneway.User, ID: uid}
	release, err := g.RetainUserBinding(uid)
	check(err)
	oldCID, old := attach(false)
	done, err := box.SessionDone(sid)
	check(err)
	check(gates.Subscription(ctx, oneway.Conn, gid, []int64{oldCID}, "news", true))
	check(gates.Push(ctx, user, msg("待确认"), false, true))
	read(old, 1, "待确认")
	check(g.Disconnect(oldCID))
	checkOwner(gid)
	if old.Context().Err() == nil || g.ConnectionCount() != 0 {
		t.Fatal("断开返回后原接入仍有效")
	}

	// 远端确认只证明委托接纳。短断时既没有物理收件人，也没有客户端确认。
	check(gates.Push(ctx, user, msg("角色"), false, true))
	check(gates.Push(ctx, link.Target{Kind: oneway.Conn, GID: gid, ID: oldCID}, msg("迟到响应"), false, true))
	if n, err := gates.Publish(ctx, "news", msg("频道"), false, true); err != nil || n != 1 {
		t.Fatalf("短断频道接纳数 %d，错误 %v", n, err)
	}
	newCID, current := attach(true)
	if newCID == oldCID {
		t.Fatal("重连复用了原 CID")
	}
	if err := old.Ack(ctx, 1); !errors.Is(err, ErrSessionChanged) {
		t.Fatalf("原 CID 迟到 Ack 返回 %v", err)
	}
	if _, pending, _ := box.BacklogSnapshot(); pending != 4 {
		t.Fatalf("原 CID 的 Ack 后仍应保留四条待确认帧，实际 %d", pending)
	}
	for i, body := range []string{"待确认", "角色", "迟到响应", "频道"} {
		read(current, int64(i+1), body)
	}
	check(current.Ack(ctx, 4))
	if sessions, pending, size := box.BacklogSnapshot(); sessions != 1 || pending != 0 || size != 0 {
		t.Fatalf("累计确认后会话、积压条数和字节为 %d/%d/%d", sessions, pending, size)
	}
	check(g.Disconnect(newCID))
	check(g.Close())
	checkOwner(gid)
	select {
	case <-done:
		t.Fatal("物理接入关闭提前结束了 SID")
	default:
	}
	check(box.Stop(ctx))
	select {
	case <-done:
	default:
		t.Fatal("邮箱停止未结束 SID")
	}
	check(release(ctx))
	checkOwner("")
}
