package cluster_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	core "github.com/ngnl47/tx/internal/cluster"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/protocol"
	"github.com/redis/go-redis/v9"
)

// 回放正文包含 8 字节 SID 序号和完整业务帧。用本次宿主的读取上限核对客户端的固定包头。
func checkOwnerTraffic(t *testing.T, r *cluster.Resources, limit int, cooldown time.Duration) {
	t.Helper()
	opts := link.ClientOptions(drpc.Gate, "gate", r.IsReleaseMode())
	if r.BufferBytes() != limit || opts.FaultRecoveryTime != cooldown {
		t.Fatalf("正文上限=%d，故障冷却=%v", r.BufferBytes(), opts.FaultRecoveryTime)
	}
	body := bytes.Repeat([]byte{0x7f}, limit-8-13)
	inner, err := protocol.PackMessage(70001, -2, body)
	if err != nil {
		t.Fatal(err)
	}
	replay := append(binary.BigEndian.AppendUint64(nil, 42), inner...)
	frame, err := protocol.PackMessage(1, 0, replay)
	if err != nil {
		t.Fatal(err)
	}
	codec := core.Codec(r)
	_, _, b, err := codec.Read(bytes.NewReader(frame))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	_, _, data, err := codec.ExtractMessage(b)
	if err != nil || len(data) != limit || binary.BigEndian.Uint64(data) != 42 {
		t.Fatalf("回放帧长度=%d，错误=%v", len(data), err)
	}
	route, seq, got, err := protocol.ExtractMessage(data[8:])
	if err != nil || route != 70001 || seq != -2 || !bytes.Equal(got, body) {
		t.Fatalf("内层业务帧路由=%d，序号=%d，正文=%d 字节，错误=%v", route, seq, len(got), err)
	}
	// 只再声明一个字节，接收方应在读取正文之前拒绝。
	binary.BigEndian.PutUint32(frame, uint32(len(frame)-4+1))
	if _, _, _, err = codec.Read(bytes.NewReader(frame[:5])); !errors.Is(err, transport.ErrMessageTooLarge) {
		t.Fatalf("超出 %d 字节上限的回放帧未立即拒绝，错误=%v", limit, err)
	}
}

// 两次启动可共享外部目录，不能互相替换编解码配置或关闭对方的客户端。
func TestSharedDirectoryAndIndependentOwners(t *testing.T) {
	etcd, addr := os.Getenv("TX_DUE_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	if etcd == "" || addr == "" {
		t.Skip("需要独占 etcd 和 Redis")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg := cluster.Config{Endpoints: []string{etcd}, Namespace: "tx-owner-" + rand.Text(), RedisURL: "redis://" + addr + "/13", BufferBytes: 1024}
	t.Setenv("DUE_MODE", "debug")
	host, err := cfg.Open(ctx)
	check(err)
	defer host.Close()
	// 冷却由启动时的通信模式决定。后启动的实例不得反向修改前一个实例。
	t.Setenv("DUE_MODE", "pre-release")
	cfg.BufferBytes, cfg.MeshMetrics = 4096, true
	peer, err := cfg.Open(ctx)
	check(err)
	defer peer.Close()
	r := host.Resources
	checkOwnerTraffic(t, r, 1024, 0)
	checkOwnerTraffic(t, peer.Resources, 4096, 5*time.Second)
	client, err := r.MeshClient("direct://game-a")
	check(err)
	for _, borrower := range []any{r, r.Registry, r.Locator, r.Authority().Exits, client} {
		if _, ok := borrower.(io.Closer); ok {
			t.Fatalf("%T 暴露了共享资源的关闭权", borrower)
		}
	}
	db := redis.NewClient(&redis.Options{Addr: addr, DB: 13})
	defer db.Close()
	defer db.Del(ctx, cfg.Namespace+":locate:user:42:node", cfg.Namespace+"/normal-exits/game-a")
	member := &cluster.ServiceInstance{ID: "game-a", Kind: cluster.Node, Name: cluster.Node, Alias: "game", State: cluster.Work.String()}
	reg := core.Registry(r)
	check(reg.Register(ctx, member))
	defer reg.Deregister(ctx, member)
	if nid, err := peer.Authority().Resolve(ctx, 42, "game", true); err != nil || nid != member.ID {
		t.Fatal("跨实例首次绑定失败", nid, err)
	}
	reader := cluster.NewNodeReader(ctx, db, cfg.Namespace)
	nid, err := reader.LocateNode(ctx, 42, "game")
	check(reader.Close())
	if err != nil || nid != member.ID {
		t.Fatal("独立只读查询未读到权威绑定", nid, err)
	}
	check(db.Ping(ctx).Err())
	check(reg.Deregister(ctx, member))
	if _, err := peer.Authority().Resolve(ctx, 42, "game", false); !errors.Is(err, cluster.ErrNotFoundEndpoint) {
		t.Fatal("摘除不能替代正常退出", err)
	}
	check(host.ConfirmExit(ctx, member.ID))
	check(host.Close())
	check(host.Close())
	if _, err := r.MeshClient("direct://game-a"); !errors.Is(err, net.ErrClosed) {
		t.Fatal("关闭后仍可获取 RPC 客户端", err)
	}
	if _, err := r.Confirmed(ctx, member.ID); err == nil {
		t.Fatal("关闭后仍可访问专用 Redis")
	}
	if confirmed, err := peer.Confirmed(ctx, member.ID); err != nil || !confirmed {
		t.Fatal("宿主关闭后其他实例无法读取退出记录", confirmed, err)
	}
	if _, err := peer.Authority().Resolve(ctx, 42, "game", false); !errors.Is(err, cluster.ErrNotFoundUserLocation) {
		t.Fatal("退出确认后未清理旧绑定", err)
	}
}
