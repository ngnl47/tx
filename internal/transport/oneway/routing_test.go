package oneway

import (
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

func TestRoutingStableKeys(t *testing.T) {
	r := newRouting()
	for _, count := range []int{1, 2, 4, 5} {
		for i := int64(1); i <= 256; i++ {
			same := func(a, b Frame) {
				t.Helper()
				if r.slot(a, count) != r.slot(b, count) {
					t.Fatalf("%d 槽同一稳定键发生换槽，%+v → %+v", count, a, b)
				}
			}
			// 同一 CID 绑定 UID 前后，上行与事件仍走同一槽。
			up := Frame{Cmd: Uplink, CID: i, Seq: 1}
			same(up, Frame{Cmd: Trigger, CID: i, Event: Connected})
			same(up, Frame{Cmd: Uplink, CID: i, UID: i + 1, Route: 8, Seq: 2})
			same(up, Frame{Cmd: Trigger, CID: i, UID: i + 1, Event: Disconnected})
			same(Frame{Cmd: Tell, Target: i}, Frame{Cmd: Tell, Target: i, Route: 4, Seq: 7})
			for _, kind := range []Session{User, Conn} {
				same(Frame{Cmd: Push, Kind: kind, Target: i}, Frame{Cmd: Push, Kind: kind, Target: i, Disconnect: true})
			}
		}
	}
}

func TestRoutingStridedIDs(t *testing.T) {
	r := newRouting()
	for _, count := range []int{2, 4, 5} {
		uplink, tell := make([]int, count), make([]int, count)
		conn, user := make([]int, count), make([]int, count)
		separate := false
		// 直接按 ID 取模时，步长 100 在这三种连接数下都只会命中一个槽。
		for i := int64(1); i <= 4096; i++ {
			id := 100 * i
			uplink[r.slot(Frame{Cmd: Uplink, CID: id}, count)]++
			tell[r.slot(Frame{Cmd: Tell, Target: id}, count)]++
			cid := r.slot(Frame{Cmd: Push, Kind: Conn, Target: id}, count)
			uid := r.slot(Frame{Cmd: Push, Kind: User, Target: id}, count)
			conn[cid]++
			user[uid]++
			separate = separate || cid != uid
		}
		t.Logf("%d 槽分布 Uplink=%v Tell=%v Push(CID)=%v Push(UID)=%v", count, uplink, tell, conn, user)
		for _, slots := range [][]int{uplink, tell, conn, user} {
			if slices.Contains(slots, 0) {
				t.Fatalf("等步长目标未覆盖所有槽 %v", slots)
			}
		}
		// 不要求某一对键落在不同槽，检查两种寻址是否整组退化为同一键。
		if !separate {
			t.Fatal("单播选路忽略了寻址类型")
		}
	}
}

func TestRoutingConcurrentHotTargetAndFanout(t *testing.T) {
	const count = 4
	a, b := newRouting(), newRouting()
	fanout := [...]Frame{
		{Cmd: Multicast, Kind: User, Targets: []int64{42}},
		{Cmd: Broadcast, Kind: Conn},
		{Cmd: Publish, Channel: "world"},
	}
	for i, f := range fanout {
		if a.slot(f, count) != i || b.slot(f, count) != i {
			t.Fatal("批量命令没有按目标独立轮转")
		}
	}
	hot := Frame{Cmd: Tell, Target: 42}
	want := a.slot(hot, count)
	var hits [count]atomic.Int64
	var wg sync.WaitGroup
	const workers, repeats = 8, 256
	for range workers {
		wg.Go(func() {
			for i := range repeats {
				if a.slot(hot, count) != want {
					t.Error("同一热点实体的 Tell 被分配到不同槽")
					return
				}
				hits[a.slot(fanout[i%len(fanout)], count)].Add(1)
			}
		})
	}
	wg.Wait()
	for i := range hits {
		if got := hits[i].Load(); got != workers*repeats/count {
			t.Fatalf("并发轮转槽 %d 得到 %d 次", i, got)
		}
	}
}

func BenchmarkRouting(b *testing.B) {
	for name, frame := range map[string]Frame{
		"Uplink":    {Cmd: Uplink, CID: 100},
		"Tell":      {Cmd: Tell, Target: 42},
		"Push":      {Cmd: Push, Kind: User, Target: 42},
		"Broadcast": {Cmd: Broadcast, Kind: User},
	} {
		b.Run(name, func(b *testing.B) {
			r := newRouting()
			b.ReportAllocs()
			for b.Loop() {
				r.slot(frame, DefaultConnections)
			}
		})
	}
}
