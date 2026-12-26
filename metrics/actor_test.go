package metrics

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestActorStagesAndDisabledPath(t *testing.T) {
	m := ActorMethod{Service: "game", Kind: "role", Method: "Role.Ping", Command: "System_Ping"}
	if m.On(Gate) != nil || !ActorStart(false).IsZero() || ActorStart(true).IsZero() {
		t.Fatal("关闭指标时只有已抽样调用需要投递起点")
	}
	SetActorMetrics(true)
	defer SetActorMetrics(false)
	before := metricValues(t)
	r := m.On(Gate)
	start := ActorStart(false)
	r.Waited(time.Millisecond)
	r.Handled(r.HandlerStart(), nil)
	r.Protocol(start)
	r.Submitted(time.Millisecond, errors.New("原连接已关闭"))
	r.Failed(Decode)
	after := metricValues(t)
	const labels = `channel="gate",command="System_Ping",kind="role",method="Role.Ping",service="game"`
	for _, k := range []string{
		`wait_seconds_count{channel="gate",kind="role",service="game"}`, "handled_total{" + labels + "}",
		"protocol_seconds_count{" + labels + "}", `submit_seconds_count{channel="gate",service="game"}`, "submissions_total{" + labels + "}",
		"failures_total{" + labels + `,stage="decode"}`,
		"failures_total{" + labels + `,stage="submit"}`,
	} {
		key := "tx_actor_" + k
		if n := after[key] - before[key]; n != 1 {
			t.Errorf("%s 增量=%v", key, n)
		}
	}
	key := "tx_actor_failures_total{" + labels + `,stage="handler"}`
	if after[key] != before[key] {
		t.Fatal("提交失败改变了 Handler 结果")
	}
	SetActorMetrics(false)
	if m.On(Gate) != nil || !m.On(Gate).HandlerStart().IsZero() {
		t.Fatal("停用后仍记录耗时")
	}
}

func TestActorHistogramScopeAndAllocations(t *testing.T) {
	SetActorMetrics(true)
	defer SetActorMetrics(false)
	a := ActorMethod{Service: "sample", Kind: "role", Method: "Role.A", Command: "A"}
	b := ActorMethod{Service: "sample", Kind: "role", Method: "Role.B", Command: "B"}
	for _, ch := range []ActorChannel{Gate, KCP, Direct, Unary, Tell, Local} {
		r := a.On(ch)
		b.On(ch)
		async := ch == Tell || ch == Local
		external := !async && ch != Unary
		if r.HandlerStart().IsZero() == async {
			t.Fatalf("通道 %s 的执行计时开关错误", channelNames[ch])
		}
		if allocs := testing.AllocsPerRun(20, func() {
			r := a.On(ch)
			if !async {
				r.Waited(time.Millisecond)
			}
			r.Handled(r.HandlerStart(), nil)
			if external {
				r.Protocol(ActorStart(false))
			}
			if !async {
				r.Submitted(time.Millisecond, nil)
			}
		}); allocs != 0 {
			t.Fatalf("通道 %s 预绑定后每次记录分配 %v 次", channelNames[ch], allocs)
		}
	}
	// 尚未激活时也需同时暴露两个零值，存活数由同组计数相减得到。
	BindActorLifecycle("sample", "role")
	// 两个方法各绑定六个通道，按真实暴露的 _count 检查聚合，避免每方法重复注册等待和提交。
	counts := make(map[string]int)
	for key := range metricValues(t) {
		if strings.Contains(key, `service="sample"`) {
			name, _, _ := strings.Cut(key, "{")
			counts[name]++
		}
	}
	for name, want := range map[string]int{
		"protocol_seconds_count": 6, "wait_seconds_count": 4, "submit_seconds_count": 3, "handler_seconds_count": 4,
		"handled_total": 8, "submissions_total": 8, "failures_total": 12 * 7,
		"activations_total": 1, "removals_total": 1, "active": 0,
	} {
		if got := counts["tx_actor_"+name]; got != want {
			t.Errorf("%s 序列数 %d，期望 %d", name, got, want)
		}
	}
}
