package metrics

import (
	"strings"
	"sync"
	"testing"

	"github.com/ngnl47/tx/storage/task"
)

func TestFusionAggregatesActiveInstances(t *testing.T) {
	first, second := new(task.SaveStats), new(task.SaveStats)
	first.PublishPending.Store(2)
	first.Inflight.Store(1)
	first.LastPollSuccess.Store(100)
	first.LastExpired.Store(70)
	first.Expired.Store(1)
	first.RetryErrors.Store(5)
	second.PublishPending.Store(3)
	second.Inflight.Store(2)
	second.LastExpired.Store(80)
	second.Expired.Store(2)
	second.RetryErrors.Store(4)
	removeFirst := RegisterFusionStats(first)
	removeSecond := RegisterFusionStats(second)
	defer removeFirst()
	defer removeSecond()
	check := func(pending, inflight, poll, expiredAt, expired, retries float64) {
		t.Helper()
		values := metricValues(t)
		for k, want := range map[string]float64{
			"source_available":                            1,
			"save_publish_pending":                        pending,
			"save_inflight":                               inflight,
			"save_poll_last_success_timestamp_seconds":    poll,
			"dirty_last_expired_timestamp_seconds":        expiredAt,
			"dirty_expired_total":                         expired,
			`save_settlement_errors_total{stage="retry"}`: retries,
		} {
			if got, ok := values["tx_fusion_"+k]; !ok || got != want {
				t.Errorf("%s = %v，存在 %v，期望 %v", k, got, ok, want)
			}
		}
	}
	check(5, 3, 0, 80, 3, 9)
	second.LastPollSuccess.Store(120)
	check(5, 3, 100, 80, 3, 9)
	// 最后一次抓取之后、注销之前的计数也要纳入，且不能继续读取已注销的来源。
	second.RetryErrors.Add(1)
	removeSecond()
	removeSecond()
	second.RetryErrors.Add(10)
	first.Expired.Add(1)
	check(2, 1, 100, 70, 4, 10)
	removeFirst()
	if values := metricValues(t); values["tx_fusion_source_available"] != 0 {
		t.Fatal("最后一个来源注销后仍报告 Fusion 可用")
	}
	next := RegisterFusionStats(new(task.SaveStats))
	defer next()
	removeFirst()
	check(0, 0, 0, 0, 0, 0)
}

func TestFusionConcurrentUnregister(t *testing.T) {
	keep := RegisterFusionStats(new(task.SaveStats))
	defer keep()
	const n = 8
	var workers sync.WaitGroup
	for range n {
		stats := new(task.SaveStats)
		stats.Claimed.Add(1)
		unregister := RegisterFusionStats(stats)
		// 同一来源重复登记只累计一次，最后一个撤销才交接计数。
		other := RegisterFusionStats(stats)
		workers.Go(unregister)
		workers.Go(other)
		workers.Go(other)
	}
	workers.Wait()
	if got := metricValues(t)["tx_fusion_save_claimed_total"]; got != n {
		t.Fatalf("并发注销后租约计数 %v，期望 %d", got, n)
	}
}

func TestFusionMetricsSourceAndSeries(t *testing.T) {
	read := func() map[string]float64 {
		t.Helper()
		values := metricValues(t)
		for k := range values {
			if !strings.HasPrefix(k, "tx_fusion_") {
				delete(values, k)
			}
		}
		return values
	}
	// 调度器可在统计来源登记前发现过期，首次抓取必须带出已有的计数与时间。
	previous := new(task.SaveStats)
	previous.Expired.Add(1)
	previous.LastExpired.Store(123)
	old := RegisterFusionStats(previous)
	defer old()
	if first := read(); first["tx_fusion_dirty_expired_total"] != 1 || first["tx_fusion_dirty_last_expired_timestamp_seconds"] != 123 {
		t.Fatalf("首次抓取丢失过期事件 %v", first)
	}
	stats := new(task.SaveStats)
	stop := RegisterFusionStats(stats)
	defer stop()
	old()
	values := read()
	last, ok := values["tx_fusion_dirty_last_expired_timestamp_seconds"]
	if _, present := values["tx_fusion_save_handler_errors_total"]; !present {
		t.Error("缺少独立的 Handler 失败计数")
	}
	for _, key := range []string{
		`save_conflicts_total{reason="lock_timeout"}`, `save_conflicts_total{reason="version"}`,
		`save_settlement_errors_total{stage="complete"}`, `save_settlement_errors_total{stage="followup"}`, `save_settlement_errors_total{stage="retry"}`,
	} {
		if v, exists := values["tx_fusion_"+key]; !exists || v != 0 {
			t.Errorf("缺少独立零值 %s", key)
		}
	}
	if !ok || last != 0 || len(values) != 33 || values["tx_fusion_source_available"] != 1 {
		t.Fatalf("空闲来源的固定序列 %v", values)
	}
	stats.PublishExpired.Add(5)
	stats.Claimed.Add(2)
	stats.Inflight.Add(1)
	stats.HandlerErrors.Add(3)
	stats.LockTimeouts.Add(2)
	stats.VersionConflicts.Add(1)
	stats.SettleErrors.Add(6)
	stats.CompleteErrors.Add(1)
	stats.FollowupErrors.Add(2)
	stats.RetryErrors.Add(3)
	stats.Confirmed.Add(1)
	stats.LeaseLost.Add(1)
	stats.RepairRestored.Add(3)
	stats.CandidatesDay.Add(4)
	values = read()
	for k, want := range map[string]float64{
		"save_publish_expired_total":                     5,
		"save_claimed_total":                             2,
		"save_handler_errors_total":                      3,
		`save_conflicts_total{reason="lock_timeout"}`:    2,
		`save_conflicts_total{reason="version"}`:         1,
		`save_settlement_errors_total{stage="complete"}`: 1,
		`save_settlement_errors_total{stage="followup"}`: 2,
		`save_settlement_errors_total{stage="retry"}`:    3,
		`save_settlements_total{result="error"}`:         6,
		"save_inflight":                                  1,
		`save_confirm_total{result="confirmed"}`:         1,
		`save_settlements_total{result="lease_lost"}`:    1,
		`dirty_repair_total{result="payload_restored"}`:  3,
		`dirty_candidates_total{age="ge_24h"}`:           4,
	} {
		if got := values["tx_fusion_"+k]; got != want {
			t.Errorf("%s = %v，期望 %v", k, got, want)
		}
	}
	stop()
	if values = read(); len(values) != 1 || values["tx_fusion_source_available"] != 0 {
		t.Fatalf("注销后只应保留来源状态 %v", values)
	}
}
