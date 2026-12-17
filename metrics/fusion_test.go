package metrics

import (
	"strings"
	"testing"

	"github.com/ngnl47/tx/storage/task"
)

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
