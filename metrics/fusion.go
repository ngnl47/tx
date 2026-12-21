package metrics

import (
	"sync"

	"github.com/ngnl47/tx/storage/task"
	"github.com/prometheus/client_golang/prometheus"
)

var (
	fusionSource         = prometheus.NewDesc("tx_fusion_source_available", "本进程是否已接入索引式 Fusion。", nil, nil)
	savePending          = prometheus.NewDesc("tx_fusion_save_publish_pending", "各实例本地去重后的待发提示数之和，含正在发布的提示。", nil, nil)
	saveDeferred         = prometheus.NewDesc("tx_fusion_save_publish_deferred_total", "因满额或停收未接纳的提示次数。", nil, nil)
	savePublishExpired   = prometheus.NewDesc("tx_fusion_save_publish_expired_total", "已接纳但超出本地发布窗口或原定重投期限的提示数。", nil, nil)
	savePublishErrors    = prometheus.NewDesc("tx_fusion_save_publish_errors_total", "本地提示发布失败次数，包含重试。", nil, nil)
	saveClaimed          = prometheus.NewDesc("tx_fusion_save_claimed_total", "取得的有效租约数，含部分领取。", nil, nil)
	saveConflicts        = prometheus.NewDesc("tx_fusion_save_conflicts_total", "回写等待记录锁超时或 Mongo 条件写冲突的次数。", []string{"reason"}, nil)
	saveSettlementErrors = prometheus.NewDesc("tx_fusion_save_settlement_errors_total", "调度器按操作统计的结算错误次数，不含失租和停服取消。", []string{"stage"}, nil)
	saveHandlerErrors    = prometheus.NewDesc("tx_fusion_save_handler_errors_total", "回写处理失败次数，含重试，不含正常续排及停服取消。", nil, nil)
	savePollErrors       = prometheus.NewDesc("tx_fusion_save_poll_errors_total", "轮询返回错误的次数，含部分领取。", nil, nil)
	saveInflight         = prometheus.NewDesc("tx_fusion_save_inflight", "正在处理或结算的任务数。", nil, nil)
	savePollSuccess      = prometheus.NewDesc("tx_fusion_save_poll_last_success_timestamp_seconds", "各活跃实例最近一次无错误轮询的最早 Unix 秒，含空轮询，任一实例尚未成功时为零。", nil, nil)
	saveSettlements      = prometheus.NewDesc("tx_fusion_save_settlements_total", "Save 租约结算结果次数。", []string{"result"}, nil)
	saveConfirm          = prometheus.NewDesc("tx_fusion_save_confirm_total", "Mongo 写入后 Redis 返回的修订确认结果次数。", []string{"result"}, nil)
	saveMissing          = prometheus.NewDesc("tx_fusion_save_missing_payload_total", "领取时发现缺失载荷的条次。", nil, nil)
	dirtyPages           = prometheus.NewDesc("tx_fusion_dirty_pages_total", "Dirty 读页次数，含区段游标错误。", []string{"result"}, nil)
	dirtySlots           = prometheus.NewDesc("tx_fusion_dirty_slots_completed_total", "Dirty 成功读到末页的槽次，含空槽。", nil, nil)
	dirtyCandidates      = prometheus.NewDesc("tx_fusion_dirty_candidates_total", "按首次应回写时间计算的 Dirty 候选条次，允许重复发现。", []string{"age"}, nil)
	dirtyRepair          = prometheus.NewDesc("tx_fusion_dirty_repair_total", "按实际结果统计的 Dirty 补漏尝试次数。", []string{"result"}, nil)
	dirtyExpired         = prometheus.NewDesc("tx_fusion_dirty_expired_total", "消费时发现整组热键已消失且超期的次数。", nil, nil)
	dirtyLastExpired     = prometheus.NewDesc("tx_fusion_dirty_last_expired_timestamp_seconds", "活跃实例最近发现整组热键已消失且超期的 Unix 秒，尚未发现时为零。", nil, nil)
)

// 同一张表用于抓取和注销时的累计，避免为两条路径分别维护指标映射。
// SaveStats 含原子字段，始终通过指针读取，不复制整个统计对象。
var fusionCounters = [...]struct {
	desc  *prometheus.Desc
	label string
	read  func(*task.SaveStats) uint64
}{
	{saveDeferred, "", func(s *task.SaveStats) uint64 { return s.PublishDeferred.Load() }},
	{savePublishExpired, "", func(s *task.SaveStats) uint64 { return s.PublishExpired.Load() }},
	{savePublishErrors, "", func(s *task.SaveStats) uint64 { return s.PublishErrors.Load() }},
	{saveClaimed, "", func(s *task.SaveStats) uint64 { return s.Claimed.Load() }},
	{savePollErrors, "", func(s *task.SaveStats) uint64 { return s.PollErrors.Load() }},
	{saveHandlerErrors, "", func(s *task.SaveStats) uint64 { return s.HandlerErrors.Load() }},
	{saveConflicts, "lock_timeout", func(s *task.SaveStats) uint64 { return s.LockTimeouts.Load() }},
	{saveConflicts, "version", func(s *task.SaveStats) uint64 { return s.VersionConflicts.Load() }},
	{saveSettlements, "complete", func(s *task.SaveStats) uint64 { return s.Completed.Load() }},
	{saveSettlements, "retry", func(s *task.SaveStats) uint64 { return s.Retried.Load() }},
	{saveSettlements, "lease_lost", func(s *task.SaveStats) uint64 { return s.LeaseLost.Load() }},
	{saveSettlements, "error", func(s *task.SaveStats) uint64 { return s.SettleErrors.Load() }},
	{saveSettlementErrors, "complete", func(s *task.SaveStats) uint64 { return s.CompleteErrors.Load() }},
	{saveSettlementErrors, "followup", func(s *task.SaveStats) uint64 { return s.FollowupErrors.Load() }},
	{saveSettlementErrors, "retry", func(s *task.SaveStats) uint64 { return s.RetryErrors.Load() }},
	{saveConfirm, "confirmed", func(s *task.SaveStats) uint64 { return s.Confirmed.Load() }},
	{saveConfirm, "revision_changed", func(s *task.SaveStats) uint64 { return s.RevisionChanged.Load() }},
	{saveMissing, "", func(s *task.SaveStats) uint64 { return s.MissingPayload.Load() }},
	{dirtyPages, "ok", func(s *task.SaveStats) uint64 { return s.PagesOK.Load() }},
	{dirtyPages, "error", func(s *task.SaveStats) uint64 { return s.PageErrors.Load() }},
	{dirtySlots, "", func(s *task.SaveStats) uint64 { return s.SlotsCompleted.Load() }},
	{dirtyCandidates, "20m_to_24h", func(s *task.SaveStats) uint64 { return s.CandidatesRecent.Load() }},
	{dirtyCandidates, "ge_24h", func(s *task.SaveStats) uint64 { return s.CandidatesDay.Load() }},
	{dirtyRepair, "scheduled", func(s *task.SaveStats) uint64 { return s.RepairScheduled.Load() }},
	{dirtyRepair, "payload_restored", func(s *task.SaveStats) uint64 { return s.RepairRestored.Load() }},
	{dirtyRepair, "unchanged", func(s *task.SaveStats) uint64 { return s.RepairUnchanged.Load() }},
	{dirtyRepair, "error", func(s *task.SaveStats) uint64 { return s.RepairErrors.Load() }},
	{dirtyExpired, "", func(s *task.SaveStats) uint64 { return s.Expired.Load() }},
}

type fusionCounts [len(fusionCounters)]uint64

func (counts *fusionCounts) add(s *task.SaveStats) {
	for i, c := range fusionCounters {
		counts[i] += c.read(s)
	}
}

var (
	fusionMu            sync.Mutex
	fusionStats         = make(map[*task.SaveStats]int)
	retiredFusionCounts fusionCounts
)

// RegisterFusionStats 登记索引式 Fusion 运行时的读数。同一来源并存的登记只计一次。
// 所有者应在后台工作结束后注销，新运行时使用新的 SaveStats。最后一个来源退出后清空累计。
func RegisterFusionStats(stats *task.SaveStats) func() {
	if stats == nil {
		return func() {}
	}
	fusionMu.Lock()
	fusionStats[stats]++
	fusionMu.Unlock()
	return sync.OnceFunc(func() {
		fusionMu.Lock()
		defer fusionMu.Unlock()
		fusionStats[stats]--
		if fusionStats[stats] != 0 {
			return
		}
		delete(fusionStats, stats)
		if len(fusionStats) == 0 {
			retiredFusionCounts = fusionCounts{}
			return
		}
		// 进程指标仍在输出，保留注销时的累计值，避免部分实例退出导致计数器回退。
		retiredFusionCounts.add(stats)
	})
}

type fusionSnapshot struct {
	counts                           fusionCounts
	pending, inflight, poll, expired int64
}

// 抓取与注销在同一把锁下交接计数。只读本地原子字段，发送指标前已解锁。
func snapshotFusion() (fusionSnapshot, bool) {
	fusionMu.Lock()
	defer fusionMu.Unlock()
	v := fusionSnapshot{counts: retiredFusionCounts}
	first := true
	for s := range fusionStats {
		v.counts.add(s)
		v.pending += s.PublishPending.Load()
		v.inflight += s.Inflight.Load()
		v.expired = max(v.expired, s.LastExpired.Load())
		if t := s.LastPollSuccess.Load(); first || t < v.poll {
			v.poll = t
		}
		first = false
	}
	return v, !first
}

type fusionCollector struct{}

func (fusionCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, desc := range []*prometheus.Desc{
		fusionSource, savePending, saveDeferred, savePublishExpired, savePublishErrors, saveClaimed, savePollErrors, saveHandlerErrors, saveConflicts, saveSettlementErrors,
		saveInflight, savePollSuccess, saveSettlements, saveConfirm, saveMissing,
		dirtyPages, dirtySlots, dirtyCandidates, dirtyRepair, dirtyExpired, dirtyLastExpired,
	} {
		ch <- desc
	}
}

func (fusionCollector) Collect(ch chan<- prometheus.Metric) {
	gauge := func(desc *prometheus.Desc, value int64) {
		ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, float64(value))
	}
	v, ok := snapshotFusion()
	if !ok {
		gauge(fusionSource, 0)
		return
	}
	gauge(fusionSource, 1)
	gauge(savePending, v.pending)
	gauge(saveInflight, v.inflight)
	gauge(savePollSuccess, v.poll)
	gauge(dirtyLastExpired, v.expired)
	for i, c := range fusionCounters {
		var labels []string
		if c.label != "" {
			labels = []string{c.label}
		}
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.CounterValue, float64(v.counts[i]), labels...)
	}
}
