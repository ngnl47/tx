package metrics

import (
	"sync/atomic"

	"github.com/ngnl47/tx/storage/task"
	"github.com/prometheus/client_golang/prometheus"
)

var (
	fusionSource         = prometheus.NewDesc("tx_fusion_source_available", "本进程是否已接入索引式 Fusion。", nil, nil)
	savePending          = prometheus.NewDesc("tx_fusion_save_publish_pending", "本地去重待发提示数，含正在发布的提示。", nil, nil)
	saveDeferred         = prometheus.NewDesc("tx_fusion_save_publish_deferred_total", "因满额或停收未接纳的提示次数。", nil, nil)
	savePublishExpired   = prometheus.NewDesc("tx_fusion_save_publish_expired_total", "已接纳但超出本地发布窗口或原定重投期限的提示数。", nil, nil)
	savePublishErrors    = prometheus.NewDesc("tx_fusion_save_publish_errors_total", "本地提示发布失败次数，包含重试。", nil, nil)
	saveClaimed          = prometheus.NewDesc("tx_fusion_save_claimed_total", "取得的有效租约数，含部分领取。", nil, nil)
	saveConflicts        = prometheus.NewDesc("tx_fusion_save_conflicts_total", "回写等待记录锁超时或 Mongo 条件写冲突的次数。", []string{"reason"}, nil)
	saveSettlementErrors = prometheus.NewDesc("tx_fusion_save_settlement_errors_total", "调度器按操作统计的结算错误次数，不含失租和停服取消。", []string{"stage"}, nil)
	saveHandlerErrors    = prometheus.NewDesc("tx_fusion_save_handler_errors_total", "回写处理失败次数，含重试，不含正常续排及停服取消。", nil, nil)
	savePollErrors       = prometheus.NewDesc("tx_fusion_save_poll_errors_total", "轮询返回错误的次数，含部分领取。", nil, nil)
	saveInflight         = prometheus.NewDesc("tx_fusion_save_inflight", "正在处理或结算的任务数。", nil, nil)
	savePollSuccess      = prometheus.NewDesc("tx_fusion_save_poll_last_success_timestamp_seconds", "最近一次无错误轮询的 Unix 秒，含空轮询，尚未成功时为零。", nil, nil)
	saveSettlements      = prometheus.NewDesc("tx_fusion_save_settlements_total", "Save 租约结算结果次数。", []string{"result"}, nil)
	saveConfirm          = prometheus.NewDesc("tx_fusion_save_confirm_total", "Mongo 写入后 Redis 返回的修订确认结果次数。", []string{"result"}, nil)
	saveMissing          = prometheus.NewDesc("tx_fusion_save_missing_payload_total", "领取时发现缺失载荷的条次。", nil, nil)
	dirtyPages           = prometheus.NewDesc("tx_fusion_dirty_pages_total", "Dirty 读页次数，含区段游标错误。", []string{"result"}, nil)
	dirtySlots           = prometheus.NewDesc("tx_fusion_dirty_slots_completed_total", "Dirty 成功读到末页的槽次，含空槽。", nil, nil)
	dirtyCandidates      = prometheus.NewDesc("tx_fusion_dirty_candidates_total", "按首次应回写时间计算的 Dirty 候选条次，允许重复发现。", []string{"age"}, nil)
	dirtyRepair          = prometheus.NewDesc("tx_fusion_dirty_repair_total", "按实际结果统计的 Dirty 补漏尝试次数。", []string{"result"}, nil)
	dirtyExpired         = prometheus.NewDesc("tx_fusion_dirty_expired_total", "消费时发现整组热键已消失且超期的次数。", nil, nil)
	dirtyLastExpired     = prometheus.NewDesc("tx_fusion_dirty_last_expired_timestamp_seconds", "消费时最近发现整组热键已消失且超期的 Unix 秒，尚未发现时为零。", nil, nil)
)

type fusionRegistration struct{ *task.SaveStats }

var fusionStats atomic.Pointer[fusionRegistration]

// RegisterFusionStats 登记本进程唯一的 Fusion 统计来源。旧登记的注销不影响新来源。
func RegisterFusionStats(stats *task.SaveStats) func() {
	source := &fusionRegistration{stats}
	fusionStats.Store(source)
	return func() { fusionStats.CompareAndSwap(source, nil) }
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
	s := fusionStats.Load()
	if s == nil || s.SaveStats == nil {
		ch <- prometheus.MustNewConstMetric(fusionSource, prometheus.GaugeValue, 0)
		return
	}
	// 一次抓取固定一个运行时，不持有队列、连接或任务引用。
	gauge := func(desc *prometheus.Desc, value int64) {
		ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, float64(value))
	}
	counter := func(desc *prometheus.Desc, value uint64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(desc, prometheus.CounterValue, float64(value), labels...)
	}
	gauge(fusionSource, 1)
	gauge(savePending, s.PublishPending.Load())
	counter(saveDeferred, s.PublishDeferred.Load())
	counter(savePublishExpired, s.PublishExpired.Load())
	counter(savePublishErrors, s.PublishErrors.Load())
	counter(saveClaimed, s.Claimed.Load())
	counter(savePollErrors, s.PollErrors.Load())
	counter(saveHandlerErrors, s.HandlerErrors.Load())
	counter(saveConflicts, s.LockTimeouts.Load(), "lock_timeout")
	counter(saveConflicts, s.VersionConflicts.Load(), "version")
	gauge(saveInflight, s.Inflight.Load())
	gauge(savePollSuccess, s.LastPollSuccess.Load())
	counter(saveSettlements, s.Completed.Load(), "complete")
	counter(saveSettlements, s.Retried.Load(), "retry")
	counter(saveSettlements, s.LeaseLost.Load(), "lease_lost")
	counter(saveSettlements, s.SettleErrors.Load(), "error")
	counter(saveSettlementErrors, s.CompleteErrors.Load(), "complete")
	counter(saveSettlementErrors, s.FollowupErrors.Load(), "followup")
	counter(saveSettlementErrors, s.RetryErrors.Load(), "retry")
	counter(saveConfirm, s.Confirmed.Load(), "confirmed")
	counter(saveConfirm, s.RevisionChanged.Load(), "revision_changed")
	counter(saveMissing, s.MissingPayload.Load())
	counter(dirtyPages, s.PagesOK.Load(), "ok")
	counter(dirtyPages, s.PageErrors.Load(), "error")
	counter(dirtySlots, s.SlotsCompleted.Load())
	counter(dirtyCandidates, s.CandidatesRecent.Load(), "20m_to_24h")
	counter(dirtyCandidates, s.CandidatesDay.Load(), "ge_24h")
	counter(dirtyRepair, s.RepairScheduled.Load(), "scheduled")
	counter(dirtyRepair, s.RepairRestored.Load(), "payload_restored")
	counter(dirtyRepair, s.RepairUnchanged.Load(), "unchanged")
	counter(dirtyRepair, s.RepairErrors.Load(), "error")
	counter(dirtyExpired, s.Expired.Load())
	gauge(dirtyLastExpired, s.LastExpired.Load())
}
