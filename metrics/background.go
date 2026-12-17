package metrics

import (
	"sync/atomic"

	"github.com/ngnl47/tx/internal/workstats"
	"github.com/prometheus/client_golang/prometheus"
)

// 只在采集时读取本进程计数，不访问缓存、待写根或任务队列。
func init() {
	counter := func(name, help string, value *atomic.Uint64) prometheus.CounterFunc {
		return prometheus.NewCounterFunc(prometheus.CounterOpts{Name: name, Help: help}, func() float64 { return float64(value.Load()) })
	}
	taskErrors := func(stage string, value *atomic.Uint64) prometheus.CounterFunc {
		return prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "tx_taskqueue_errors_total", Help: "任务续期失败和消费回调返回错误的次数，含耗尽恢复。", ConstLabels: prometheus.Labels{"stage": stage}}, func() float64 { return float64(value.Load()) })
	}
	registry.MustRegister(
		counter("tx_entitycache_release_errors_total", "实体缓存延迟回收尝试出错次数，不含正常保留和关闭取消。", &workstats.ReleaseErrors),
		counter("tx_procedure_deadlock_retries_total", "Procedure 因死锁决定重试的次数。", &workstats.DeadlockRetries),
		counter("tx_writeback_flush_errors_total", "WriteBack 周期、主动和排水刷写中逐根失败的次数。", &workstats.FlushErrors),
		counter("tx_writeback_collapses_total", "WriteBack 超出单根变更预算并执行收敛的次数。", &workstats.Collapses),
		taskErrors("renew", &workstats.TaskRenewalErrors),
		taskErrors("process", &workstats.TaskProcessErrors),
	)
}
