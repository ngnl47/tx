package metrics

import (
	"sync/atomic"

	"github.com/ngnl47/tx/storage"
	"github.com/prometheus/client_golang/prometheus"
)

var (
	admissionBlocked = prometheus.NewDesc("tx_storage_admission_blocked", "本进程的业务存储健康闸门是否阻断该后端。", []string{"backend"}, nil)
	snapshotReady    = prometheus.NewDesc("tx_discovery_snapshot_ready", "本进程是否持有当前有效的成员目录快照。", nil, nil)
	watchErrors      = prometheus.NewDesc("tx_discovery_watch_errors_total", "成员 Watch 异常中断和重建失败的轮次。", nil, nil)

	admissions = map[storage.Backend]*atomic.Pointer[func(storage.Backend) bool]{
		storage.BackendRedis: {},
		storage.BackendMongo: {},
	}
	discoverySnapshot atomic.Pointer[func() (bool, uint64)]
)

// RegisterStorageAdmission 登记业务 Redis 或 Mongo 的准入读数，传入其他后端会 panic。
// blocked 应支持并发只读且不探测连接。注销只撤下本次登记，不等待已开始的抓取。
func RegisterStorageAdmission(backend storage.Backend, blocked func(storage.Backend) bool) func() {
	source := admissions[backend]
	if source == nil {
		panic("metrics: 未知存储后端")
	}
	source.Store(&blocked)
	return func() { source.CompareAndSwap(&blocked, nil) }
}

// RegisterDiscoverySnapshot 登记当前快照有效性和跨 Watch 轮次累计的异常次数。
// read 应支持并发只读。注销只撤下本次登记，不等待已开始的抓取。
func RegisterDiscoverySnapshot(read func() (bool, uint64)) func() {
	discoverySnapshot.Store(&read)
	return func() { discoverySnapshot.CompareAndSwap(&read, nil) }
}

// 未启动或已卸载的能力没有读数，不能把缺失解释为健康。
type healthCollector struct{}

func (healthCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- admissionBlocked
	ch <- snapshotReady
	ch <- watchErrors
}

func (healthCollector) Collect(ch chan<- prometheus.Metric) {
	gauge := func(desc *prometheus.Desc, set bool, labels ...string) {
		var value float64
		if set {
			value = 1
		}
		ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, value, labels...)
	}
	for backend, source := range admissions {
		if read := source.Load(); read != nil {
			gauge(admissionBlocked, (*read)(backend), backend.String())
		}
	}
	if read := discoverySnapshot.Load(); read != nil {
		ready, failures := (*read)()
		gauge(snapshotReady, ready)
		ch <- prometheus.MustNewConstMetric(watchErrors, prometheus.CounterValue, float64(failures))
	}
}
