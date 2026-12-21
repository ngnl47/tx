package metrics

import (
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/ngnl47/tx/storage"
	"github.com/prometheus/client_golang/prometheus"
)

type admissionSource struct {
	blocked func(storage.Backend) bool
}

var (
	admissionBlocked = prometheus.NewDesc("tx_storage_admission_blocked", "本进程是否有任一实例的业务存储健康闸门阻断该后端。", []string{"backend"}, nil)
	snapshotReady    = prometheus.NewDesc("tx_discovery_snapshot_ready", "本进程是否持有当前有效的成员目录快照。", nil, nil)
	watchErrors      = prometheus.NewDesc("tx_discovery_watch_errors_total", "成员 Watch 异常中断和重建失败的轮次。", nil, nil)

	admissionMu sync.Mutex
	admissions  = map[storage.Backend]map[*admissionSource]struct{}{
		storage.BackendRedis: {},
		storage.BackendMongo: {},
	}
	discoverySnapshot atomic.Pointer[func() (bool, uint64)]
)

// RegisterStorageAdmission 登记业务 Redis 或 Mongo 的准入读数，传入其他后端会 panic。
// blocked 应支持并发只读且不探测连接。注销只撤下本次登记，不等待已开始的抓取。
func RegisterStorageAdmission(backend storage.Backend, blocked func(storage.Backend) bool) func() {
	sources := admissions[backend]
	if sources == nil {
		panic("metrics: 未知存储后端")
	}
	source := &admissionSource{blocked: blocked}
	admissionMu.Lock()
	sources[source] = struct{}{}
	admissionMu.Unlock()
	return func() {
		admissionMu.Lock()
		delete(sources, source)
		admissionMu.Unlock()
	}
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
	for backend, sources := range admissions {
		// 只在锁内复制当前后端的来源，读取闸门和发送指标都不阻塞登记或注销。
		admissionMu.Lock()
		current := slices.Collect(maps.Keys(sources))
		admissionMu.Unlock()
		if len(current) != 0 {
			blocked := slices.ContainsFunc(current, func(s *admissionSource) bool { return s.blocked(backend) })
			gauge(admissionBlocked, blocked, backend.String())
		}
	}
	if read := discoverySnapshot.Load(); read != nil {
		ready, failures := (*read)()
		gauge(snapshotReady, ready)
		ch <- prometheus.MustNewConstMetric(watchErrors, prometheus.CounterValue, float64(failures))
	}
}
