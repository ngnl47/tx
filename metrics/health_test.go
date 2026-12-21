package metrics

import (
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/ngnl47/tx/storage"
	"github.com/prometheus/client_golang/prometheus"
)

func TestAdmissionAggregatesActiveInstances(t *testing.T) {
	const redis = `tx_storage_admission_blocked{backend="redis"}`
	const mongo = `tx_storage_admission_blocked{backend="mongo"}`
	var blocked atomic.Bool
	blocked.Store(true)
	game := RegisterStorageAdmission(storage.BackendRedis, func(storage.Backend) bool { return blocked.Load() })
	gate := RegisterStorageAdmission(storage.BackendRedis, func(storage.Backend) bool { return false })
	login := RegisterStorageAdmission(storage.BackendMongo, func(storage.Backend) bool { return false })
	defer game()
	defer gate()
	defer login()
	check := func(want float64) {
		t.Helper()
		values := metricValues(t)
		if v, ok := values[redis]; !ok || v != want {
			t.Errorf("Redis 阻断读数 %v，存在 %v，期望 %v", v, ok, want)
		}
		if v, ok := values[mongo]; !ok || v != 0 {
			t.Errorf("独立 Mongo 读数 %v，存在 %v", v, ok)
		}
	}
	check(1)
	blocked.Store(false)
	check(0)
	gate()
	gate()
	blocked.Store(true)
	check(1)
	game()
	if _, ok := metricValues(t)[redis]; ok {
		t.Fatal("全部 Redis 来源注销后仍报告准入状态")
	}
}

func TestAdmissionUnregisterDuringScrape(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, resume := make(chan struct{}), make(chan struct{})
		remove := RegisterStorageAdmission(storage.BackendRedis, func(storage.Backend) bool {
			close(entered)
			<-resume
			return true
		})
		out := make(chan prometheus.Metric, 1)
		go healthCollector{}.Collect(out)
		<-entered
		// 已进入回调的抓取继续读取原来源，不能占住注销锁或影响下一次抓取。
		remove()
		healthCollector{}.Collect(out)
		if len(out) != 0 {
			t.Error("后续抓取不应再看到已注销的来源")
		}
		close(resume)
		<-out
	})
}

func TestRuntimeHealthSources(t *testing.T) {
	const redis = `tx_storage_admission_blocked{backend="redis"}`
	const mongo = `tx_storage_admission_blocked{backend="mongo"}`
	const ready = "tx_discovery_snapshot_ready"
	const failures = "tx_discovery_watch_errors_total"
	old := RegisterStorageAdmission(storage.BackendRedis, func(storage.Backend) bool { return false })
	stop := RegisterStorageAdmission(storage.BackendRedis, func(b storage.Backend) bool { return b == storage.BackendRedis })
	defer stop()
	old()
	watch := RegisterDiscoverySnapshot(func() (bool, uint64) { return false, 3 })
	defer watch()
	values := metricValues(t)
	if _, ok := values[mongo]; ok || values[redis] != 1 || values[failures] != 3 {
		t.Fatal("未装配 Mongo、已阻断 Redis、Watch 累计失败应能独立判断")
	}
	if value, ok := values[ready]; !ok || value != 0 {
		t.Fatal("快照失效必须报告 0")
	}
	stop()
	watch()
	values = metricValues(t)
	for _, name := range []string{redis, mongo, ready, failures} {
		if _, ok := values[name]; ok {
			t.Fatalf("注销后残留 %s", name)
		}
	}
}
