package metrics

import (
	"testing"

	"github.com/ngnl47/tx/storage"
)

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
