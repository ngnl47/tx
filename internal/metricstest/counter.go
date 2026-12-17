// Package metricstest 通过进程采集入口核对固定序列的增量。
package metricstest

import (
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/ngnl47/tx/metrics"
)

// ExpectIncrease 在用例及其资源收尾后核对计数。使用同一序列的用例不能并行。
func ExpectIncrease(t *testing.T, key string, want int) {
	t.Helper()
	read := func() float64 {
		t.Helper()
		w := httptest.NewRecorder()
		metrics.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		for line := range strings.SplitSeq(w.Body.String(), "\n") {
			if value, ok := strings.CutPrefix(line, key+" "); ok {
				n, err := strconv.ParseFloat(value, 64)
				if err != nil {
					t.Fatal(err)
				}
				return n
			}
		}
		t.Fatalf("未采集到 %s，HTTP %d", key, w.Code)
		return 0
	}
	before := read()
	t.Cleanup(func() {
		if delta := read() - before; delta != float64(want) {
			t.Errorf("%s 增量 %v，期望 %d", key, delta, want)
		}
	})
}
