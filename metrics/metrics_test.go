package metrics

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHandlerExposesMessageMetricsAndMailboxCounts(t *testing.T) {
	var reads atomic.Int32
	clear := RegisterMailboxMetrics(func() int {
		reads.Add(1)
		return 3
	}, func() int64 { return 2048 })
	defer clear()
	RecordMsgQPublish(PublishSession, 1, time.Millisecond, nil)

	response := httptest.NewRecorder()
	Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	if response.Code != 200 {
		t.Fatalf("metrics status = %d", response.Code)
	}
	body := response.Body.String()
	if strings.Contains(body, "tx_msgq_backlog_") {
		t.Fatal("常规监控不应暴露逐邮箱遍历的积压指标")
	}
	if got := reads.Load(); got != 1 {
		t.Errorf("单次抓取读取了 %d 次邮箱，期望 1 次", got)
	}
	for _, want := range []string{
		`tx_msgq_mailbox_source_available 1`,
		`tx_msgq_replay_budget_source_available 1`,
		`tx_msgq_downlink_published_total{kind="session"} `,
		`tx_msgq_sessions 3`,
		`tx_msgq_replay_budget_bytes 2048`,
		`go_goroutines `,
		`process_cpu_seconds_total `,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q", want)
		}
	}
}

func TestRecordersKeepPartialPublishAndReclaimDistinct(t *testing.T) {
	before := metricValues(t)
	RecordReplayReclaim()
	RecordMsgQPublish(PublishRole, 2, time.Millisecond, errors.New("one mailbox overflowed"))
	after := metricValues(t)
	for metric, delta := range map[string]float64{
		"tx_msgq_replay_reclaimed_sessions_total":            1,
		`tx_msgq_downlink_published_total{kind="role"}`:      2,
		`tx_msgq_downlink_publish_errors_total{kind="role"}`: 1,
	} {
		if got := after[metric] - before[metric]; got != delta {
			t.Errorf("%s delta = %v, want %v", metric, got, delta)
		}
	}
}

func TestPublishTimingOffKeepsCounts(t *testing.T) {
	defer SetMsgQPublishTiming(true)
	before := metricValues(t)
	SetMsgQPublishTiming(false)
	start := StartMsgQPublish()
	if !start.IsZero() {
		t.Fatal("关闭耗时统计后仍记录了开始时间")
	}
	FinishMsgQPublish(PublishSession, 1, start, nil)
	FinishMsgQPublish(PublishRole, 2, start, errors.New("部分投递失败"))
	RecordMsgQPublish(PublishSession, 0, time.Millisecond, errors.New("发布失败"))
	off := metricValues(t)
	for metric, delta := range map[string]float64{
		`tx_msgq_downlink_published_total{kind="session"}`:       1,
		`tx_msgq_downlink_published_total{kind="role"}`:          2,
		`tx_msgq_downlink_publish_errors_total{kind="session"}`:  1,
		`tx_msgq_downlink_publish_errors_total{kind="role"}`:     1,
		`tx_msgq_downlink_publish_seconds_count{kind="session"}`: 0,
		`tx_msgq_downlink_publish_seconds_count{kind="role"}`:    0,
	} {
		if got, ok := off[metric]; !ok || got-before[metric] != delta {
			t.Errorf("%s 增量 %v，存在 %v，期望 %v", metric, got-before[metric], ok, delta)
		}
	}
	SetMsgQPublishTiming(true)
	// 开关只影响新调用，不能给未计时的旧调用补记样本。
	FinishMsgQPublish(PublishSession, 1, start, nil)
	RecordMsgQPublish(PublishSession, 1, 0, nil)
	start = StartMsgQPublish()
	SetMsgQPublishTiming(false)
	FinishMsgQPublish(PublishRole, 1, start, nil)
	on := metricValues(t)
	for _, kind := range []string{"session", "role"} {
		name := `tx_msgq_downlink_publish_seconds_count{kind="` + kind + `"}`
		if on[name]-off[name] != 1 {
			t.Errorf("每种发布应有一次有效耗时，含零耗时 %s", name)
		}
	}
}

func TestConcurrentScrapesUseOwnMailboxSource(t *testing.T) {
	entered, resume := make(chan struct{}), make(chan struct{})
	clear := RegisterMailboxMetrics(func() int {
		close(entered)
		<-resume
		return 1
	}, func() int64 { return 2 })
	first := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		Handler().ServeHTTP(first, httptest.NewRequest("GET", "/metrics", nil))
	}()
	select {
	case <-entered:
	case <-done:
		t.Fatal("首次抓取没有读取邮箱")
	}
	remove := RegisterMailboxMetrics(func() int { return 3 }, func() int64 { return 4 })
	clear()
	second := metricValues(t)
	remove()
	close(resume)
	<-done
	after := metricValues(t)
	for i, name := range []string{"tx_msgq_sessions", "tx_msgq_replay_budget_bytes"} {
		if !strings.Contains(first.Body.String(), name+" "+strconv.Itoa(i+1)+"\n") || second[name] != float64(i+3) {
			t.Errorf("并发抓取混用了两代来源 %s", name)
		}
		if got, ok := after[name]; !ok || got != 0 {
			t.Errorf("注销后 %s 应存在且为零", name)
		}
	}
}

func metricValues(t *testing.T) map[string]float64 {
	t.Helper()
	response := httptest.NewRecorder()
	Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	values := make(map[string]float64)
	for line := range strings.SplitSeq(response.Body.String(), "\n") {
		if !strings.HasPrefix(line, "tx_") && !strings.HasPrefix(line, "grpc_") {
			continue
		}
		parts := strings.Fields(line)
		if len(parts) != 2 {
			continue
		}
		value, err := strconv.ParseFloat(parts[1], 64)
		if err != nil {
			t.Fatal(err)
		}
		values[parts[0]] = value
	}
	return values
}

func TestListenExposesMetricsOnExplicitAddress(t *testing.T) {
	listener, err := Listen(context.Background(), "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	response, err := http.Get("http://" + listener.addr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	content, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || !strings.Contains(string(content), "go_goroutines ") {
		t.Fatalf("metrics response = %d, %q", response.StatusCode, content)
	}
}

func TestMailboxCountsStopAfterUnregister(t *testing.T) {
	clear := RegisterMailboxMetrics(func() int { return 0 }, nil)
	empty := metricValues(t)
	clear()
	absent := metricValues(t)
	for name, want := range map[string]float64{
		"tx_msgq_mailbox_source_available":       1,
		"tx_msgq_replay_budget_source_available": 0,
		"tx_msgq_sessions":                       0,
		"tx_msgq_replay_budget_bytes":            0,
	} {
		if got, ok := empty[name]; !ok || got != want {
			t.Errorf("空邮箱 %s = %v，存在 %v，期望 %v", name, got, ok, want)
		}
		if got, ok := absent[name]; !ok || got != 0 {
			t.Errorf("注销后 %s = %v，存在 %v，期望 0", name, got, ok)
		}
	}
}
