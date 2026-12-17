package fusion

import (
	"math"
	"testing"
	"time"
)

func TestFusionRetryBackoff(t *testing.T) {
	const large = time.Duration(math.MaxInt64)
	for _, tc := range []struct {
		name                       string
		attempts                   int
		initial, limit             time.Duration
		multiplier, jitter, sample float64
		want                       time.Duration
	}{
		{"默认无抖动", 1, 0, 0, 0, 0, 0, time.Second},
		{"指数增长", 3, time.Second, time.Minute, 1.5, 0, 0, 2250 * time.Millisecond},
		{"先封顶再负抖动", math.MaxInt, 0, 0, 0, 0.2, 0, 48 * time.Second},
		{"正抖动未封顶", 1, time.Second, time.Minute, 2, 0.2, 0.75, 1100 * time.Millisecond},
		{"正抖动封顶", 3, time.Second, 5 * time.Second, 2, 1, 0.75, 5 * time.Second},
		{"下限为正", 1, 0, 0, 0, 1, 0, time.Nanosecond},
		{"上限不低于初值", 2, 2 * time.Second, time.Second, 2, 0, 0, 2 * time.Second},
		{"正抖动不能溢出", 1, large, large, 2, 1, 0.75, large},
	} {
		t.Run(tc.name, func(t *testing.T) {
			random := func() float64 { return tc.sample }
			publisher := NewDelayTaskDispatcherWithOptions(nil, DelayTaskDispatcherOptions{
				RetryInitialDelay: tc.initial, RetryMaxDelay: tc.limit, RetryMultiplier: tc.multiplier,
				RetryJitter: tc.jitter, Random: random,
			})
			scheduler := NewSchedulerWithOptions(nil, SchedulerOptions{
				RetryInitialDelay: tc.initial, RetryMaxDelay: tc.limit, RetryMultiplier: tc.multiplier,
				RetryJitter: tc.jitter, Random: random,
			})
			if p, s := publisher.backoff.delay(tc.attempts), scheduler.backoff.delay(tc.attempts); p != tc.want || s != tc.want {
				t.Fatalf("发布退避 %v，任务退避 %v，期望 %v", p, s, tc.want)
			}
		})
	}
}
