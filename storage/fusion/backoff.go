package fusion

import (
	"math"
	"math/rand/v2"
	"time"
)

const (
	defaultRetryInitialDelay = time.Second
	defaultRetryMultiplier   = 2
	defaultRetryMaxDelay     = time.Minute
	fallbackRetryJitter      = 0.2
)

// retryBackoff 只计算等待时长。发布器传入本地连续失败次数，调度器传入租约尝试次数。
type retryBackoff struct {
	initial, limit     time.Duration
	multiplier, jitter float64
	random             func() float64
}

func newRetryBackoff(initial, limit time.Duration, multiplier, jitter float64, random func() float64) retryBackoff {
	if initial <= 0 {
		initial = defaultRetryInitialDelay
	}
	if limit <= 0 {
		limit = defaultRetryMaxDelay
	}
	if multiplier <= 1 {
		multiplier = defaultRetryMultiplier
	}
	// 零表示关闭抖动，只有越界值才回退到默认比例。
	if jitter < 0 || jitter > 1 {
		jitter = fallbackRetryJitter
	}
	if random == nil {
		random = rand.Float64
	}
	return retryBackoff{
		initial: initial, limit: max(limit, initial),
		multiplier: multiplier, jitter: jitter, random: random,
	}
}

func (b retryBackoff) delay(attempts int) time.Duration {
	delay := b.initial
	if attempts > 1 && delay < b.limit {
		scaled := float64(delay) * math.Pow(b.multiplier, float64(attempts-1))
		if scaled >= float64(b.limit) {
			delay = b.limit
		} else {
			delay = time.Duration(scaled)
		}
	}
	if b.jitter == 0 {
		return delay
	}
	// 基础延迟先封顶，负抖动仍然生效。正抖动在相加前检查余量，避免时长溢出。
	offset := (b.random()*2 - 1) * b.jitter * float64(delay)
	if offset >= float64(b.limit-delay) {
		return b.limit
	}
	return max(time.Nanosecond, delay+time.Duration(offset))
}
