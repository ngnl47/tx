// Package metrics 提供进程级 SID 邮箱与 Go/进程指标；标签使用固定的发布类型。
// 各模块通过 Record 系列函数观测，Handler 暴露独立注册表，Listen 可选地启动专用采集端口。
// 邮箱统计通过 RegisterMailboxSnapshot 按采集读取，不接管被观察资源的生命周期。
package metrics

import (
	"net/http"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// PublishKind 区分精确会话投递与角色广播，取值不能来自用户身份。
type PublishKind uint8

const (
	PublishSession PublishKind = iota
	PublishRole
)

var (
	registry = prometheus.NewRegistry()
	buckets  = []float64{0.00001, 0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.04, 0.06, 0.08, 0.1, 0.15, 0.25, 0.5, 1}

	msgqReclaimed = prometheus.NewCounter(prometheus.CounterOpts{Name: "tx_msgq_replay_reclaimed_sessions_total", Help: "实例水位回收的逻辑会话总数。"})
	msgqPublished = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "tx_msgq_downlink_published_total", Help: "MsgQ 成功入队的下行消息数。",
	}, []string{"kind"})
	msgqPublishErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "tx_msgq_downlink_publish_errors_total", Help: "MsgQ 下行发布失败次数。",
	}, []string{"kind"})
	msgqPublishSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "tx_msgq_downlink_publish_seconds", Help: "MsgQ 下行消息入队耗时。", Buckets: buckets,
	}, []string{"kind"})
	publishSession        = msgqPublished.WithLabelValues("session")
	publishRole           = msgqPublished.WithLabelValues("role")
	publishSessionError   = msgqPublishErrors.WithLabelValues("session")
	publishRoleError      = msgqPublishErrors.WithLabelValues("role")
	publishSessionSeconds = msgqPublishSeconds.WithLabelValues("session")
	publishRoleSeconds    = msgqPublishSeconds.WithLabelValues("role")
	mailboxSnapshot       atomic.Pointer[snapshotSource]
)

type snapshotSource struct {
	charge func() int64
	read   func() (sessions, messages, bytes int)
}

func init() {
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		msgqReclaimed, msgqPublished, msgqPublishErrors, msgqPublishSeconds,
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "tx_msgq_sessions", Help: "本进程 MsgQ 会话数。"}, func() float64 {
			if source := mailboxSnapshot.Load(); source != nil {
				sessions, _, _ := source.read()
				return float64(sessions)
			}
			return 0
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "tx_msgq_backlog_messages", Help: "本进程未确认下行消息数。"}, func() float64 {
			if source := mailboxSnapshot.Load(); source != nil {
				_, messages, _ := source.read()
				return float64(messages)
			}
			return 0
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "tx_msgq_replay_budget_bytes", Help: "实例回放预算已计费字节数。"}, func() float64 {
			if source := mailboxSnapshot.Load(); source != nil && source.charge != nil {
				return float64(source.charge())
			}
			return 0
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "tx_msgq_backlog_bytes", Help: "本进程未确认下行消息正文的字节数。"}, func() float64 {
			if source := mailboxSnapshot.Load(); source != nil {
				_, _, bytes := source.read()
				return float64(bytes)
			}
			return 0
		}),
	)
}

// Handler 返回独立注册表的 Prometheus 采集入口。
func Handler() http.Handler { return promhttp.HandlerFor(registry, promhttp.HandlerOpts{}) }

// RegisterMailboxSnapshot 登记进程级邮箱统计来源，新登记会替换旧来源，不自动聚合多个来源。
// read 应支持并发调用，快速、只读且不改变邮箱状态；各指标独立读取，不保证同一时刻的组合快照。
// 返回函数只在当前来源仍是本次登记时解除它，不会移除后续登记的来源。
// 解除登记不等待已开始的采集回调退出，不能把它当作被观察资源的关闭屏障。
func RegisterMailboxSnapshot(read func() (sessions, messages, bytes int)) func() {
	return RegisterMailboxMetrics(read, nil)
}

// RegisterMailboxMetrics 同时登记邮箱积压和预算读取函数，生命周期同 RegisterMailboxSnapshot。
func RegisterMailboxMetrics(read func() (sessions, messages, bytes int), charge func() int64) func() {
	source := &snapshotSource{read: read, charge: charge}
	mailboxSnapshot.Store(source)
	return func() { mailboxSnapshot.CompareAndSwap(source, nil) }
}

// RecordReplayReclaim 记录一个因超过实例回收水位而结束的 SID。
func RecordReplayReclaim() { msgqReclaimed.Inc() }

// RecordMsgQPublish 统计实际入队数量；部分成功的广播也保留已入队数。
func RecordMsgQPublish(kind PublishKind, delivered int, duration time.Duration, err error) {
	if kind == PublishRole {
		if delivered > 0 {
			publishRole.Add(float64(delivered))
		}
		if err != nil {
			publishRoleError.Inc()
		}
		publishRoleSeconds.Observe(duration.Seconds())
		return
	}
	if delivered > 0 {
		publishSession.Add(float64(delivered))
	}
	if err != nil {
		publishSessionError.Inc()
	}
	publishSessionSeconds.Observe(duration.Seconds())
}
