// Package metrics 提供 SID 邮箱、Mesh 一元 RPC、Actor、存储、服务发现和 Go/进程指标。
// 各模块通过 Record 系列函数观测，Handler 暴露独立注册表，Listen 可选地启动专用采集端口。
// 邮箱统计通过 RegisterMailboxMetrics 按采集读取，不接管被观察资源的生命周期。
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
	publishTimingDisabled atomic.Bool
	mailbox               atomic.Pointer[mailboxSource]

	sessionsDesc      = prometheus.NewDesc("tx_msgq_sessions", "本实例 SID 目录条目数，含初始化和短断保留，近似反映存活会话数。", nil, nil)
	budgetDesc        = prometheus.NewDesc("tx_msgq_replay_budget_bytes", "本实例回放预算的当前计费值，按编码载荷加每条 64 字节计，预算来源有效时读取。", nil, nil)
	mailboxSourceDesc = prometheus.NewDesc("tx_msgq_mailbox_source_available", "本次抓取是否有本地 SID 目录计数来源。", nil, nil)
	budgetSourceDesc  = prometheus.NewDesc("tx_msgq_replay_budget_source_available", "本次抓取是否有已开启的实例回放预算来源。", nil, nil)
)

type mailboxSource struct {
	sessions func() int
	charge   func() int64
}

func init() {
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		msgqReclaimed, msgqPublished, msgqPublishErrors, msgqPublishSeconds,
		mailboxCollector{}, fusionCollector{}, healthCollector{},
		actorWait, actorHandler, actorProtocol, actorSubmit, actorHandled, actorSubmissions, actorFailures,
		actorCreated, actorRemoved,
	)
}

type mailboxCollector struct{}

func (mailboxCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- sessionsDesc
	ch <- budgetDesc
	ch <- mailboxSourceDesc
	ch <- budgetSourceDesc
}

func (mailboxCollector) Collect(ch chan<- prometheus.Metric) {
	var sessions int
	var charge int64
	var mailboxAvailable, budgetAvailable float64
	source := mailbox.Load()
	if source != nil && source.sessions != nil {
		sessions = source.sessions()
		mailboxAvailable = 1
	}
	if source != nil && source.charge != nil {
		charge = source.charge()
		budgetAvailable = 1
	}
	ch <- prometheus.MustNewConstMetric(sessionsDesc, prometheus.GaugeValue, float64(sessions))
	ch <- prometheus.MustNewConstMetric(budgetDesc, prometheus.GaugeValue, float64(charge))
	ch <- prometheus.MustNewConstMetric(mailboxSourceDesc, prometheus.GaugeValue, mailboxAvailable)
	ch <- prometheus.MustNewConstMetric(budgetSourceDesc, prometheus.GaugeValue, budgetAvailable)
}

// MustRegister 在进程初始化时将应用指标注册到 Handler 使用的独立注册表。
// 同一收集器只注册一次，重复或描述冲突时 panic。
func MustRegister(collectors ...prometheus.Collector) {
	registry.MustRegister(collectors...)
}

// Handler 返回独立注册表的 Prometheus 采集入口。
func Handler() http.Handler { return promhttp.HandlerFor(registry, promhttp.HandlerOpts{}) }

// RegisterMailboxMetrics 登记进程内 SID 目录数和回放预算读数。关闭预算时传入 nil。
// 每次抓取固定一代来源，各读一次。回调应支持并发、只读且开销固定，缺失时对应来源标记和值均为零。
// 新登记替换旧来源。注销只解除本次登记，不等待已开始的抓取结束。
func RegisterMailboxMetrics(sessions func() int, charge func() int64) func() {
	source := &mailboxSource{sessions: sessions, charge: charge}
	mailbox.Store(source)
	return func() { mailbox.CompareAndSwap(source, nil) }
}

// RecordReplayReclaim 记录一个因超过实例回收水位而结束的 SID。
func RecordReplayReclaim() { msgqReclaimed.Inc() }

// SetMsgQPublishTiming 控制进程内下行发布耗时统计，默认为开启。计数始终保留。
func SetMsgQPublishTiming(enabled bool) { publishTimingDisabled.Store(!enabled) }

// StartMsgQPublish 在发布入口决定是否计时，关闭时返回零时间并跳过读钟。
func StartMsgQPublish() time.Time {
	if publishTimingDisabled.Load() {
		return time.Time{}
	}
	return time.Now()
}

// FinishMsgQPublish 按本次发布开始时的开关记录，零时间表示未计时。
func FinishMsgQPublish(kind PublishKind, delivered int, started time.Time, err error) {
	var duration time.Duration
	timed := !started.IsZero()
	if timed {
		duration = time.Since(started)
	}
	recordMsgQPublish(kind, delivered, duration, err, timed)
}

// RecordMsgQPublish 供调用方已有耗时时使用，开启统计时零耗时也是有效样本。
func RecordMsgQPublish(kind PublishKind, delivered int, duration time.Duration, err error) {
	recordMsgQPublish(kind, delivered, duration, err, !publishTimingDisabled.Load())
}

func recordMsgQPublish(kind PublishKind, delivered int, duration time.Duration, err error, timed bool) {
	published, failed, seconds := publishSession, publishSessionError, publishSessionSeconds
	if kind == PublishRole {
		published, failed, seconds = publishRole, publishRoleError, publishRoleSeconds
	}
	// 部分成功的广播同时保留已入队条数和一次发布错误。
	if delivered > 0 {
		published.Add(float64(delivered))
	}
	if err != nil {
		failed.Inc()
	}
	if timed {
		seconds.Observe(duration.Seconds())
	}
}
