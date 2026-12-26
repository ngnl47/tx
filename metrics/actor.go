package metrics

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// ActorChannel 按服务端接入路径分组。直连由宿主标明，不能从玩家正文推断。
type ActorChannel uint8

const (
	Direct ActorChannel = iota
	KCP
	Gate
	Unary
	Tell
	Local
)

var channelNames = [...]string{"direct", "kcp", "gate", "unary", "tell", "local"}

// ActorStage 只区分固定的失败阶段，不使用错误文本作为标签。
type ActorStage uint8

const (
	Admission ActorStage = iota
	Delivery
	Source
	Decode
	HandlerError
	Encode
	Submit
)

var stageNames = [...]string{"admission", "delivery", "source", "decode", "handler", "encode", "submit"}

var (
	actorEnabled     atomic.Bool
	actorLabels      = []string{"service", "kind", "method", "command", "channel"}
	actorWait        = actorHistogram("wait", "发起投递至 Actor 开始有效分派的等待秒数。", []string{"service", "kind", "channel"})
	actorHandler     = actorHistogram("handler", "Tell 和本地单向 Handler 实际执行秒数。", actorLabels)
	actorProtocol    = actorHistogram("protocol", "外部协议接入至分派返回的秒数，不含响应提交。", actorLabels)
	actorSubmit      = actorHistogram("submit", "外部响应提交到本地出口的秒数。", []string{"service", "channel"})
	actorHandled     = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tx_actor_handled_total", Help: "外部和业务 Unary 的 Handler 实际返回次数，含业务错误。"}, actorLabels)
	actorSubmissions = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tx_actor_submissions_total", Help: "外部和业务 Unary 的本地响应提交次数，含提交失败。"}, actorLabels)
	actorFailures    = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tx_actor_failures_total", Help: "Actor 路径按阶段统计的失败次数。"}, append(actorLabels, "stage"))
	actorCreated     = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tx_actor_activations_total", Help: "通信 Actor 成功激活次数。"}, []string{"service", "kind"})
	actorRemoved     = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tx_actor_removals_total", Help: "通信 Actor 实际移除次数。"}, []string{"service", "kind"})
)

func actorHistogram(stage, help string, labels []string) *prometheus.HistogramVec {
	return prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "tx_actor_" + stage + "_seconds", Help: help, Buckets: append(buckets, 2.5, 5, 10)}, labels)
}

// SetActorMetrics 在进程创建 Node 前设置。已创建的实体集合保留同一组生命周期计数。
func SetActorMetrics(enabled bool) { actorEnabled.Store(enabled) }

// ActorStart 为指标与已抽样的调用共用一个投递起点。两者均关闭时不读钟。
func ActorStart(sampled bool) time.Time {
	if actorEnabled.Load() || sampled {
		return time.Now()
	}
	return time.Time{}
}

// ActorMethod 由生成代码按静态方法声明持有，所有激活共享。首次使用后不可复制。
type ActorMethod struct {
	Service, ClientService, Kind, Method, Command string
	routes                                        [len(channelNames)]struct {
		once  sync.Once
		route *ActorRoute
	}
}

// ActorRoute 缓存固定维度的采集句柄，nil 表示未启用。
type ActorRoute struct {
	wait, handler, protocol, submit prometheus.Observer
	handled, submissions            prometheus.Counter
	failures                        [len(stageNames)]prometheus.Counter
}

// On 只为实际使用的通道绑定一次，稳定路径不再查找标签向量。
func (m *ActorMethod) On(ch ActorChannel) *ActorRoute {
	if m == nil || !actorEnabled.Load() {
		return nil
	}
	slot := &m.routes[ch]
	slot.once.Do(func() {
		service, command := m.Service, ""
		if ch == Gate || ch == KCP || ch == Direct {
			command = m.Command
			if m.ClientService != "" {
				service = m.ClientService
			}
		}
		labels := []string{service, m.Kind, m.Method, command, channelNames[ch]}
		r := &ActorRoute{}
		if ch == Tell || ch == Local {
			// 异步路径没有贯通的父链，用执行分布的 _count 统计返回次数。
			r.handler = actorHandler.WithLabelValues(labels...)
		} else {
			r.handled = actorHandled.WithLabelValues(labels...)
			r.submissions = actorSubmissions.WithLabelValues(labels...)
			r.wait = actorWait.WithLabelValues(service, m.Kind, channelNames[ch])
			if ch != Unary {
				r.submit = actorSubmit.WithLabelValues(service, channelNames[ch])
				r.protocol = actorProtocol.WithLabelValues(labels...)
			}
		}
		for i, stage := range stageNames {
			r.failures[i] = actorFailures.WithLabelValues(append(labels, stage)...)
		}
		slot.route = r
	})
	return slot.route
}

// HandlerStart 只有异步方法需要为执行分布读钟。同步调用直接使用抽样子 Span 的起止时间。
func (r *ActorRoute) HandlerStart() time.Time {
	if r != nil && r.handler != nil {
		return time.Now()
	}
	return time.Time{}
}

func (r *ActorRoute) Failed(stage ActorStage) {
	if r != nil {
		r.failures[stage].Inc()
	}
}

// Waited 使用进入分派时截取的终点，首次绑定采集句柄的成本不会落入等待时间。
func (r *ActorRoute) Waited(elapsed time.Duration) {
	if r != nil {
		r.wait.Observe(elapsed.Seconds())
	}
}

func (r *ActorRoute) Handled(start time.Time, err error) {
	if r == nil {
		return
	}
	if r.handler != nil {
		r.handler.Observe(time.Since(start).Seconds())
	} else {
		r.handled.Inc()
	}
	if err != nil {
		r.Failed(HandlerError)
	}
}

func (r *ActorRoute) Protocol(start time.Time) {
	if r != nil && !start.IsZero() {
		r.protocol.Observe(time.Since(start).Seconds())
	}
}

func (r *ActorRoute) Submitted(elapsed time.Duration, err error) {
	if r == nil {
		return
	}
	r.submissions.Inc()
	if r.submit != nil {
		r.submit.Observe(elapsed.Seconds())
	}
	if err != nil {
		r.Failed(Submit)
	}
}

// ActorLifecycle 在创建实体集合时同时绑定两项计数，供采集端按同组累计值计算存活数。
type ActorLifecycle struct {
	created, removed prometheus.Counter
}

func BindActorLifecycle(service, kind string) *ActorLifecycle {
	if !actorEnabled.Load() {
		return nil
	}
	return &ActorLifecycle{
		created: actorCreated.WithLabelValues(service, kind),
		removed: actorRemoved.WithLabelValues(service, kind),
	}
}

func (l *ActorLifecycle) Activated() {
	if l != nil {
		l.created.Inc()
	}
}

func (l *ActorLifecycle) Removed() {
	if l != nil {
		l.removed.Inc()
	}
}
