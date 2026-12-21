// Package taskqueue 通过公开装配契约将预部署 JetStream 接入服务实例。
// 项目登记 Catalog 后，可独立启用 task-publisher 和 task-consumer。
package taskqueue

import (
	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/modules/tasks"
)

// StreamOptions 供服务通过 Defaults 配置连接 URL、预部署任务流 Stream 和发布主题 Subject。
type StreamOptions struct{ URL, Stream, Subject string }

func (StreamOptions) CModName() string { return "task-stream" }

// ConsumerOptions 绑定已部署的 Consumer、DeadLetter、处理期限 Timeout 和业务回调 Handle。
// Timeout 使用 Go 时长文本（如 "30s"），仅在选中消费模组时解析，必须大于零。
// 源消费者的 MaxDeliver 有限时必须同时提供 RecoveryStream 和 RecoveryConsumer。
// Handle 只取得任务处理上下文。需要动态存储授权的业务入口由所属服务绑定。
type ConsumerOptions struct {
	Consumer, DeadLetter             string
	RecoveryStream, RecoveryConsumer string
	Timeout                          string
	Handle                           tasks.Handler
}

func (ConsumerOptions) CModName() string { return "task-consumer" }

// Catalog 每次装配为当前服务构造独立的连接所有者。单独登记不会启动消费。
func Catalog() []cmod.Registration {
	return []cmod.Registration{
		cmod.Define(cmod.Spec{Name: "task-stream"}, newStream, cmod.Export("Source", (*stream).source)),
		cmod.Define(cmod.Spec{Name: "task-publisher", Requires: []cmod.Requirement{cmod.Require("task-stream")}},
			newPublisher, cmod.Export("Publisher", (*publisher).view)),
		cmod.Define(cmod.Spec{Name: "task-consumer", Requires: []cmod.Requirement{cmod.Require("task-stream")}}, newConsumer),
	}
}

type publisher struct {
	CMods struct{ Source source }
}

func newPublisher(cmod.Unit) (*publisher, error) { return new(publisher), nil }
func (*publisher) Start(cmod.Context) error      { return nil }
func (m *publisher) view() tasks.Publisher       { return m.CMods.Source }
