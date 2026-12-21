// Package tasks 提供可靠 Actor 任务的持久投递契约，消费与确认由框架负责。
// 发布入口与 Actor 的普通 Call/Tell 分离；业务幂等和补偿由应用定义，部署侧预建 JetStream 资源。
package tasks

import (
	"context"
	"errors"
)

// Publisher 确认任务已持久发布，不等待目标 Actor 执行。
type Publisher interface {
	// Publish 返回 nil 表示收到 JetStream 持久发布确认，不表示 Actor 已接纳或业务已执行。
	// 发出请求后超时或连接错误可能留下未知结果，不能据此认定未发布并盲目重投。
	// 本入口不自动按业务身份去重，消费重投和业务侧重新发布都须由业务幂等承接。
	Publish(context.Context, Message) error
}

// Message 保存业务任务名称、全局实体 UID 和编码后的业务请求，不保存宿主或会话身份。
type Message struct {
	UID     int64
	Name    string
	Payload []byte
}

// Handler 等待业务执行完成；返回 nil 后确认源任务，ErrRejected 则先转存死信。
// 其他错误不确认，后续投递由 JetStream 消费策略决定。
// 实体定位、原生 Actor 调用和业务幂等由应用接线，不由队列维护第二套目录。
type Handler func(context.Context, Message) error

// ErrRejected 表示业务明确拒绝继续执行；队列先持久转存死信再确认源任务。
var ErrRejected = errors.New("task permanently rejected")
