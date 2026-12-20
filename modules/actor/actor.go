// Package actor 提供业务和生成代码使用的执行契约。节点的创建与关闭由宿主管理。
package actor

import (
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/node"
)

type (
	// Context 仅在本次回调内有效。Next 成功后，原入口不得继续访问请求。
	Context = node.Context
	// Kind 在节点启动前装配静态方法和路由，同类实例共享方法表。
	Kind = node.ActorKind
	// Actor 指向一次激活，旧句柄不会指向同 ID 的后继实例。
	Actor = node.Actor
	// Handler 在本代邮箱内执行，不能把本次请求状态保存在共享方法上。
	Handler = node.ActorHandler
	// Route 声明允许从节点入口进入邮箱的方法。
	Route = node.ActorRoute
	// RouteOptions 决定服务发现公布的路由属性。
	RouteOptions = node.RouteOptions
	// RouteHandler 处理共享入口上的请求或事件。
	RouteHandler = node.RouteHandler
	// Counters 只计实际激活和移除。
	Counters = node.ActorCounters
	// Result 表示本次本地执行的结果，不代表网络交付。
	Result = node.ActorResult
	// Message 携带已编码的正文。投递后不得复用底层数组。
	Message = link.Message
)

// 本地执行区分未开工、已返回（含业务拒绝）和执行期间异常。
const (
	Skipped  = node.ActorSkipped
	Returned = node.ActorReturned
	Panicked = node.ActorPanicked
)

// 准入、执行和宿主状态由内核判定，调用方可以据此区分未接纳与结果未知。
var (
	ErrNotFoundActor    = node.ErrNotFoundActor
	ErrActorNotStarted  = node.ErrActorNotStarted
	ErrActorMailboxFull = node.ErrActorMailboxFull
	ErrActorPanicked    = node.ErrActorPanicked
	ErrNodeShutdown     = node.ErrNodeShutdown
	ErrNodeBusy         = node.ErrNodeBusy
)
