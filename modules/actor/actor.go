// Package actor 提供本地执行契约。服务借用 Runtime，执行和通信资源分别由宿主管理。
package actor

import (
	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/internal/cluster/entityhost"
	"github.com/ngnl47/tx/internal/transport/packet"
)

type (
	// Runtime 只授予本实例的静态装配和执行能力，不提供通信、排水或关闭权。
	Runtime = actorruntime.Runtime
	// Context 仅在本次回调内有效。Next 成功后，原入口不得继续访问请求。
	Context = actorruntime.Context
	// Kind 在服务初始化时装配静态方法和路由，同类实例共享方法表。
	Kind = actorruntime.ActorKind
	// Actor 指向一次激活，旧句柄不会指向同 ID 的后继实例。
	Actor = actorruntime.Actor
	// Handler 在本代邮箱内执行，不能把本次请求状态保存在共享方法上。
	Handler = actorruntime.ActorHandler
	// Route 声明允许从单向入口进入邮箱的方法。
	Route = actorruntime.ActorRoute
	// RouteOptions 决定服务发现公布的路由属性。
	RouteOptions = actorruntime.RouteOptions
	// RouteHandler 处理共享入口上的请求或事件。
	RouteHandler = actorruntime.RouteHandler
	// Counters 只计实际激活和移除。
	Counters = actorruntime.ActorCounters
	// Result 表示本次本地执行的结果，不代表网络交付。
	Result = actorruntime.ActorResult
	// Message 携带已编码的正文。投递后不得复用底层数组。
	Message = packet.Message
)

// 本地执行区分未开工、已返回（含业务拒绝）和执行期间异常。
const (
	Skipped  = actorruntime.ActorSkipped
	Returned = actorruntime.ActorReturned
	Panicked = actorruntime.ActorPanicked
)

// 准入、执行和宿主状态由内核判定，调用方可以据此区分未接纳与结果未知。
var (
	ErrNotFoundActor    = actorruntime.ErrNotFoundActor
	ErrActorNotStarted  = actorruntime.ErrActorNotStarted
	ErrActorMailboxFull = actorruntime.ErrActorMailboxFull
	ErrActorPanicked    = actorruntime.ErrActorPanicked
	ErrNodeShutdown     = actorruntime.ErrNodeShutdown
	ErrNodeBusy         = actorruntime.ErrNodeBusy
	ErrBindingConflict  = entityhost.ErrBindingConflict
	ErrBindingUnknown   = entityhost.ErrBindingUnknown
)
