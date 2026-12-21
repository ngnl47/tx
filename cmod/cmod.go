// Package cmod 提供内置和项目模组共用的声明契约。
// 用 Define 声明工厂及导出能力，将定义交给 server.Project 的 CMods 清单。
// 登记只说明项目有哪些可用模组，不会启用它们。
package cmod

import (
	"context"

	"github.com/ngnl47/tx/component"
	"github.com/ngnl47/tx/internal/assembly"
)

// Context 内嵌 context.Context，只约束启动操作。后台任务通过 Tasks() 登记并等待实际退出。
type Context = assembly.Context

// Module 是受管能力的所有者。实现 Start(cmod.Context) error 取得资源，其他生命周期阶段按需实现。
// 需要借用能力时，在 CMods 结构体字段中只声明自己直接依赖的导出。注入在 Start 前完成。
type Module = assembly.Module

// Requirement 表示直接依赖或参数来源。模组的 Options 通过 CModName() string 指明所属模组。
type Requirement = assembly.Requirement

// Unit 是不需要配置的模组工厂的参数，值为模组名。
type Unit = assembly.Unit

// Require 按名称声明依赖。需要参数的模组也可从实例或框架默认配置取得参数。
func Require(name string) Unit { return Unit(name) }

// When 在条件不满足时省略这项声明。Go 会先求值参数，声明中不应打开资源。
func When(enabled bool, r Requirement) Requirement { return assembly.When(enabled, r) }

// Spec 描述模组自身的名称与依赖。Name 在项目内唯一，不能含斜线或使用保留名称 @service。
// Requires 授予直接使用权，Before 和 After 只约束已启用模组的顺序。
type Spec = assembly.Spec

// Registration 是可复用的模组定义，不持有运行实例。参数内引用的数据须保持只读。
type Registration = assembly.Registration

// Factory 接收模组自己的具体参数，每次返回独立的结构体指针。构造时不启动任务或打开连接。
type Factory[O Requirement, M Module] func(O) (M, error)

// ExportSpec 将能力声明与提供该能力的模组类型配对。
type ExportSpec[M Module] = assembly.ExportSpec[M]

// Export 以使用方的 CMods 字段名声明借用视图。get 在提供者启动成功后按需调用，不转移关闭权。
// 同名导出按声明类型匹配。私有具名类型只供同包模组按原类型借用。
// 导出接口时，实际返回值也应是借用视图，不能让使用者通过类型断言取回所有者。
func Export[M Module, T any](name string, get func(M) T) ExportSpec[M] {
	return assembly.Export(name, get)
}

// Define 组合名称、依赖、强类型工厂与可选导出。登记阶段不调用工厂和导出方法。
func Define[O Requirement, M Module](spec Spec, factory Factory[O, M], exports ...ExportSpec[M]) Registration {
	return assembly.Define(spec, factory, exports...)
}

// Validator 在获得外部资源前校验模组参数。
type Validator = component.Validator

// Opener 在业务方法绑定后准备执行入口。
type Opener interface{ Open(context.Context) error }

// Quiescer 分开通知停止准入和等待实际结束，以便先通知同组所有入口。
type Quiescer interface {
	Quiesce(context.Context) error
	WaitQuiesced(context.Context) error
}

// Input 将可失败的资源准备与主动领取分开。OpenInput 在所有服务启动后打开输入资源，
// 此时不能领工作。即使部分失败，宿主也会调用 Quiesce 和 WaitQuiesced。
// StartInput 在整批 Node 公布成功后调用一次，只启动准备好的消费循环，须立即返回。
// 先通知同组全部输入停领，等已领取的工作真实结束，再关闭 Actor 等执行入口。
// 返回错误时保留依赖，再次排水只续做未成功的步骤。
type Input interface {
	OpenInput(context.Context) error
	StartInput()
	Quiescer
}

// Drainer 在生产者结束后完成模组承担的业务收尾。
type Drainer = component.Drainer

// Stopper 释放物理资源。影响持久化和交接的必要操作应在排水阶段完成。
type Stopper = component.Stopper
