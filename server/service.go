package server

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/ngnl47/tx/internal/assembly"
	framework "github.com/ngnl47/tx/internal/framework"
)

// ServiceSpec 以服务为根声明直接依赖和本实例的默认参数。
type ServiceSpec = assembly.ServiceSpec

// ServiceRegistration 绑定本次启动的纯业务实例。仅为被选中的服务预检和注入能力。
type ServiceRegistration struct {
	Spec     ServiceSpec
	Instance Service
}

// Service 是由 Server 托管的 L4 运行单元。
type Service interface {
	// Init 在 CMod 准备完成后装配资源与 Handler，业务入口尚未开放。
	Init(context.Context) error
}

// ServiceStarter 执行通信就绪后的必备启动工作，返回成功后服务进入 Running。
type ServiceStarter interface{ Start(context.Context) error }

// ServiceDrainer 让服务停止接收新的外部工作。
type ServiceDrainer interface {
	// Drain 封闭服务外部入口并等待已接纳工作完成。
	Drain(context.Context) error
}

// ServiceStopper 释放服务持有的资源。
// 尚未完成时返回包含 component.ErrStopDeferred 的错误以保留依赖重试；其他错误作为最终结果。
type ServiceStopper interface {
	// Stop 幂等释放服务自身持有的资源。
	Stop(context.Context) error
}

type serviceAdapter struct {
	registration ServiceRegistration
	catalog      assembly.Catalog
	oneway       oneWayCMod
	host         entityHostCMod
	actors       actorRuntimeCMod
	locator      locatorCMod
	defaults     []assembly.Requirement
	plan         *assembly.Plan
	prepared     *assembly.Prepared
	source, view contextView
}

// 各模组只为本实例已选择的能力创建资源。
func (a *serviceAdapter) configure(cfg Config) {
	a.locator.config = cfg.Cluster
	a.oneway.configure(cfg)
	a.actors.unmarshal = cfg.NodeUnmarshal
}

func (a *serviceAdapter) Spec() framework.Spec {
	if a.plan != nil {
		return framework.ResolvedSpec(a.plan)
	}
	return framework.Spec{Name: a.registration.Spec.Name}
}

// BindResources 仅让内置模组的导出方法访问已选资源。业务入口使用独立的直接授权视图。
func (a *serviceAdapter) BindResources(runtime framework.Context) {
	a.plan, a.catalog, a.defaults = nil, nil, nil
	a.source = contextView{kernel: runtime, setup: true, owner: "builtin"}
}

type serviceContextKey struct{}

// ServiceContext 在 Service.Init 中取得本实例的身份、任务和准入视图。
// 静态能力由 CMods 字段取得，生成数据操作直接使用 Init 的上下文。
func ServiceContext(ctx context.Context) Context {
	runtime, ok := ctx.Value(serviceContextKey{}).(Context)
	if !ok {
		panic(framework.CapabilityError{Err: errors.New("server: 需要 Service.Init 的上下文")})
	}
	return runtime
}

func (adapter *serviceAdapter) Init(runtime framework.Context) (err error) {
	defer framework.RecoverCapability(&err)
	adapter.view.kernel = runtime
	prepared := adapter.prepared
	adapter.prepared = nil
	return prepared.Init(context.WithValue(runtime.Tasks(), serviceContextKey{}, &adapter.view))
}

func (adapter *serviceAdapter) Start(ctx context.Context) (err error) {
	defer framework.RecoverCapability(&err)
	if starter, ok := adapter.registration.Instance.(ServiceStarter); ok {
		return starter.Start(ctx)
	}
	return nil
}

func (adapter *serviceAdapter) Drain(ctx context.Context) error {
	if drainer, ok := adapter.registration.Instance.(ServiceDrainer); ok && !isNil(drainer) {
		return drainer.Drain(ctx)
	}
	return nil
}

func (adapter *serviceAdapter) Stop(ctx context.Context) error {
	if stopper, ok := adapter.registration.Instance.(ServiceStopper); ok && !isNil(stopper) {
		return stopper.Stop(ctx)
	}
	return nil
}

func (adapter *serviceAdapter) ShutdownError() error {
	if reporter, ok := adapter.registration.Instance.(CModShutdownReporter); ok {
		return reporter.ShutdownError()
	}
	return nil
}

func validateRegistration(registration ServiceRegistration) error {
	if strings.TrimSpace(registration.Spec.Name) == "" {
		return errors.New("server: service name is required")
	}
	if isNil(registration.Instance) {
		return fmt.Errorf("server: service %q instance is nil", registration.Spec.Name)
	}
	return nil
}

func isNil(value any) bool {
	if value == nil {
		return true
	}
	kind := reflect.ValueOf(value).Kind()
	return (kind == reflect.Chan || kind == reflect.Func || kind == reflect.Interface || kind == reflect.Map || kind == reflect.Pointer || kind == reflect.Slice) && reflect.ValueOf(value).IsNil()
}

// ServiceFlusher 在 Actor、后台任务和事务排空后完成必要的持久化、在途响应与服务交接。
// 失败时保留未完成的工作供显式续做，不能将这些责任延后到 Stop。
// 数据所有者在 ctx 总期限内有限重试未确认写入，返回可定位记录的最终错误。
// Run 不重复调用整轮 Flush；显式 Stop/交接仍保留可重试的进度。
type ServiceFlusher interface{ Flush(context.Context) error }

func (adapter *serviceAdapter) Flush(ctx context.Context) error {
	if flusher, ok := adapter.registration.Instance.(ServiceFlusher); ok && !isNil(flusher) {
		return flusher.Flush(ctx)
	}
	return nil
}
