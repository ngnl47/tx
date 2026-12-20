package server

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"

	framework "github.com/ngnl47/tx/internal/framework"
)

// ServiceSpec 声明可选服务的稳定身份和能力依赖。
type ServiceSpec struct {
	// Name 是启动参数和服务发现中使用的稳定 L4 服务名。
	Name string
	// Requires 声明服务直接使用的 CMod，构造前由框架递归启用依赖并按拓扑启动。
	// Context 只允许取得显式声明的能力；间接依赖已启动不代表服务可以直接访问。
	Requires []CModID
}

// ServiceFactory 在依赖 CMod 准备完成后构造服务实例。
type ServiceFactory func(Context) (Service, error)

// ServiceRegistration 组合服务的静态规格和延迟构造工厂。
type ServiceRegistration struct {
	// Spec 描述服务身份和直接能力依赖。
	Spec ServiceSpec
	// Factory 在所有依赖 CMod 准备完成后构造服务实例。
	Factory ServiceFactory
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
	cluster      *clusterCMod
	node         *nodeCMod
	registration ServiceRegistration
	instance     Service
}

func (adapter *serviceAdapter) Spec() framework.Spec {
	return framework.Spec{
		Name:     adapter.registration.Spec.Name,
		Requires: adapter.requirements(),
	}
}

// requirements 将公开能力名映射到该服务的资源实例，业务仍声明 CModNode。
func (adapter *serviceAdapter) requirements() []framework.CModID {
	ids := toFrameworkCModIDs(adapter.registration.Spec.Requires)
	for i, id := range ids {
		if id == framework.CModID(CModNode) {
			ids[i] = framework.CModID(nodeCModID(adapter.registration.Spec.Name))
		}
	}
	return ids
}

func (adapter *serviceAdapter) Init(runtime framework.Context) (err error) {
	defer framework.RecoverCapability(&err)
	view := newContextView(runtime, "service "+fmt.Sprintf("%q", adapter.registration.Spec.Name), adapter.registration.Spec.Requires)
	view.node = adapter.node
	view.cluster = adapter.cluster
	instance, err := adapter.registration.Factory(view)
	if err != nil {
		return err
	}
	if isNil(instance) {
		return fmt.Errorf("server: service %q factory returned nil", adapter.registration.Spec.Name)
	}
	adapter.instance = instance
	ctx := context.Background()
	if tasks := runtime.Tasks(); tasks != nil {
		ctx = tasks
	}
	return instance.Init(ctx)
}

func (adapter *serviceAdapter) Start(ctx context.Context) (err error) {
	defer framework.RecoverCapability(&err)
	if starter, ok := adapter.instance.(ServiceStarter); ok {
		return starter.Start(ctx)
	}
	return nil
}

func (adapter *serviceAdapter) Drain(ctx context.Context) error {
	if drainer, ok := adapter.instance.(ServiceDrainer); ok && !isNil(drainer) {
		return drainer.Drain(ctx)
	}
	return nil
}

func (adapter *serviceAdapter) Stop(ctx context.Context) error {
	if stopper, ok := adapter.instance.(ServiceStopper); ok && !isNil(stopper) {
		return stopper.Stop(ctx)
	}
	return nil
}

func (adapter *serviceAdapter) ShutdownError() error {
	if reporter, ok := adapter.instance.(CModShutdownReporter); ok {
		return reporter.ShutdownError()
	}
	return nil
}

func validateRegistration(registration ServiceRegistration) error {
	if strings.TrimSpace(registration.Spec.Name) == "" {
		return errors.New("server: service name is required")
	}
	if registration.Factory == nil {
		return fmt.Errorf("server: service %q factory is nil", registration.Spec.Name)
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

// ServiceFlusher 在全部 Actor 与后台任务排空后保存服务拥有的数据。
// 数据所有者在 ctx 总期限内有限重试未确认写入，返回可定位记录的最终错误。
// Run 不重复调用整轮 Flush；显式 Stop/交接仍保留可重试的进度。
type ServiceFlusher interface{ Flush(context.Context) error }

func (adapter *serviceAdapter) Flush(ctx context.Context) error {
	if flusher, ok := adapter.instance.(ServiceFlusher); ok && !isNil(flusher) {
		return flusher.Flush(ctx)
	}
	return nil
}
