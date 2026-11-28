package server

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	framework "github.com/ngnl47/tx/internal/framework"
	"github.com/ngnl47/tx/meta"
)

// AssemblySelection 是依赖图解析后的 CMod 与 L4 服务只读集合。
type AssemblySelection struct {
	kernel framework.AssemblySelection
}

// NewAssemblySelection 创建供项目配置转换和测试使用的独立启动选择。
func NewAssemblySelection(cmodIDs []CModID, serviceNames []string) AssemblySelection {
	return AssemblySelection{kernel: framework.NewAssemblySelection(toFrameworkCModIDs(cmodIDs), serviceNames)}
}

// HasCMod 判断能力是否进入本轮启动闭包。
func (selection AssemblySelection) HasCMod(id CModID) bool {
	if selection.kernel.HasCMod(toFrameworkCModID(id)) {
		return true
	}
	if id == CModNode {
		for _, selected := range selection.kernel.CModIDs() {
			if strings.HasPrefix(string(selected), string(CModNode)+":") {
				return true
			}
		}
		return false
	}
	return false
}

// HasService 判断服务是否进入本轮启动集合。
func (selection AssemblySelection) HasService(name string) bool {
	return selection.kernel.HasService(name)
}

// CModIDs 返回稳定拓扑顺序的 CMod ID。
func (selection AssemblySelection) CModIDs() []CModID {
	kernel := selection.kernel.CModIDs()
	result := make([]CModID, len(kernel))
	for i, id := range kernel {
		result[i] = CModID(id)
	}
	return result
}

// ServiceNames 返回稳定字典序的服务名。
func (selection AssemblySelection) ServiceNames() []string {
	return selection.kernel.ServiceNames()
}

// CModConfigProvider 在依赖图确定后惰性转换本轮实际需要的配置。
type CModConfigProvider func(AssemblySelection) (Config, error)

// Builder 增量收集 Server 配置、CMod、服务和项目绑定。
type Builder struct {
	config         Config
	cmods          []CMod
	services       []ServiceRegistration
	configProvider CModConfigProvider
	types          meta.TypeRegistry
	setups         []func(Context) (func(), error)
	errs           []error
}

// New 创建 Server Builder。该函数不创建连接或启动 goroutine。
func New(config Config) *Builder {
	return &Builder{config: config}
}

// CMods 注册项目自定义能力模组。
func (builder *Builder) CMods(values ...CMod) *Builder {
	if builder == nil {
		return nil
	}
	builder.cmods = append(builder.cmods, values...)
	return builder
}

// Services 注册可由启动参数选择的 L4 服务。
func (builder *Builder) Services(values ...ServiceRegistration) *Builder {
	if builder == nil {
		return nil
	}
	builder.services = append(builder.services, values...)
	return builder
}

// ConfigProvider 注册按已选依赖闭包惰性转换配置的项目函数。
func (builder *Builder) ConfigProvider(provider CModConfigProvider) *Builder {
	if builder == nil {
		return nil
	}
	if provider == nil {
		builder.errs = append(builder.errs, errors.New("server: CMod config provider is nil"))
	} else if builder.configProvider != nil {
		builder.errs = append(builder.errs, errors.New("server: CMod config provider is already registered"))
	} else {
		builder.configProvider = provider
	}
	return builder
}

// GeneratedData 登记生成数据的类型元数据。
func (builder *Builder) GeneratedData(types meta.TypeRegistry) *Builder {
	if builder == nil {
		return nil
	}
	if types == nil {
		builder.errs = append(builder.errs, errors.New("server: generated data registry is required"))
	} else {
		builder.types = types
	}
	return builder
}

// Setup 注册能力启动后、服务构造前执行的项目胶水逻辑。
func (builder *Builder) Setup(setup func(Context) (func(), error)) *Builder {
	if builder == nil {
		return nil
	}
	if setup == nil {
		builder.errs = append(builder.errs, errors.New("server: setup is nil"))
	} else {
		builder.setups = append(builder.setups, setup)
	}
	return builder
}

// Build 校验静态注册信息并构造 Server，不启动外部资源。
func (builder *Builder) Build() (*Server, error) {
	if builder == nil {
		return nil, errors.New("server: builder is nil")
	}
	if err := errors.Join(builder.errs...); err != nil {
		return nil, err
	}
	options := make([]framework.Option, 0, 4+len(builder.cmods))
	if builder.configProvider != nil {
		options = append(options, framework.WithCModConfigProvider(func(selection framework.AssemblySelection) (framework.Config, error) {
			config, err := builder.configProvider(AssemblySelection{kernel: selection})
			if err != nil {
				return framework.Config{}, err
			}
			return config.toFramework(), nil
		}))
	}
	if builder.types != nil {
		options = append(options, framework.WithGeneratedData(builder.types))
	}
	for _, setup := range builder.setups {
		current := setup
		options = append(options, framework.WithSetup(func(runtime framework.Context) (cleanup func(), err error) {
			defer framework.RecoverCapability(&err)
			view := newSetupContext(runtime)
			return current(view)
		}))
	}
	frameworkServices := make([]framework.Service, 0, len(builder.services))
	frameworkCMods := make([]framework.CMod, 0, len(builder.cmods)+len(builder.services))
	for _, registration := range builder.services {
		if err := validateRegistration(registration); err != nil {
			return nil, err
		}
		var serviceNode *nodeCMod
		if slices.Contains(registration.Spec.Requires, CModNode) {
			serviceNode = &nodeCMod{service: registration.Spec.Name}
			if registration.Node != nil {
				serviceNode.factory = registration.Node.Factory
				serviceNode.confirmExit = registration.Node.ConfirmExit
				serviceNode.requires = append([]CModID(nil), registration.Node.Requires...)
			}
			frameworkCMods = append(frameworkCMods, &cmodAdapter{mod: serviceNode, node: serviceNode})
		} else if registration.Node != nil {
			return nil, fmt.Errorf("server: service %q declares Node without requiring CModNode", registration.Spec.Name)
		}
		frameworkServices = append(frameworkServices, &serviceAdapter{registration: registration, node: serviceNode})
	}
	options = append(options, framework.WithService(frameworkServices...))
	for _, mod := range builder.cmods {
		if isNil(mod) {
			return nil, errors.New("server: CMod is nil")
		}
		frameworkCMods = append(frameworkCMods, &cmodAdapter{mod: mod})
	}
	options = append(options, framework.WithCMod(frameworkCMods...))
	kernel, err := framework.New(builder.config.toFramework(), options...)
	if err != nil {
		return nil, fmt.Errorf("server: build server: %w", err)
	}
	return &Server{kernel: kernel}, nil
}
