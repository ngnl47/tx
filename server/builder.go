package server

import (
	"errors"
	"fmt"
	"slices"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/internal/assembly"
	framework "github.com/ngnl47/tx/internal/framework"
	"github.com/ngnl47/tx/meta"
)

// AssemblySelection 是装配选择冻结后的 CMod 与 L4 服务只读集合。
type AssemblySelection struct {
	kernel framework.AssemblySelection
}

// NewAssemblySelection 创建供项目配置转换和测试使用的独立启动选择。
func NewAssemblySelection(cmodIDs []CModID, serviceNames []string) AssemblySelection {
	return AssemblySelection{kernel: framework.NewAssemblySelection(toFrameworkCModIDs(cmodIDs), serviceNames)}
}

// HasCMod 判断能力是否进入本轮启动闭包。
func (selection AssemblySelection) HasCMod(id CModID) bool {
	return selection.kernel.HasCMod(toFrameworkCModID(id))
}

// HasService 判断服务是否进入本轮启动集合。
func (selection AssemblySelection) HasService(name string) bool {
	return selection.kernel.HasService(name)
}

// CModIDs 按首次启动顺序返回去重后的模组名，不含所有者所属实例的内部标识。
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

// CModConfigProvider 在整批声明冻结后按启动顺序逐实例调用，每次只包含该服务及其模组闭包。
type CModConfigProvider func(AssemblySelection) (Config, error)

// Project 保存项目可用的模组定义。登记不启用模组，也不授予服务使用权。
// Build 检查定义清单，Run 或 Start 只解析选中服务的依赖。
type Project struct {
	CMods []cmod.Registration
}

// New 取得项目清单快照，构建器之间不共享可变的登记切片。
func (p Project) New(config Config) *Builder {
	return &Builder{config: config, definitions: slices.Clone(p.CMods)}
}

// Builder 增量收集 Server 配置、服务和项目绑定。
type Builder struct {
	config         Config
	definitions    []cmod.Registration
	services       []ServiceRegistration
	configProvider CModConfigProvider
	types          meta.TypeRegistry
	setups         []func(Context) (func(), error)
	errs           []error
}

// New 创建 Server Builder。该函数不创建连接或启动 goroutine。
func New(config Config) *Builder {
	return Project{}.New(config)
}

// Services 注册可由启动参数选择的 L4 服务。
func (builder *Builder) Services(values ...ServiceRegistration) *Builder {
	if builder == nil {
		return nil
	}
	builder.services = append(builder.services, values...)
	return builder
}

// ConfigProvider 注册按实际选择惰性转换配置的项目函数。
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

// Setup 注册能力启动后、服务 Init 前执行的项目胶水逻辑。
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
	catalog, err := assembly.NewCatalog(append(builtins(), builder.definitions...))
	if err != nil {
		return nil, err
	}
	clusters := make(map[string]*clusterCMod)
	options := make([]framework.Option, 0, 4)
	if builder.configProvider != nil {
		options = append(options, framework.WithCModConfigProvider(func(selection framework.AssemblySelection) (framework.Config, error) {
			config, err := builder.configProvider(AssemblySelection{kernel: selection})
			if err != nil {
				return framework.Config{}, err
			}
			clusters[selection.ServiceNames()[0]].configure(config)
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
	for _, registration := range builder.services {
		if err := validateRegistration(registration); err != nil {
			return nil, err
		}
		registration.Spec.Requires = slices.Clone(registration.Spec.Requires)
		registration.Spec.Defaults = slices.Clone(registration.Spec.Defaults)
		// 每个实例持有自己的集群连接和默认事务执行器，配置转换不创建外部资源。
		cluster := &clusterCMod{}
		cluster.configure(builder.config)
		clusters[registration.Spec.Name] = cluster
		defaults := []cmod.Requirement{assembly.Default{Requirement: &ProcedureRegistration{kernel: framework.NewFusionProcedure()}, Requires: []cmod.Unit{"fusion-storage"}}}
		frameworkServices = append(frameworkServices, &serviceAdapter{
			registration: registration, cluster: cluster, defaults: defaults, catalog: catalog,
		})
	}
	options = append(options, framework.WithService(frameworkServices...), framework.WithNodePublication(publishNodes))
	kernel, err := framework.New(builder.config.toFramework(), options...)
	if err != nil {
		return nil, fmt.Errorf("server: build server: %w", err)
	}
	return &Server{kernel: kernel}, nil
}
