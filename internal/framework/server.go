package framework

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"

	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/modules/control"
	"github.com/ngnl47/tx/modules/discovery"
)

type Option func(*Server) error

// WithService 按声明顺序注册一个可由进程选择的服务。
func WithService(services ...Service) Option {
	return func(server *Server) error {
		server.services = append(server.services, services...)
		return nil
	}
}

// WithActorInputPublication 将最终公布交给内置通信层，宿主只决定提交时机。
func WithActorInputPublication(publish func(context.Context, []Service) error) Option {
	return func(s *Server) error {
		s.publishActorInputs = publish
		return nil
	}
}

// WithCModConfigProvider 注册惰性配置提供者。
// 普通业务代码不需要使用它；项目组合根可借此只转换本次启动集合需要的配置。
func WithCModConfigProvider(provider CModConfigProvider) Option {
	return func(server *Server) error {
		if provider == nil {
			return errors.New("framework: CMod config provider is nil")
		}
		if server.configProvider != nil {
			return errors.New("framework: CMod config provider is already registered")
		}
		server.configProvider = provider
		return nil
	}
}

// WithGeneratedData 将生成的类型元数据接入框架。
func WithGeneratedData(types meta.TypeRegistry) Option {
	return func(server *Server) error {
		if types == nil {
			return errors.New("framework: generated type registry is nil")
		}
		server.types = types
		return nil
	}
}

// WithSetup 注册项目胶水逻辑，它会在框架能力就绪后、服务启动前运行。
// 回调接收与服务相同且隔离所有权的 Context 契约，cleanup 按相反顺序执行。
func WithSetup(setup func(Context) (cleanup func(), err error)) Option {
	return func(server *Server) error {
		if setup == nil {
			return errors.New("framework: setup is nil")
		}
		server.setups = append(server.setups, setup)
		return nil
	}
}

// Server 持有进程公共 runtime 和选中服务的生命周期。
type Server struct {
	config Config

	servicePhases      map[string]*servicePhase
	services           []Service
	configProvider     CModConfigProvider
	publishActorInputs func(context.Context, []Service) error
	types              meta.TypeRegistry
	setups             []func(Context) (func(), error)

	// mu 协调启动、关闭和交接尝试，禁止生命周期阶段并行执行。
	mu           sync.Mutex
	starting     bool
	started      bool
	stopping     bool
	startDone    chan struct{}
	startCancel  context.CancelCauseFunc
	runtime      *runtime
	host         *serviceHost
	cmodHost     *cmodHost
	discovery    *discoveryRuntime
	control      *control.Server
	stopDone     chan struct{}
	stopErr      error
	drainAttempt *drainAttempt
	stopAttempt  *shutdownAttempt
	finalizing   bool
	finalizeErr  error
	fatalErr     error

	// 由上述生命周期阶段串行维护，不在执行清理回调时持有 mu。
	cleanups          []func()
	drainingPublished bool
	ingressDone       bool
	releaseDone       bool

	fatalOnce sync.Once
}

func New(config Config, options ...Option) (*Server, error) {
	config = config.clone()
	if err := config.Validate(); err != nil {
		return nil, err
	}
	server := &Server{config: config, stopDone: make(chan struct{})}
	for _, option := range options {
		if option == nil {
			return nil, errors.New("framework: option is nil")
		}
		if err := option(server); err != nil {
			return nil, err
		}
	}
	if _, err := newRegistry(server.services...); err != nil {
		return nil, err
	}
	return server, nil
}

// Run 启动服务并等待退出，按依赖顺序关闭进程资源。
// 入口不重试整轮关闭；待写数据的所有者在同一总期限内有限重试。
// 最终错误返回入口，由入口记录并非零退出。
func (server *Server) Run(ctx context.Context, options RunOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	startErr := server.Start(ctx, options)
	if startErr != nil && !errors.Is(startErr, errStopDeferred) {
		return startErr
	}
	server.mu.Lock()
	runtime := server.runtime
	server.mu.Unlock()
	if startErr == nil && runtime != nil && runtime.lifecycle != nil {
		select {
		case <-ctx.Done():
		case <-runtime.lifecycle.Done():
		}
	}
	return errors.Join(startErr, server.stopAfterRun())
}

// Start 装配框架资源并启动选中的服务；启动钩子遵守调用方的取消信号。
// 托管后台任务另用脱离取消的生命周期，关闭时先排空已接受工作再取消。
//
//	按所选服务装配并冻结直接授权 → 解析配置 → 创建运行时与能力视图
//	  → 按依赖启动 CMod → 执行 Setup → 初始化实体放置
//	  → 服务 Init → 准备 Node、RPC 与控制入口
//	  → 全部服务 Start 成功 → 开放会话发号与服务准入
//	  → 打开输入资源 → 标记进程 Running → 公布本批实例与通信端点 → 启动领取
//	任一阶段失败 → shutdown 回滚；未收尾完成则保留资源供 Stop 重试
//
// 公布 Work 是首次分配的提交点。提交后到达的取消按运行期关闭处理。
func (server *Server) Start(ctx context.Context, options RunOptions) (err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if server == nil {
		return errors.New("framework: server is nil")
	}
	server.mu.Lock()
	if server.starting || server.started || server.stopping || server.runtime != nil {
		server.mu.Unlock()
		return errors.New("framework: server is already started or stopping")
	}
	ctx, cancelStart := context.WithCancelCause(ctx)
	defer cancelStart(nil)
	server.startCancel = cancelStart
	server.starting = true
	server.startDone = make(chan struct{})
	server.mu.Unlock()
	var selected []Service
	var plan *assemblyPlan
	var committed bool
	defer func() {
		// 已经对外公布的实例可能持有实体归属，之后只能走运行期收尾。
		failure := recover()
		server.mu.Lock()
		if committed {
			server.started = true
			server.starting = false
			server.startCancel = nil
			close(server.startDone)
			fatal := server.fatalErr != nil
			server.mu.Unlock()
			if failure != nil {
				// 自定义输入同步 panic 时，先排水和写回。只有完整收尾成功才能确认退出。
				_ = server.stopAfterRun()
				panic(failure)
			}
			if fatal {
				go server.stopAfterFatal()
			}
			return
		}
		err = errors.Join(err, context.Cause(ctx), server.fatalErr)
		server.mu.Unlock()
		rollbackCtx, cancel := context.WithTimeout(context.Background(), effectiveDrainTimeout(server.config.Runtime.Lifecycle.DrainTimeout))
		cleanupErr := server.shutdown(rollbackCtx, false)
		cancel()
		err = errors.Join(err, cleanupErr)
		server.mu.Lock()
		server.starting = false
		server.startCancel = nil
		if !errors.Is(cleanupErr, errStopDeferred) {
			server.stopping = true
			server.stopErr = cleanupErr
			server.clearRuntimeLocked()
			close(server.stopDone)
		}
		close(server.startDone)
		server.mu.Unlock()
		if failure != nil {
			panic(failure)
		}
	}()
	if err := context.Cause(ctx); err != nil {
		return err
	}
	registry, err := newRegistry(server.services...)
	if err != nil {
		return err
	}
	selected, err = registry.selectServices(options.Services)
	if err != nil {
		return err
	}
	plan, err = server.assemble(ctx, options, selected)
	if err != nil {
		return err
	}
	if err := server.configureInstances(ctx, plan); err != nil {
		return err
	}
	if err := configureLogger(server.config.Log); err != nil {
		return fmt.Errorf("framework: configure logger: %w", err)
	}

	root := lifecycleRoot(ctx)
	runtime := &runtime{
		reportFatal:   server.reportFatal,
		config:        server.config,
		lifecycle:     root,
		selectedCMods: plan.process,
		instances:     plan.instances,
		instance: discovery.Instance{
			Version:  strings.TrimSpace(options.InstanceVersion),
			Services: selectedServiceNames(selected),
			Status:   discovery.StatusStarting,
		},
	}
	server.mu.Lock()
	runtime.serviceAccess = make(map[string]*runtimeAccess, len(selected))
	runtime.servicePhases = make(map[string]*servicePhase, len(selected))
	server.servicePhases = runtime.servicePhases
	for i, spec := range plan.services {
		inst := plan.instances[i]
		inst.runtime = runtime
		inst.endpoints = maps.Clone(options.ServiceEndpoints[spec.Name])
		// rpc 仅用于选择本实例公布地址。实际端点统一由宿主写入 Endpoint。
		delete(inst.endpoints, "rpc")
		inst.provider = inst.access(spec)
		runtime.serviceAccess[spec.Name] = inst.provider
		runtime.servicePhases[spec.Name] = &servicePhase{}
	}
	server.runtime = runtime
	server.mu.Unlock()

	// 在任何所有者预检或启动前，按所属服务绑定已经冻结的能力视图。
	for i, service := range selected {
		if graph := plan.services[i].Plan; graph != nil {
			txlog.Info("CMod 依赖图", "graph", graph)
		}
		if binder, ok := service.(interface{ BindResources(Context) }); ok {
			binder.BindResources(&serviceContext{runtime: runtime, scope: plan.instances[i]})
		}
	}

	cmodHost := plan.newHost(server)
	server.cmodHost = cmodHost
	if err := cmodHost.Start(ctx); err != nil {
		return err
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}

	setupContext := newServiceContext(runtime, nil)
	for _, setup := range server.setups {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		cleanup, setupErr := setup(setupContext)
		if setupErr != nil {
			return fmt.Errorf("framework: setup: %w", setupErr)
		}
		if cleanup != nil {
			server.cleanups = append(server.cleanups, cleanup)
		}
	}
	host := newServiceHost(registry, runtime)
	server.host = host
	if err := host.initServices(ctx, selected); err != nil {
		return err
	}
	if err := cmodHost.open(ctx); err != nil {
		return err
	}
	for _, inst := range runtime.instances {
		if inst.rpc != nil {
			if err := inst.rpc.Start(root, server.reportFatal); err != nil {
				return fmt.Errorf("framework: start %s RPC: %w", inst.name, err)
			}
		}
	}
	if err := server.startControl(options.ControlListen); err != nil {
		return err
	}
	if err := host.startServices(ctx); err != nil {
		return err
	}
	server.mu.Lock()
	startupErr := errors.Join(context.Cause(ctx), server.fatalErr)
	if startupErr == nil {
		runtime.enableSessionIDs()
		host.openServices()
	}
	server.mu.Unlock()
	if startupErr != nil {
		return startupErr
	}
	// 打开输入资源时仍可能失败。领取必须晚于远端可见的首次分配资格。
	if err := cmodHost.openInputs(ctx); err != nil {
		return err
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	// 所有可回滚钩子都已结束。提交期间不持有状态锁，Stop 仍等 startDone。
	server.mu.Lock()
	startupErr = errors.Join(context.Cause(ctx), server.fatalErr)
	server.mu.Unlock()
	if startupErr != nil {
		return startupErr
	}
	if server.discovery != nil {
		if err := server.publishInstances(ctx); err != nil {
			return fmt.Errorf("framework: publish instances: %w", err)
		}
	} else if server.publishActorInputs != nil {
		if err := server.publishActorInputs(ctx, selected); err != nil {
			return fmt.Errorf("framework: publish actor inputs: %w", err)
		}
	}
	committed = true
	runtime.setInstanceStatus(discovery.StatusRunning)
	// 整批公布成功才开放实例方法。主动输入的首次调用可以直接使用本批端点。
	for _, current := range host.started {
		if inst := current.access.scope; inst.rpc != nil {
			inst.rpcIngress.Store(current.ingress)
		}
	}
	cmodHost.inputs.start()
	txlog.Info("server started successfully",
		"app", server.config.AppID,
		"services", strings.Join(selectedServiceNames(selected), ","),
		"cmods", strings.Join(plan.ownerIDs(), ","),
		"components", strings.Join(cmodTopology(plan.ordered, newServiceSelection(selected)), ";"),
	)
	return nil
}

func (server *Server) reportFatal(err error) {
	if server == nil || err == nil {
		return
	}
	server.fatalOnce.Do(func() {
		server.mu.Lock()
		server.fatalErr = err
		if server.starting {
			cancel := server.startCancel
			server.mu.Unlock()
			cancel(err)
			return
		}
		server.mu.Unlock()
		go server.stopAfterFatal()
	})
}

func (server *Server) stopAfterFatal() {
	// 若加入的是租约失效前已经开始的普通关闭，须再执行异常终止，
	// 不能让该轮保留资源的结果把身份已失效的进程留在运行中。
	if err := server.Stop(context.Background()); errors.Is(err, errStopDeferred) {
		_ = server.Stop(context.Background())
	}
}

// Context 在 Start 成功后返回已经装配且隔离所有权的能力视图。
func (server *Server) Context() Context {
	if server == nil {
		return nil
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if !server.started || server.stopping || server.finalizing || server.runtime == nil {
		return nil
	}
	return newServiceContext(server.runtime, nil)
}

func (server *Server) clearRuntimeLocked() {
	server.started = false
	if server.runtime != nil {
		server.runtime.accessClosed.Store(true)
	}
	server.runtime = nil
	server.host = nil
	server.cmodHost = nil
	server.discovery = nil
	server.control = nil
	server.cleanups = nil
}
