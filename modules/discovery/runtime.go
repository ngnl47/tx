package discovery

import (
	"context"
	"errors"
	"sync"
	"time"

	txetcd "github.com/ngnl47/tx/etcd"
	txlog "github.com/ngnl47/tx/log"
)

const runtimeWatchRetryDelay = time.Second

// Runtime 管理当前进程的服务实例租约和成员目录。
type Runtime struct {
	registry     runtimeRegistry
	registration runtimeRegistration
	directory    *ServiceDirectory
	identity     RuntimeIdentity
	instance     Instance

	// Watch 就绪通知与最终错误分别同步。
	watchMu      sync.Mutex
	watchReady   bool
	watchErrors  uint64
	watchChanged chan struct{}

	done     chan struct{}
	doneOnce sync.Once

	errMu sync.Mutex
	err   error

	closeMu  sync.Mutex
	closed   bool
	closeErr error
}

type runtimeRegistry interface {
	Watch(context.Context, *ServiceDirectory) error
	Close() error
}

type runtimeRegistration interface {
	SetStatus(context.Context, Status) error
	Close(context.Context) error
	Done() <-chan struct{}
	Err() error
	Identity() RuntimeIdentity
	Instance() Instance
}

// NewRuntime 创建并持有 etcd 客户端，注册运行身份并创建只读缓存目录。
func NewRuntime(ctx context.Context, config EtcdConfig, appID string, descriptor Instance) (*Runtime, error) {
	registry, err := NewEtcdRegistry(ctx, config)
	if err != nil {
		return nil, err
	}
	return newRuntimeWithRegistry(ctx, registry, appID, descriptor)
}

// NewRuntimeWithClient 借用已有客户端；关闭运行时只撤销本实例租约，不关闭客户端。
func NewRuntimeWithClient(ctx context.Context, client *txetcd.Client, config EtcdConfig, appID string, descriptor Instance) (*Runtime, error) {
	registry, err := NewEtcdRegistryWithClient(client, config)
	if err != nil {
		return nil, err
	}
	return newRuntimeWithRegistry(ctx, registry, appID, descriptor)
}

func newRuntimeWithRegistry(ctx context.Context, registry *EtcdRegistry, appID string, descriptor Instance) (*Runtime, error) {
	registration, err := registry.Register(ctx, appID, descriptor)
	if err != nil {
		return nil, errors.Join(err, registry.Close())
	}
	runtime, err := newRuntime(registry, registration)
	if err != nil {
		return nil, errors.Join(err, registration.Close(context.WithoutCancel(ctx)), registry.Close())
	}
	return runtime, nil
}

func newRuntime(registry runtimeRegistry, registration runtimeRegistration) (*Runtime, error) {
	directory := NewServiceDirectory()
	runtime := &Runtime{
		registry:     registry,
		registration: registration,
		directory:    directory,
		identity:     registration.Identity(),
		instance:     registration.Instance(),
		watchChanged: make(chan struct{}),
		done:         make(chan struct{}),
	}
	go runtime.waitRegistration()
	return runtime, nil
}

// Identity 返回当前进程不可变的运行身份快照。
func (runtime *Runtime) Identity() RuntimeIdentity {
	if runtime == nil {
		return RuntimeIdentity{}
	}
	return runtime.identity
}

// Instance 返回使用最终 InstanceID 冻结的实例描述副本。
func (runtime *Runtime) Instance() Instance {
	if runtime == nil {
		return Instance{}
	}
	return cloneInstance(runtime.instance)
}

// Done 在运行身份正常关闭或意外丢失时关闭。
func (runtime *Runtime) Done() <-chan struct{} {
	if runtime == nil {
		return nil
	}
	return runtime.done
}

// Err 返回运行身份的最终结束原因；运行期间返回 nil。
func (runtime *Runtime) Err() error {
	if runtime == nil {
		return nil
	}
	runtime.errMu.Lock()
	defer runtime.errMu.Unlock()
	return runtime.err
}

// Directory 返回由 Watch 维护的共享服务目录。
func (runtime *Runtime) Directory() *ServiceDirectory {
	if runtime == nil {
		return nil
	}
	return runtime.directory
}

// Watch 持续维护成员目录。Watch 中断会废弃当前快照并重建。
func (runtime *Runtime) Watch(ctx context.Context) error {
	if runtime == nil || runtime.registry == nil || runtime.directory == nil {
		return errors.New("discovery runtime: dependencies are not configured")
	}
	for {
		runtime.watchOnce(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		timer := time.NewTimer(runtimeWatchRetryDelay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (runtime *Runtime) watchOnce(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// 每轮独立发布入口，失效与发布共用锁，拒绝旧轮次的迟到快照。
	active := true
	services := NewServiceDirectory()
	services.publish = func(values []Instance, revision int64) error {
		runtime.watchMu.Lock()
		if !active || ctx.Err() != nil {
			runtime.watchMu.Unlock()
			return context.Canceled
		}
		if err := runtime.directory.replaceAt(values, revision); err != nil {
			runtime.watchMu.Unlock()
			return err
		}
		recovered := !runtime.watchReady && runtime.watchErrors > 0
		if !runtime.watchReady {
			runtime.watchReady = true
			close(runtime.watchChanged)
			runtime.watchChanged = make(chan struct{})
		}
		runtime.watchMu.Unlock()
		if recovered {
			txlog.InfoContext(ctx, "service discovery watch recovered", "members", len(values))
		}
		return nil
	}
	err := runtime.registry.Watch(ctx, services)
	runtime.watchMu.Lock()
	active = false
	interrupted := ctx.Err() == nil
	if interrupted {
		runtime.watchErrors++
	}
	runtime.watchReady = false
	runtime.directory.Invalidate()
	close(runtime.watchChanged)
	runtime.watchChanged = make(chan struct{})
	runtime.watchMu.Unlock()
	if interrupted {
		txlog.WarnContext(ctx, "service discovery watch interrupted; rebuilding snapshot", "err", err)
	}
	return err
}

// WatchSnapshot 返回当前目录是否有效及累计异常轮次。首次同步后仍可能再次失效。
func (runtime *Runtime) WatchSnapshot() (ready bool, failures uint64) {
	runtime.watchMu.Lock()
	defer runtime.watchMu.Unlock()
	return runtime.watchReady, runtime.watchErrors
}

// WaitReady 等待当前有效 Watch 轮次的成员快照就绪。
func (runtime *Runtime) WaitReady(ctx context.Context) error {
	if runtime == nil || runtime.directory == nil {
		return errors.New("discovery runtime: dependencies are not configured")
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		runtime.watchMu.Lock()
		ready, changed := runtime.watchReady, runtime.watchChanged
		runtime.watchMu.Unlock()
		if ready {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

// MarkRunning 表示进程已经完成能力启动，可以接受普通服务路由。
func (runtime *Runtime) MarkRunning(ctx context.Context) error {
	return runtime.setStatus(ctx, StatusRunning)
}

// MarkDraining 从普通服务路由中摘除实例，精确路由仍可在排水窗口内找到它。
func (runtime *Runtime) MarkDraining(ctx context.Context) error {
	return runtime.setStatus(ctx, StatusDraining)
}

// MarkStopping 表示实例已经结束排水并进入最终关闭阶段。
func (runtime *Runtime) MarkStopping(ctx context.Context) error {
	return runtime.setStatus(ctx, StatusStopping)
}

func (runtime *Runtime) setStatus(ctx context.Context, status Status) error {
	if runtime == nil || runtime.registration == nil {
		return nil
	}
	return runtime.registration.SetStatus(ctx, status)
}

// Close 确认实例租约撤销后才关闭自建客户端。撤销失败保留重试能力，借用客户端始终由调用方关闭。
func (runtime *Runtime) Close(ctx context.Context) error {
	if runtime == nil {
		return nil
	}
	runtime.closeMu.Lock()
	defer runtime.closeMu.Unlock()
	if runtime.closed {
		return runtime.closeErr
	}
	if runtime.registration != nil {
		err := runtime.registration.Close(ctx)
		runtime.finishRegistration()
		if err != nil {
			return err
		}
	} else {
		runtime.finish(ErrRuntimeClosed)
	}
	runtime.closed = true
	if runtime.registry != nil {
		runtime.closeErr = runtime.registry.Close()
	}
	return runtime.closeErr
}

func (runtime *Runtime) waitRegistration() {
	<-runtime.registration.Done()
	runtime.finishRegistration()
}

func (runtime *Runtime) finishRegistration() {
	err := runtime.registration.Err()
	if errors.Is(err, ErrRegistrationDone) {
		runtime.finish(ErrRuntimeClosed)
		return
	}
	runtime.finish(errors.Join(ErrRuntimeIdentityLost, err))
}

func (runtime *Runtime) finish(err error) {
	runtime.doneOnce.Do(func() {
		runtime.errMu.Lock()
		runtime.err = err
		runtime.errMu.Unlock()
		close(runtime.done)
	})
}
