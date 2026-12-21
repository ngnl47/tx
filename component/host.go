package component

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/ngnl47/tx/lifecycle"
)

// ErrHostStopped 表示组件宿主已经停止，不能再次启动。
var ErrHostStopped = errors.New("component: host is stopped")

// ErrStopDeferred 表示工作或资源关闭尚未完成，依赖必须保留并允许重试。
var ErrStopDeferred = errors.New("component: stop deferred")

// Registration 将宿主内唯一的登记名与实际资源所有者分开。
type Registration struct {
	ID    ID
	Owner Starter
}

// Host 按登记顺序管理生命周期。装配方先登记依赖，再登记借用它的所有者。
type Host struct {
	root            *lifecycle.WaitGroupContext
	ownRoot         bool
	ordered         []Registration
	rollbackTimeout time.Duration

	// transition 串行化生命周期转换及其进度记录。
	transition chan struct{}
	started    []startedComponent
	state      hostState
	drained    int
	stopErr    error
	startErr   error
}

type hostState uint8

const (
	hostStateNew hostState = iota
	hostStateStarted
	hostStateStopping
	hostStateStopped
)

type startedComponent struct {
	entry Registration
	tasks *lifecycle.ChildWaitGroupContext
}

// NewHost 固定登记顺序。root 为 nil 时由宿主管理根生命周期。
// rollbackTimeout 仅限制启动失败后的清理时间。
func NewHost(root *lifecycle.WaitGroupContext, ordered []Registration, rollbackTimeout time.Duration) *Host {
	ownRoot := root == nil
	if ownRoot {
		root = lifecycle.NewWaitGroupContext(context.Background())
	}
	return &Host{
		root:            root,
		ownRoot:         ownRoot,
		ordered:         slices.Clone(ordered),
		rollbackTimeout: rollbackTimeout,
		transition:      make(chan struct{}, 1),
	}
}

// Start 先统一预检，再逐项启动。取消在同步回调之间生效，不中断正在执行的回调。
func (host *Host) Start(ctx context.Context) error {
	if host == nil {
		return errors.New("component: host is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// 已经取消的请求未进入启动阶段，不消耗本宿主的启动机会。
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if err := host.enter(ctx); err != nil {
		return err
	}
	defer host.leave()
	if host.startErr != nil {
		return host.startErr
	}
	switch host.state {
	case hostStateStarted:
		return nil
	case hostStateStopping, hostStateStopped:
		return ErrHostStopped
	}

	if err := host.start(ctx); err != nil {
		// 启动可能已经超时。清理从此刻取得独立预算，后续 Stop 可续等未退出的任务。
		rollback, cancel := context.WithTimeout(context.WithoutCancel(ctx), host.rollbackTimeout)
		defer cancel()
		host.startErr = errors.Join(err, host.stop(rollback, "rollback"))
		return host.startErr
	}
	host.state = hostStateStarted
	return nil
}

func (host *Host) start(ctx context.Context) error {
	seen := make(map[ID]struct{}, len(host.ordered))
	for _, entry := range host.ordered {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if err := validateID(entry.ID); err != nil {
			return err
		}
		if isNil(entry.Owner) {
			return fmt.Errorf("component: owner %q is nil", entry.ID)
		}
		if _, exists := seen[entry.ID]; exists {
			return fmt.Errorf("component: duplicate owner %q", entry.ID)
		}
		seen[entry.ID] = struct{}{}
		if validator, ok := entry.Owner.(Validator); ok {
			if err := validator.Validate(); err != nil {
				return fmt.Errorf("component: validate %q: %w", entry.ID, err)
			}
		}
	}

	for _, entry := range host.ordered {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		tasks := lifecycle.NewChildWaitGroupContext(host.root)
		// Start 失败也可能已经取得资源，进入回调前就纳入逆序回滚。
		host.started = append(host.started, startedComponent{entry: entry, tasks: tasks})
		if err := entry.Owner.Start(runtimeContext{root: host.root, tasks: tasks}); err != nil {
			return fmt.Errorf("component: start %q: %w", entry.ID, err)
		}
	}
	return context.Cause(ctx)
}

// Drain 逆序冲刷组件，失败即停止；重试从失败组件继续，不重复已成功的组件。
func (host *Host) Drain(ctx context.Context) error {
	if host == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := host.enter(ctx); err != nil {
		return err
	}
	defer host.leave()
	// 只有完整启动且尚未开始释放的所有者才能执行 Drain。
	if host.state != hostStateStarted {
		return nil
	}
	for host.drained < len(host.started) {
		if err := ctx.Err(); err != nil {
			return err
		}
		index := len(host.started) - 1 - host.drained
		current := host.started[index]
		if drainer, ok := current.entry.Owner.(Drainer); ok {
			if err := drainer.Drain(ctx); err != nil {
				return fmt.Errorf("component: drain %q: %w", current.entry.ID, err)
			}
		}
		host.drained++
	}
	return nil
}

// Stop 逆序取消组件任务并释放资源。未退出时保留失败组件及其依赖，后续调用可重试。
func (host *Host) Stop(ctx context.Context) error {
	if host == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := host.enter(ctx); err != nil {
		return errors.Join(ErrStopDeferred, err)
	}
	defer host.leave()
	if host.state == hostStateStopped {
		return host.stopErr
	}
	return host.stop(ctx, "stop")
}

func (host *Host) stop(ctx context.Context, operation string) error {
	host.state = hostStateStopping
	for len(host.started) > 0 {
		if err := ctx.Err(); err != nil {
			return errors.Join(ErrStopDeferred, host.stopErr, err)
		}
		index := len(host.started) - 1
		err := stopComponent(ctx, host.started[index], operation)
		if errors.Is(err, ErrStopDeferred) {
			return errors.Join(host.stopErr, err)
		}
		host.stopErr = errors.Join(host.stopErr, err)
		host.started = host.started[:index]
	}
	if host.ownRoot {
		if err := host.root.CancelAndWait(ctx); err != nil {
			return errors.Join(ErrStopDeferred, host.stopErr, err)
		}
	}
	host.state = hostStateStopped
	return host.stopErr
}

func (host *Host) enter(ctx context.Context) error {
	select {
	case host.transition <- struct{}{}:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (host *Host) leave() { <-host.transition }

func stopComponent(ctx context.Context, current startedComponent, operation string) error {
	if err := current.tasks.CancelAndWait(ctx); err != nil {
		return errors.Join(ErrStopDeferred, fmt.Errorf("component: wait for %q tasks: %w", current.entry.ID, err))
	}
	stopper, ok := current.entry.Owner.(Stopper)
	if !ok {
		return nil
	}
	if err := stopper.Stop(ctx); err != nil {
		return fmt.Errorf("component: %s %q: %w", operation, current.entry.ID, err)
	}
	return nil
}

func isNil(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return reflected.IsNil()
	default:
		return false
	}
}
