package framework

import (
	"context"
	"sync"

	"github.com/dobyte/due/v2"
	duecomponent "github.com/dobyte/due/v2/component"
	txlog "github.com/ngnl47/tx/log"
)

// shutdownGroup 把进程排水、服务写回和共享资源关闭作为一个有序 due Component。
// Container 超时只结束其等待；Destroy 仍等原 Close，不另开排水或提前释放依赖。
type shutdownGroup struct {
	duecomponent.Base
	finish func() error

	closeOnce sync.Once
	done      chan struct{}
	err       error
}

func (group *shutdownGroup) Name() string { return "tx-process" }
func (group *shutdownGroup) Close() {
	group.closeOnce.Do(func() {
		defer close(group.done)
		group.err = group.finish()
	})
}
func (group *shutdownGroup) Destroy() { <-group.done }

// closeWithContainer 只登记进程整体，内部按依赖顺序收尾各服务与共享资源。
// 与 Stop 复用同一轮所有权和总期限；Container 超时仍等原调用，不重复排水。
func (server *Server) closeWithContainer() (err error) {
	defer func() {
		if err != nil {
			txlog.Error("服务关闭失败，进程必须非零退出", "app", server.config.AppID, "error", err)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), effectiveDrainTimeout(server.config.Runtime.Lifecycle.DrainTimeout))
	defer cancel()
	// 加入已开始的 Stop 时也等其实际返回；下方工作仍使用原总期限。
	return server.stopWith(context.WithoutCancel(ctx), func() error {
		group := &shutdownGroup{finish: func() error { return server.shutdown(ctx, true) }, done: make(chan struct{})}
		container := due.NewContainer()
		container.Add(group)
		container.Serve(true)
		<-group.done
		return group.err
	})
}
