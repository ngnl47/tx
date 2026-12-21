package framework

import (
	"sync/atomic"

	"github.com/ngnl47/tx/lifecycle"
)

type servicePhase struct {
	status atomic.Pointer[lifecycle.ServiceStatus]
}

func (p *servicePhase) snapshot() lifecycle.ServiceStatus {
	if status := p.status.Load(); status != nil {
		return *status
	}
	return lifecycle.ServiceStatus{State: lifecycle.ServiceCreated}
}

func (p *servicePhase) set(state lifecycle.ServiceState, err error) {
	for {
		previous := p.status.Load()
		next := lifecycle.ServiceStatus{State: state, Failure: err}
		if err == nil && previous != nil {
			next.Failure = previous.Failure
		}
		if p.status.CompareAndSwap(previous, &next) {
			return
		}
	}
}

// ServiceStatus 返回选中服务的生命周期快照；停止后仍可检查阶段及失败原因。
func (server *Server) ServiceStatus(name string) (lifecycle.ServiceStatus, bool) {
	server.mu.Lock()
	defer server.mu.Unlock()
	phase, ok := server.servicePhases[name]
	if !ok {
		return lifecycle.ServiceStatus{}, false
	}
	status := phase.snapshot()
	// 本地准入可供 OpenInput 使用。对外报告 Running 须等整批成员公布。
	if server.starting && status.State == lifecycle.ServiceRunning {
		status.State = lifecycle.ServiceStarting
	}
	return status, true
}
