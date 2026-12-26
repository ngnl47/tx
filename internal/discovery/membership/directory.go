package membership

import (
	"context"
	"errors"
	"fmt"
)

// 受管句柄只持有本实例的端点声明和开放回调。租约和更新均交给 Discovery。
type managed struct {
	source    MemberSource
	update    func(context.Context, string, string) error
	member    Member
	ready     func()
	published bool
}

// MemberSource 由宿主交付同一份发现快照。借用者不能换表、撤销登记或关闭发现客户端。
type MemberSource interface {
	Changes() <-chan struct{}
	Members(kind string) ([]*Member, error)
	UnaryTargets(kind string) ([]string, error)
	EntityTargets(ctx context.Context, service, owner string) ([]*Member, error)
}

// AcceptsFanout 统一单向及确认扇出的工作资格，不限制已知实例的定向访问。
func AcceptsFanout(state string) bool {
	return state == Work.String() || state == Busy.String()
}

// UnaryTargets 为确认扇出选取仍可接纳新命令的实例。独立宿主的命令地址由调用方
// 单独提供，登记中只有通信角色和工作状态，沿用本机 Watch 的成员名单。
func (r *Handle) UnaryTargets(ctx context.Context, kind string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	if r.Shared() {
		return r.directory.source.UnaryTargets(kind)
	}
	members, err := r.Services(ctx, kind)
	if err != nil {
		return nil, err
	}
	var targets []string
	for _, m := range members {
		if m.Kind == kind && AcceptsFanout(m.State) {
			targets = append(targets, m.ID)
		}
	}
	return targets, nil
}

// Managed 借用宿主的有效目录。只有受管实例可以取得所属登记的状态更新能力。
func Managed(source MemberSource, update func(context.Context, string, string) error) *Handle {
	ctx, cancel := context.WithCancel(context.Background())
	return &Handle{ctx: ctx, cancel: cancel, directory: &managed{source: source, update: update}}
}

// Shared 表示由 Discovery 统一提交和撤销，单个通信入口没有注销权。
func (r *Handle) Shared() bool { return r.directory != nil }

// Prepare 只登记本地已监听的端点。宿主整批公布成功后才允许开放业务。
func (r *Handle) Prepare(member Member, ready func()) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.ctx.Err(); err != nil {
		return err
	}
	if !r.Shared() || member.ID == "" || (member.Kind != "node" && member.Kind != "gate") {
		return errors.New("registry: 联合登记需要发现目录及有效的通信成员")
	}
	d := r.directory
	if d.member.ID != "" || d.published {
		return fmt.Errorf("registry: 实例 %q 重复准备通信成员", member.ID)
	}
	d.member, d.ready = member, ready
	return nil
}

// Prepared 返回本实例交给宿主公布的通信能力。无接收端点时返回零值。
func (r *Handle) Prepared() Member {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.directory.member
}

// Adopt 只在同批登记已提交、目录已认领后开放接收。纯出站实例无接收回调。
func (r *Handle) Adopt() {
	r.mu.Lock()
	d := r.directory
	d.published = true
	ready := d.ready
	d.ready = nil
	r.mu.Unlock()
	if ready != nil {
		ready()
	}
}

func (r *Handle) updateState(ctx context.Context, m *Member) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if err := r.ctx.Err(); err != nil {
		return err
	}
	d := r.directory
	if !d.published || m.ID == "" || m.ID != d.member.ID || d.update == nil {
		return fmt.Errorf("discovery: 实例 %q 未联合公布或无权更新", m.ID)
	}
	op, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(r.ctx, cancel)
	defer stop()
	return d.update(op, m.ID, m.State)
}
