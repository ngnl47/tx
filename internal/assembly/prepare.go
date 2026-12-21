package assembly

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/ngnl47/tx/component"
	"github.com/ngnl47/tx/lifecycle"
)

// Service 是实例内最后接收借用能力的业务对象。
type Service interface{ Init(context.Context) error }

// Instance 将已解析的计划与预先创建的业务对象配对。
type Instance struct {
	Plan    *Plan
	Service Service
}

// Batch 跟踪一次启动内的实例身份，声明和工厂可共享，可变所有者不能复用。
type Batch struct {
	claimed map[any]string
	next    int
}

// Prepared 将模组登记和业务实例的初始化分开，服务的准入和回滚由服务宿主负责。
type Prepared struct {
	Modules []*Entry
	service Service
	bindings
}

func (p *Prepared) Init(ctx context.Context) error {
	p.inject()
	return p.service.Init(ctx)
}

// Claim 检查同一批次中可变所有者的身份，包括由模组参数携带的组件。
func (b *Batch) Claim(owner any, path string) error {
	if b.claimed == nil {
		b.claimed = make(map[any]string)
	}
	t := reflect.TypeOf(owner)
	if isNil(owner) || t.Kind() != reflect.Pointer || t.Elem().Kind() != reflect.Struct {
		return fmt.Errorf("%s 需要非空结构体指针", path)
	}
	// 零尺寸对象可能共址，没有可共享的实例字段。
	if t.Elem().Size() != 0 {
		if previous, dup := b.claimed[owner]; dup {
			return fmt.Errorf("%s 与 %s 复用同一实例", path, previous)
		}
		b.claimed[owner] = path
	}
	return nil
}

// Prepare 仅构造和检查，不取得资源。宿主在整批成功前不得启动任何登记项。
func (b *Batch) Prepare(ctx context.Context, instance Instance) (*Prepared, error) {
	i := b.next
	b.next++
	var prepared Prepared
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	plan := instance.Plan
	if plan == nil {
		return nil, fmt.Errorf("实例 %d 缺少装配计划", i)
	}
	root := fmt.Sprintf("%s[%d]", plan.service, i)
	if err := b.Claim(instance.Service, root); err != nil {
		return nil, err
	}

	providers := make(map[string][]*output)
	for _, m := range plan.order {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		name := m.def.spec.Name
		owner, err := m.def.create(m.options.value)
		if err != nil {
			path := root + strings.TrimPrefix(m.path, plan.service)
			// 首次启用路径与最终生效的参数可能来自不同声明。
			if src := m.options.source; src != "" && m.path != src+" → "+name {
				path += "（参数来自 " + root + strings.TrimPrefix(src, plan.service) + "）"
			}
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		id := root + "/" + name
		if err := b.Claim(owner, id); err != nil {
			return nil, err
		}
		e := &Entry{Name: name, owner: owner, startup: ctx}
		if err := e.bind(owner, false, id, slices.Values(m.direct), providers); err != nil {
			return nil, err
		}
		for _, spec := range m.def.exports {
			e.outputs = append(e.outputs, &output{spec: spec, provider: name, pkg: m.def.owner.Elem().PkgPath()})
		}
		providers[name] = e.outputs
		prepared.Modules = append(prepared.Modules, e)
	}
	service := instance.Service
	if err := prepared.bind(service, true, root, plan.Direct(), providers); err != nil {
		return nil, err
	}
	if v, ok := service.(component.Validator); ok {
		if err := v.Validate(); err != nil {
			return nil, fmt.Errorf("%s 预检失败: %w", root, err)
		}
	}
	prepared.service = service
	return &prepared, nil
}

// Entry 保留原始模组的可选生命周期，注入和导出由启动阶段统一协调。
type Entry struct {
	Name  string
	owner Module

	startup context.Context
	bindings
	outputs []*output
}

type startContext struct {
	context.Context
	tasks lifecycle.Tasks
}

func (c startContext) Tasks() lifecycle.Tasks { return c.tasks }

func (e *Entry) Validate() error {
	if v, ok := e.owner.(component.Validator); ok {
		return v.Validate()
	}
	return nil
}

// Module 供宿主识别可选阶段，禁止将所有者本身交付给借用方。
func (e *Entry) Module() Module { return e.owner }

func (e *bindings) inject() {
	for _, b := range *e {
		b.field.Set(b.source.value)
	}
	*e = nil
}

func (e *Entry) Start(c component.Context) error {
	ctx := e.startup
	e.startup = nil
	e.inject()
	m := e.Module()
	if err := m.Start(startContext{Context: ctx, tasks: c.Tasks()}); err != nil {
		return err
	}
	return e.Publish()
}

// Publish 在实际所有者启动后交付视图，共享物理资源也按实例分别交付。
func (e *Entry) Publish() error {
	e.startup = nil
	m := e.Module()
	for _, out := range e.outputs {
		if err := out.publish(m); err != nil {
			return err
		}
	}
	e.outputs = nil
	return nil
}

func (e *Entry) Drain(ctx context.Context) error {
	if d, ok := e.owner.(component.Drainer); ok {
		return d.Drain(ctx)
	}
	return nil
}

func (e *Entry) Stop(ctx context.Context) error {
	if s, ok := e.owner.(component.Stopper); ok {
		return s.Stop(ctx)
	}
	return nil
}
