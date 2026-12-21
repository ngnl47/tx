package assembly

import (
	"fmt"
	"iter"
	"reflect"
	"slices"
	"strings"
)

// ServiceSpec 是一个选中服务的图根。Defaults 仅提供配置，不选择模组。
type ServiceSpec struct {
	Name               string
	Requires, Defaults []Requirement
}

// Plan 为一次服务实例装配保存解析结果。定义可在实例间共享，选择和授权按实例冻结。
type Plan struct {
	service string
	direct  dependencies
	order   []*modulePlan
}

// ServiceName 返回这份装配计划所属的服务名。
func (p *Plan) ServiceName() string { return p.service }

// Direct 只读遍历服务的直接依赖，字段匹配与运行时 Provider 从这里取得同一份授权。
func (p *Plan) Direct() iter.Seq[string] { return slices.Values(p.direct) }

// ModuleName 按计划顺序定位模组，供宿主关联物理所有者与声明名。
func (p *Plan) ModuleName(i int) string { return p.order[i].def.spec.Name }

// RequiresTogether 判断是否有一个使用者直接取得两项能力，不能跨服务或模组拼接授权。
func (p *Plan) RequiresTogether(a, b string) bool {
	if p.direct.has(a) && p.direct.has(b) {
		return true
	}
	for _, m := range p.order {
		if m.direct.has(a) && m.direct.has(b) {
			return true
		}
	}
	return false
}

// Allows 只在装配时核对服务的直接声明。模组取得的权限以其自己的 direct 为准。
func (p *Plan) Allows(name string) bool { return p.direct.has(name) }

type dependencies []string

func (d dependencies) has(name string) bool { return slices.Contains(d, name) }

type modulePlan struct {
	def           Registration
	path          string
	direct        dependencies
	before, after []string
	options       argument
}

type argument struct {
	value  Requirement
	source string
	level  string
}

// resolver 的索引和排序边仅用于预检，运行期无需保留第二份依赖图。
type resolver struct {
	catalog    Catalog
	active     map[string]*modulePlan
	discovered []*modulePlan
	previous   map[string][]constraint
}

type constraint struct {
	name   string
	origin string
}

// Default 为框架缺省实现声明自身所需的模组。显式选用另一实现时不展开这些依赖。
// 只允许按名称引用，不能通过缺省实现反向改写其他模组的参数。
type Default struct {
	Requirement
	Requires []Unit
}

// Resolve 只解析当前实例。所有依赖、顺序和参数核对完成之前不调用工厂或导出方法。
func (c Catalog) Resolve(spec ServiceSpec, frameworkDefaults []Requirement) (*Plan, error) {
	if strings.TrimSpace(spec.Name) == "" {
		return nil, fmt.Errorf("service: 缺少服务名称")
	}
	r := resolver{catalog: c, active: make(map[string]*modulePlan), previous: make(map[string][]constraint)}
	direct, err := r.visit("", spec.Name, spec.Requires)
	if err != nil {
		return nil, err
	}
	defaults := make(map[string][]argument)
	if err := r.defaults(defaults, spec.Name, "Defaults", spec.Defaults); err != nil {
		return nil, err
	}
	if err := r.defaults(defaults, spec.Name, "FrameworkDefaults", frameworkDefaults); err != nil {
		return nil, err
	}
	// 所有显式依赖都已收齐。缺省实现可能继续启用基础模组，按首次发现顺序处理新增项。
	for i := 0; i < len(r.discovered); i++ {
		m := r.discovered[i]
		for _, arg := range defaults[m.def.spec.Name] {
			if err := m.offer(arg.level, arg.source, arg.value); err != nil {
				return nil, err
			}
		}
		if d, ok := m.options.value.(Default); ok {
			m.options.value = d.Requirement
			reqs := make([]Requirement, len(d.Requires))
			for i, name := range d.Requires {
				reqs[i] = name
			}
			deps, err := r.visit(m.def.spec.Name, m.path, reqs)
			if err != nil {
				return nil, err
			}
			m.direct = append(m.direct, deps...)
		}
	}
	order, err := r.sort()
	if err != nil {
		return nil, err
	}
	for _, m := range order {
		if m.options.value == nil {
			if m.def.options != reflect.TypeFor[Unit]() {
				return nil, fmt.Errorf("%s 缺少参数 %v", m.path, m.def.options)
			}
			m.options.value = Unit(m.def.spec.Name)
		}
		if got := reflect.TypeOf(m.options.value); got != m.def.options {
			return nil, fmt.Errorf("%s 为 %q 提供的参数类型是 %v，预期 %v", m.options.source, m.def.spec.Name, got, m.def.options)
		}
	}
	return &Plan{service: spec.Name, direct: direct, order: order}, nil
}

// 只沿 Requires 展开。再次到达同一模组时仍收集这条边的参数，但不重复展开子图。
func (r *resolver) visit(owner, path string, reqs []Requirement) (dependencies, error) {
	var direct dependencies
	seen := make(map[string]int)
	for i, req := range reqs {
		if _, off := req.(omitted); off {
			continue
		}
		source := fmt.Sprintf("%s.Requires[%d]", path, i)
		if isNil(req) {
			return nil, fmt.Errorf("%s 为空", source)
		}
		name := req.CModName()
		def, ok := r.catalog[name]
		if !ok {
			return nil, fmt.Errorf("%s 引用未登记模组 %q", source, name)
		}
		if prev, dup := seen[name]; dup {
			return nil, fmt.Errorf("重复依赖 %q，来源 %s.Requires[%d] 和 %s", name, path, prev, source)
		}
		seen[name] = i
		direct = append(direct, name)
		if owner != "" {
			r.previous[owner] = append(r.previous[owner], constraint{name, fmt.Sprintf("%s.Requires[%d]", owner, i)})
		}

		m, exists := r.active[name]
		if !exists {
			m = &modulePlan{def: def, path: source + " → " + name}
			r.active[name] = m
			r.discovered = append(r.discovered, m)
		}
		if _, bare := req.(Unit); !bare {
			if err := m.offer("Options", source, req); err != nil {
				return nil, err
			}
		}
		if !exists {
			deps, err := r.visit(name, m.path, def.spec.Requires)
			if err != nil {
				return nil, err
			}
			m.direct = deps
		}
	}
	return direct, nil
}

// 来源按显式参数、实例默认、框架缺省的顺序收集。只要求生效层有唯一来源。
func (m *modulePlan) offer(level, source string, value Requirement) error {
	if m.options.value == nil {
		m.options = argument{value: value, source: source, level: level}
	} else if m.options.level == level {
		return fmt.Errorf("模组 %q 参数来源冲突，来自 %s 和 %s", m.def.spec.Name, m.options.source, source)
	}
	return nil
}

func (r *resolver) defaults(dst map[string][]argument, service, level string, opts []Requirement) error {
	for i, opt := range opts {
		if _, off := opt.(omitted); off {
			continue
		}
		source := fmt.Sprintf("%s.%s[%d]", service, level, i)
		if isNil(opt) {
			return fmt.Errorf("%s 为空", source)
		}
		name := opt.CModName()
		if _, ok := r.catalog[name]; !ok {
			return fmt.Errorf("%s 引用未登记模组 %q", source, name)
		}
		dst[name] = append(dst[name], argument{value: opt, source: source, level: level})
	}
	return nil
}

// 顺序边不进入 direct。Before 在先决关系中反向存放，诊断仍指向原声明。
func (r *resolver) constrain(m *modulePlan, field string, names []string) error {
	for i, other := range names {
		if _, ok := r.catalog[other]; !ok {
			return fmt.Errorf("%s.%s[%d] 引用未登记模组 %q", m.path, field, i, other)
		}
		if r.active[other] == nil {
			continue
		}
		current, prior := m.def.spec.Name, other
		origin := fmt.Sprintf("%s.%s[%d]", current, field, i)
		if field == "Before" {
			m.before = append(m.before, other)
			current, prior = other, current
		} else {
			m.after = append(m.after, other)
		}
		r.previous[current] = append(r.previous[current], constraint{prior, origin})
	}
	return nil
}

func (r *resolver) sort() ([]*modulePlan, error) {
	for _, m := range r.discovered {
		if err := r.constrain(m, "After", m.def.spec.After); err != nil {
			return nil, err
		}
		if err := r.constrain(m, "Before", m.def.spec.Before); err != nil {
			return nil, err
		}
	}

	names := make([]string, 0, len(r.discovered))
	for _, m := range r.discovered {
		names = append(names, m.def.spec.Name)
	}
	sorted, err := orderNames(names, r.previous, func(name string) string { return r.active[name].path })
	if err != nil {
		return nil, err
	}
	order := make([]*modulePlan, 0, len(sorted))
	for _, name := range sorted {
		order = append(order, r.active[name])
	}
	return order, nil
}

func orderNames(names []string, previous map[string][]constraint, path func(string) string) ([]string, error) {
	// 按首次声明顺序访问，先决项先入列。栈只记录当前路径，环外的分支不会进入环诊断。
	var order []string
	var stack []constraint
	visiting := make(map[string]int)
	done := make(map[string]bool)
	var walk func(constraint) error
	walk = func(edge constraint) error {
		name := edge.name
		if done[name] {
			return nil
		}
		if start, ok := visiting[name]; ok {
			var cycle strings.Builder
			cycle.WriteString(name)
			for _, step := range append(stack[start+1:], edge) {
				fmt.Fprintf(&cycle, " ←[%s] %s", step.origin, step.name)
			}
			return fmt.Errorf("%s 存在依赖环 %s", path(name), cycle.String())
		}
		visiting[name] = len(stack)
		stack = append(stack, edge)
		for _, prev := range previous[name] {
			if err := walk(prev); err != nil {
				return err
			}
		}
		stack = stack[:len(stack)-1]
		delete(visiting, name)
		done[name] = true
		order = append(order, name)
		return nil
	}
	for _, name := range names {
		if err := walk(constraint{name: name}); err != nil {
			return nil, err
		}
	}
	return order, nil
}
