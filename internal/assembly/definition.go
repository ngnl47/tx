// Package assembly 保存声明式装配的定义与项目清单。工厂和导出方法只由装配内核调用。
package assembly

import (
	"context"
	"fmt"
	"go/token"
	"reflect"
	"slices"
	"strings"

	"github.com/ngnl47/tx/lifecycle"
)

// Context 将启动操作的取消范围与模组后台任务分开。
type Context interface {
	context.Context
	Tasks() lifecycle.Tasks
}

// Module 由工厂按实例构造，启动前不占用外部资源。
type Module interface{ Start(Context) error }

// Requirement 由名称或模组自己的强类型配置实现。
type Requirement interface{ CModName() string }

// Unit 以名称标记无参数声明。
type Unit string

func (u Unit) CModName() string { return string(u) }

// 禁用与配置错误要能区分，不能用 nil 同时表示这两种情况。
type omitted struct{}

func (omitted) CModName() string { return "" }

// When 保留显式禁用标记，供实例解析时跳过。
func When(enabled bool, r Requirement) Requirement {
	if !enabled {
		return omitted{}
	}
	return r
}

// Spec 分开声明直接依赖和不授予使用权的相对顺序。
type Spec struct {
	Name          string
	Requires      []Requirement
	Before, After []string
}

// Registration 只有定义信息，不保存已构造的所有者。
type Registration struct {
	spec    Spec
	options reflect.Type
	owner   reflect.Type
	create  func(Requirement) (Module, error)
	exports []ExportSpec[Module]
}

// ExportSpec 保留方法接收者类型，避免不同模组的声明可相互转换。
type ExportSpec[M Module] struct {
	name string
	typ  reflect.Type
	get  func(M) any
}

// Export 只记录方法及其静态返回类型，预检不调用方法。
func Export[M Module, T any](name string, get func(M) T) ExportSpec[M] {
	e := ExportSpec[M]{name: name, typ: reflect.TypeFor[T]()}
	if get != nil {
		e.get = func(m M) any { return get(m) }
	}
	return e
}

// Define 仅在收进异构清单时擦除类型。切片由定义持有，配置里的引用按只读约定借用。
func Define[O Requirement, M Module](spec Spec, factory func(O) (M, error), exports ...ExportSpec[M]) Registration {
	spec.Requires = slices.Clone(spec.Requires)
	spec.Before = slices.Clone(spec.Before)
	spec.After = slices.Clone(spec.After)
	r := Registration{spec: spec, options: reflect.TypeFor[O](), owner: reflect.TypeFor[M]()}
	if factory != nil {
		r.create = func(req Requirement) (Module, error) {
			opts, ok := req.(O)
			if !ok || isNil(opts) {
				return nil, fmt.Errorf("cmod %q: 参数类型应为非空 %v，收到 %T", spec.Name, reflect.TypeFor[O](), req)
			}
			if name := opts.CModName(); name != spec.Name {
				return nil, fmt.Errorf("cmod %q: 参数属于 %q", spec.Name, name)
			}
			instance, err := factory(opts)
			if err != nil {
				return nil, fmt.Errorf("cmod %q: 构造失败: %w", spec.Name, err)
			}
			if isNil(instance) {
				return nil, fmt.Errorf("cmod %q: 工厂返回空实例", spec.Name)
			}
			return instance, nil
		}
	}
	for _, e := range exports {
		view := ExportSpec[Module]{name: e.name, typ: e.typ}
		if e.get != nil {
			view.get = func(m Module) any { return e.get(m.(M)) }
		}
		r.exports = append(r.exports, view)
	}
	return r
}

func isNil(v any) bool {
	switch rv := reflect.ValueOf(v); rv.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return rv.IsNil()
	}
	return false
}

// Catalog 按模组名索引不可变定义。各实例运行时资源由服务选择后单独构造。
type Catalog map[string]Registration

// NewCatalog 只预检清单本身。依赖、配置和能力匹配要等所属实例选中后再解析。
func NewCatalog(definitions []Registration) (Catalog, error) {
	if len(definitions) == 0 {
		return nil, nil
	}
	catalog := make(Catalog, len(definitions))
	for i, r := range definitions {
		name := r.spec.Name
		if name == "" || strings.TrimSpace(name) != name || strings.Contains(name, "/") || name == "@service" {
			return nil, fmt.Errorf("cmod: CMods[%d] 的模组名称 %q 无效", i, name)
		}
		if _, dup := catalog[name]; dup {
			return nil, fmt.Errorf("cmod: 重复登记模组 %q", name)
		}
		if r.create == nil {
			return nil, fmt.Errorf("cmod %q: 缺少工厂", name)
		}
		if r.options.Kind() == reflect.Interface {
			return nil, fmt.Errorf("cmod %q: 工厂参数必须是具体类型", name)
		}
		if r.owner.Kind() != reflect.Pointer || r.owner.Elem().Kind() != reflect.Struct {
			return nil, fmt.Errorf("cmod %q: 工厂必须返回模组结构体指针", name)
		}
		seen := make(map[string]bool, len(r.exports))
		for _, e := range r.exports {
			if e.get == nil || !token.IsIdentifier(e.name) || !token.IsExported(e.name) {
				return nil, fmt.Errorf("cmod %q: 无效的能力导出 %q", name, e.name)
			}
			if seen[e.name] {
				return nil, fmt.Errorf("cmod %q: 重复导出 %q", name, e.name)
			}
			seen[e.name] = true
		}
		catalog[name] = r
	}
	return catalog, nil
}
