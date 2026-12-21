package assembly

import (
	"context"
	"errors"
	"fmt"
	"go/token"
	"io"
	"iter"
	"reflect"
	"slices"

	"github.com/ngnl47/tx/component"
)

// output 属于单个提供者实例。多个使用者共享一次导出，不在定义或计划中缓存活跃对象。
type output struct {
	spec     ExportSpec[Module]
	provider string
	pkg      string

	requestedBy string
	value       reflect.Value
}

type bindings []binding

type binding struct {
	field  reflect.Value
	source *output
}

// 只沿直接依赖匹配声明类型。预检不读取 getter，不能从接口的动态实现推导额外能力。
func (e *bindings) bind(target any, service bool, path string, direct iter.Seq[string], providers map[string][]*output) error {
	owner := reflect.ValueOf(target).Elem()
	field, ok := owner.Type().FieldByName("CMods")
	if !ok {
		return nil
	}
	if len(field.Index) != 1 || field.Type.Kind() != reflect.Struct {
		return fmt.Errorf("%s.CMods 必须是直接声明的结构体字段", path)
	}
	fields := owner.Field(field.Index[0])
	for i := range fields.NumField() {
		dst := fields.Field(i)
		name := fields.Type().Field(i).Name
		location := path + ".CMods." + name
		if !dst.CanSet() || !dst.IsZero() {
			return fmt.Errorf("%s 不可设置或已赋值", location)
		}
		if dst.Kind() == reflect.Interface && dst.Type().NumMethod() == 0 {
			return fmt.Errorf("%s 不能使用空接口", location)
		}

		var match *output
		var mismatches []error
		for provider := range direct {
			for _, out := range providers[provider] {
				if out.spec.name != name {
					continue
				}
				if err := out.check(dst.Type(), owner.Type(), service); err != nil {
					mismatches = append(mismatches, fmt.Errorf("%s 无法借用 %s.%s: %w", location, provider, name, err))
					continue
				}
				if match != nil {
					return fmt.Errorf("%s 存在歧义，%s 和 %s 均可提供 %v", location, match.provider, provider, dst.Type())
				}
				match = out
			}
		}
		if match == nil {
			if len(mismatches) > 0 {
				return errors.Join(mismatches...)
			}
			return fmt.Errorf("%s 缺少提供 %v 的直接依赖，已声明 %v", location, dst.Type(), slices.Collect(direct))
		}
		if match.requestedBy == "" {
			match.requestedBy = location
		}
		*e = append(*e, binding{field: dst, source: match})
	}
	return nil
}

func (out *output) check(dst, receiver reflect.Type, service bool) error {
	src := out.spec.typ
	// 私有具名函数、指针等也可能满足公开字段的赋值规则。只允许定义包内的模组按原类型借用。
	base := src
	for base.Kind() == reflect.Pointer && base.Name() == "" {
		base = base.Elem()
	}
	if pkg := base.PkgPath(); pkg != "" && !token.IsExported(base.Name()) {
		if service || pkg != out.pkg || pkg != receiver.PkgPath() || src != dst {
			return fmt.Errorf("私有能力 %v 只允许同包模组按原类型借用", src)
		}
	}
	if !src.AssignableTo(dst) {
		return fmt.Errorf("类型不匹配，声明 %v，字段需要 %v", src, dst)
	}
	if managesResource(src) {
		return fmt.Errorf("导出类型 %v 带有资源管理权", src)
	}
	return nil
}

// 只检查交付对象本身的管理契约。原生高级句柄内部的资源关系仍由相应 API 约定。
// 例如 gRPC、Control 和 KCP 都能通过 Stop 停服，签名各有不同。
func managesResource(t reflect.Type) bool {
	return t.Implements(reflect.TypeFor[Module]()) ||
		t.Implements(reflect.TypeFor[component.Stopper]()) ||
		t.Implements(reflect.TypeFor[component.Drainer]()) ||
		t.Implements(reflect.TypeFor[io.Closer]()) ||
		t.Implements(reflect.TypeFor[interface{ Close() }]()) ||
		t.Implements(reflect.TypeFor[interface{ Stop() }]()) ||
		t.Implements(reflect.TypeFor[interface{ Stop() error }]()) ||
		t.Implements(reflect.TypeFor[interface{ Close(context.Context) error }]())
}

func (out *output) publish(owner Module) error {
	if out.requestedBy == "" {
		return nil
	}
	view := out.spec.get(owner)
	if isNil(view) {
		return fmt.Errorf("%s 从 %s 取得的导出为空", out.requestedBy, out.provider)
	}
	// 公开窄接口的实际对象仍可能通过类型断言暴露关闭权。
	if out.spec.typ.Kind() == reflect.Interface && managesResource(reflect.TypeOf(view)) {
		return fmt.Errorf("%s 从 %s 取得的实际对象带有资源管理权", out.requestedBy, out.provider)
	}
	out.value = reflect.ValueOf(view)
	return nil
}
