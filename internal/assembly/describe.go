package assembly

import (
	"fmt"
	"log/slog"
	"strings"
)

// String 按实例内的依赖顺序列出每个模组一次。只读取已解析的关系与来源，不访问参数值或调用导出方法。
func (p *Plan) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "Service %s", p.service)
	relation := func(label string, names []string) {
		if len(names) > 0 {
			fmt.Fprintf(&b, "  %s [%s]", label, strings.Join(names, ", "))
		}
	}
	relation("Requires", p.direct)
	for i, m := range p.order {
		fmt.Fprintf(&b, "\n  %d. %s", i+1, m.def.spec.Name)
		relation("Requires", m.direct)
		relation("Before", m.before)
		relation("After", m.after)
		if len(m.def.exports) > 0 {
			names := make([]string, 0, len(m.def.exports))
			for _, e := range m.def.exports {
				names = append(names, e.name)
			}
			relation("Exports", names)
		}
		if m.options.source != "" {
			fmt.Fprintf(&b, "  Options ← %s", m.options.source)
		}
	}
	return b.String()
}

// LogValue 让日志处理器按一个纯文本字段写入图，避免按结构体序列化装配信息。
func (p *Plan) LogValue() slog.Value { return slog.StringValue(p.String()) }
