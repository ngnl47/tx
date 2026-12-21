package assembly

// Schedule 只在组合部署仍共享物理资源时合并已生效的顺序约束。
// 启动顺序不能由服务声明顺序或共享资源首次出现的位置决定。
type Schedule struct {
	previous map[string][]constraint
}

// Include 按已解析模组的顺序绑定物理所有者。无关的实例不能通过同名项目模组建立跨服务依赖。
func (s *Schedule) Include(p *Plan, ids []string) {
	if s.previous == nil {
		s.previous = make(map[string][]constraint)
	}
	local := make(map[string]string, len(ids))
	for i, m := range p.order {
		local[m.def.spec.Name] = ids[i]
	}
	for i, m := range p.order {
		id := ids[i]
		for _, name := range m.direct {
			s.previous[id] = append(s.previous[id], constraint{local[name], m.path + ".Requires"})
		}
		for _, name := range m.before {
			next := local[name]
			s.previous[next] = append(s.previous[next], constraint{id, m.path + ".Before"})
		}
		for _, name := range m.after {
			s.previous[id] = append(s.previous[id], constraint{local[name], m.path + ".After"})
		}
	}
}

// After 只协调由进程管理的共享资源，双方都启用才需要安排顺序。
func (s *Schedule) After(id, prior string) {
	if s.previous == nil {
		s.previous = make(map[string][]constraint)
	}
	s.previous[id] = append(s.previous[id], constraint{prior, id + ".After"})
}

func (s *Schedule) Order(ids []string) ([]string, error) {
	return orderNames(ids, s.previous, func(name string) string { return name })
}
