package assembly

import (
	"context"
	"fmt"

	"github.com/ngnl47/tx/component"
)

// 夹具把业务 Init 放在模组之后，复用 Host 验证回滚。正式服务的准入、排水由服务宿主协调。
type testServiceEntry struct {
	*Prepared
	ctx context.Context
}

func (s testServiceEntry) Start(component.Context) error { return s.Init(s.ctx) }
func (s testServiceEntry) Stop(ctx context.Context) error {
	if m, ok := s.service.(component.Stopper); ok {
		return m.Stop(ctx)
	}
	return nil
}

func Prepare(ctx context.Context, instances ...Instance) ([]component.Registration, error) {
	var batch Batch
	var entries []component.Registration
	for i, instance := range instances {
		p, err := batch.Prepare(ctx, instance)
		if err != nil {
			return nil, err
		}
		root := fmt.Sprintf("%s[%d]/", instance.Plan.service, i)
		for _, m := range p.Modules {
			entries = append(entries, component.Registration{ID: component.ID(root + m.Name), Owner: m})
		}
		entries = append(entries, component.Registration{ID: component.ID(root + "@service"), Owner: testServiceEntry{p, ctx}})
	}
	return entries, nil
}
