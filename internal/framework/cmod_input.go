package framework

import (
	"context"
	"errors"
	"fmt"

	"github.com/ngnl47/tx/cmod"
)

// inputPhase 仅登记已尝试开放的主动输入，保留提交时所需的 StartInput 能力。
type inputPhase struct {
	quiesceGroup[cmod.Input]
}

// 同一宿主串行推进主动输入组和执行入口组。两组各自记录每项的停领与退出进度。
type quiesceGroup[T cmod.Quiescer] []quiesceEntry[T]

type quiesceEntry[T cmod.Quiescer] struct {
	id               CModID
	gate             T
	paused, finished bool
}

func (g *quiesceGroup[T]) add(id CModID, gate T) {
	*g = append(*g, quiesceEntry[T]{id: id, gate: gate})
}

// 先登记再准备。即使 OpenInput 返回错误或发生 panic，已取得的资源也要参与收尾。
func (host *cmodHost) openInputs(ctx context.Context) error {
	for _, owner := range host.mods {
		input, ok := cmodHooks(owner.mod).(cmod.Input)
		if !ok {
			continue
		}
		if err := context.Cause(ctx); err != nil {
			return err
		}
		host.inputs.add(owner.id, input)
		if err := input.OpenInput(ctx); err != nil {
			return fmt.Errorf("framework: open input %q: %w", owner.id, err)
		}
	}
	return nil
}

// 启动已提交，只启动准备好的输入，不再执行可失败的配置或订阅。
func (p *inputPhase) start() {
	for _, entry := range p.quiesceGroup {
		entry.gate.StartInput()
	}
}

// 同组先全部停领，再等待实际结束。失败重试只续做尚未完成的步骤。
func (p *inputPhase) drain(ctx context.Context) error {
	return errors.Join(p.quiesce(ctx, "input"), p.wait(ctx, "input"))
}

func (g quiesceGroup[T]) quiesce(ctx context.Context, kind string) error {
	var errs []error
	for i := len(g) - 1; i >= 0; i-- {
		entry := &g[i]
		if entry.paused {
			continue
		}
		if err := entry.gate.Quiesce(ctx); err != nil {
			errs = append(errs, fmt.Errorf("framework: quiesce %s %q: %w", kind, entry.id, err))
			continue
		}
		entry.paused = true
	}
	return errors.Join(errs...)
}

func (g quiesceGroup[T]) wait(ctx context.Context, kind string) error {
	var errs []error
	for i := len(g) - 1; i >= 0; i-- {
		entry := &g[i]
		if !entry.paused || entry.finished {
			continue
		}
		if err := entry.gate.WaitQuiesced(ctx); err != nil {
			errs = append(errs, fmt.Errorf("framework: wait %s %q: %w", kind, entry.id, err))
			continue
		}
		entry.finished = true
	}
	return errors.Join(errs...)
}

// 主动输入先于执行入口收尾。尚未开放的输入由 Stop 回收启动资源。
func executionGate(mod CMod) (cmod.Quiescer, bool) {
	hooks := cmodHooks(mod)
	if _, ok := hooks.(cmod.Input); ok {
		return nil, false
	}
	gate, ok := hooks.(cmod.Quiescer)
	return gate, ok
}
