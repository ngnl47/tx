package fusion

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ngnl47/tx/storage/task"
)

func TestFusionPublishMetricsAllocations(t *testing.T) {
	item := task.DelayTask{Type: "data.Role", ID: int64(1), DueAt: time.Now()}
	allocs := func(stats *task.SaveStats) float64 {
		d := NewIndexedDispatcher(nil)
		d.Stats = stats
		return testing.AllocsPerRun(20, func() {
			d.Publish(item)
			d.Publish(item)
			clear(d.pending)
		})
	}
	off, on := allocs(nil), allocs(new(task.SaveStats))
	t.Logf("首次及重复提示的分配次数，未接入 %g，接入 %g", off, on)
	if on > off {
		t.Fatal("观测增加热路径分配")
	}
}

type dirtyStatsSource struct {
	now           time.Time
	blocks, pages int
}

func (s *dirtyStatsSource) NextDirtyBlock(context.Context, int) (int, error) {
	s.blocks++
	if s.blocks == 1 {
		return 0, errors.New("游标不可用")
	}
	return 0, nil
}

func (s *dirtyStatsSource) DirtyPage(context.Context, int, string, time.Time, int) ([]task.DelayTask, string, error) {
	s.pages++
	switch s.pages {
	case 1:
		return []task.DelayTask{{DueAt: s.now.Add(-20 * time.Minute)}}, "next", nil
	case 2:
		return []task.DelayTask{{DueAt: s.now.Add(-24 * time.Hour)}}, "", nil
	default:
		return nil, "", errors.New("读页失败")
	}
}

func (s *dirtyStatsSource) EnqueueMissing(context.Context, task.DelayTask) error { return nil }

func TestFusionRecoveryMetrics(t *testing.T) {
	source := &dirtyStatsSource{now: time.Now()}
	stats := new(task.SaveStats)
	r := Recovery{Stats: stats, Source: source, Save: source}
	for i, want := range []struct {
		failed bool
		slots  uint64
	}{
		{true, 0},  // 游标错误
		{false, 0}, // 还有下一页
		{false, 1}, // 成功读到末页
		{true, 1},  // 下一个槽读页失败
	} {
		err := r.RunOnce(t.Context(), source.now)
		if (err != nil) != want.failed || stats.SlotsCompleted.Load() != want.slots {
			t.Fatalf("第 %d 次读取，错误 %v，完成槽次 %d", i+1, err, stats.SlotsCompleted.Load())
		}
	}
	if stats.PageErrors.Load() != 2 || stats.PagesOK.Load() != 2 ||
		stats.CandidatesRecent.Load() != 1 || stats.CandidatesDay.Load() != 1 {
		t.Fatalf("游标、分页或年龄边界统计错误 %+v", stats)
	}
}
