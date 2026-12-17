package fusion

import (
	"context"
	"time"

	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/task"
)

const delayedSaveAction = "save"

// DelayedSave 按记录身份登记 Fusion 延迟工作，不保存业务文档快照。
// 消费时按当前文档与删除意图决定保存或删除，不另行编码删除动作。
type DelayedSave struct {
	Type     meta.TypeRef
	Key      storage.RecordKey
	RunAfter time.Duration
	// DueAt 非零时沿用 Dirty 中登记的绝对到期时间，发布延迟不能重置计时。
	DueAt time.Time
}

// DelayedSaveQueue 定义 Fusion 模式使用的延迟保存队列。
type DelayedSaveQueue interface {
	Enqueue(context.Context, DelayedSave) error
}

type TaskQueueOptions struct {
	Now func() time.Time
}

type TaskQueue struct {
	backend task.DelayTaskBackend
	now     func() time.Time
}

func NewTaskQueue(backend task.DelayTaskBackend) *TaskQueue {
	return NewTaskQueueWithOptions(backend, TaskQueueOptions{})
}

func NewTaskQueueWithOptions(backend task.DelayTaskBackend, options TaskQueueOptions) *TaskQueue {
	now := options.Now
	if now == nil {
		now = time.Now
	}
	return &TaskQueue{backend: backend, now: now}
}

func (q *TaskQueue) Enqueue(ctx context.Context, save DelayedSave) error {
	if q == nil || isNilFusionDependency(q.backend) {
		return ErrTaskBackendNotConfigured
	}
	item := save.Task(q.now())
	if err := task.ValidateDelayTask(item); err != nil {
		return err
	}
	return q.backend.Enqueue(ctx, item)
}

// Task 在变脏时确定绝对到期时间，排队和补漏均可使用同一记录身份。
func (save DelayedSave) Task(now time.Time) task.DelayTask {
	due := save.DueAt
	if due.IsZero() {
		due = now.Add(save.RunAfter)
	}
	return task.DelayTask{
		Type:     delayedTaskType(save.Type),
		ID:       save.Key.ID,
		ShardKey: save.Key.ShardKey,
		Action:   delayedSaveAction,
		DueAt:    due,
	}
}

func delayedTaskType(ref meta.TypeRef) string {
	switch {
	case ref.FullName != "":
		return ref.FullName
	case ref.ImportPath != "" && ref.Name != "":
		return ref.ImportPath + "." + ref.Name
	case ref.Package != "" && ref.Name != "":
		return ref.Package + "." + ref.Name
	default:
		return ref.Name
	}
}
