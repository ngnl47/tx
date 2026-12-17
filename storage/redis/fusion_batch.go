package redis

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ngnl47/tx/internal/redisslot"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/fusion"
	"github.com/ngnl47/tx/storage/task"
)

// 一个批次对应一条脚本。任务顺序与返回的首次登记标记一一对应。
type fusionBatch struct {
	now   time.Time
	keys  []string
	args  []any
	tasks []task.DelayTask
}

func (b *fusionBatch) add(namespace string, spec meta.TypeSpec, key storage.RecordKey, patches map[string]DocumentPatch, ttl time.Duration, expected string, dirty bool) error {
	save := (fusion.DelayedSave{Type: spec.Type.Ref, Key: key, RunAfter: spec.Storage.DelaySave.Duration}).Task(b.now)
	if err := task.ValidateDelayTask(save); err != nil {
		return err
	}
	member, err := save.MarshalRecord()
	if err != nil {
		return err
	}
	prefix := redisKeyPrefix(spec, key)
	if len(b.keys) == 0 {
		b.keys = []string{dirtyIndex(namespace, redisslot.Of(prefix))}
		b.args = []any{ttl.Milliseconds(), "", ""}
	}
	var due any = ""
	if dirty {
		due = save.DueAt.UnixMilli()
	}
	keys := redisRecordKeys(spec, prefix)
	b.keys = append(b.keys, keys...)
	b.args = append(b.args, len(keys)-1, expected, string(member), due)
	for _, full := range keys[:len(keys)-1] {
		suffix := strings.TrimPrefix(full[len(prefix):], ":")
		patch, changed := patches[suffix]
		if !changed {
			b.args = append(b.args, string(documentPatchModeTTLOnly), "")
			continue
		}
		body, err := EncodeDocumentPatch(patch)
		if err != nil {
			return err
		}
		b.args = append(b.args, string(patch.Mode), body)
	}
	b.tasks = append(b.tasks, save)
	return nil
}

func validateFusionKeys(keys []string) error {
	slot := redisslot.Of(keys[0])
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if redisslot.Of(key) != slot {
			return fmt.Errorf("redis: cross-slot Fusion key %s", key)
		}
		if _, ok := seen[key]; ok {
			return fmt.Errorf("redis: duplicate Fusion key %s", key)
		}
		seen[key] = struct{}{}
	}
	return nil
}

func (b *fusionBatch) execute(ctx context.Context, run ScriptRunner) ([]task.DelayTask, error) {
	if err := validateFusionKeys(b.keys); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result, err := run(ctx, b.keys, b.args...)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", storage.ErrCommitUnknown, err)
	}
	switch result {
	case scriptResultNotExists:
		return nil, storage.ErrNotExists
	case scriptResultExists:
		return nil, ErrRecordExists
	case "deleted":
		return nil, storage.ErrDeletionPending
	case "conflict":
		return nil, ErrRevisionConflict
	case "lock":
		return nil, ErrRecordLockLost
	case "orphan":
		return nil, ErrOrphanedRecord
	case "type", "volatile":
		return nil, fmt.Errorf("redis: invalid Fusion data or index (%s)", result)
	}
	if path, ok := strings.CutPrefix(result, scriptResultPathTypeMismatch+":"); ok {
		return nil, fmt.Errorf("%w: %s", storage.ErrPathTypeMismatch, path)
	}
	flags, ok := strings.CutPrefix(result, scriptResultOK)
	if !ok || len(flags) != len(b.tasks) {
		return nil, storage.ErrCommitUnknown
	}
	hints := b.tasks[:0]
	for i, flag := range flags {
		switch flag {
		case '1':
			hints = append(hints, b.tasks[i])
		case '0':
		default:
			return nil, storage.ErrCommitUnknown
		}
	}
	return hints, nil
}
