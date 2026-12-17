package txn

import (
	"context"
	"fmt"

	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
)

// Find 供受管完整查询在根事务内按类型和完整记录键复用 GD。
// 调用方先检查存储权限，load 须返回独立、干净的完整根，不能返回缓存对象或投影。
// 先取得本机锁再加载，子过程共用本轮对象；未命中和失败不登记。
// 本函数不负责持久化，返回的对象及子引用均不得带出当前事务。
func Find[T StoreProvider](ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, lock Lockey,
	load func(context.Context, storage.RecordKey) (T, bool, error),
) (T, bool, error) {
	var zero T
	tx, active := FromContext(ctx)
	if !active {
		return zero, false, ErrInactive
	}
	if err := storage.ValidateRecordKey(spec, key); err != nil {
		return zero, false, err
	}
	return find(ctx, tx, spec, key, lock, func() (T, string, bool, error) {
		value, found, err := load(ctx, key)
		return value, "", found, err
	})
}

// find 只处理已校验的记录键，普通加载和带修订加载共用对象登记与本机锁。
func find[T StoreProvider](ctx context.Context, tx *Tx, spec meta.TypeSpec, key storage.RecordKey, lock Lockey,
	load func() (T, string, bool, error),
) (T, bool, error) {
	var zero T
	if tx.deadlock != nil {
		return zero, false, tx.deadlock
	}
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	id := recordIdentity(spec.Type.Ref.FullName, key)
	if i, ok := tx.stores[id]; ok {
		target := tx.targets[i]
		root, ok := target.localRoot.(T)
		if !ok || target.Lock != lock {
			return zero, false, fmt.Errorf("transaction: record %s already bound to another owner or lock", id)
		}
		for _, removal := range tx.removals {
			if removal.target.Key == id {
				return zero, false, nil
			}
		}
		return root, true, nil
	}
	if err := tx.acquireStoreLock(ctx, lock); err != nil {
		return zero, false, err
	}
	root, revision, found, err := load()
	if err == nil {
		err = ctx.Err()
	}
	if err != nil || !found {
		return zero, false, err
	}
	if isNil(root) {
		return zero, false, fmt.Errorf("transaction: loader returned nil for %s", id)
	}
	target := root.StoreTarget()
	if target.Key != id || target.Lock != lock {
		return zero, false, fmt.Errorf("transaction: loaded identity or lock mismatch for %s", id)
	}
	target.localRoot = root
	target.revision = revision
	if err := tx.Enlist(target); err != nil {
		return zero, false, err
	}
	return root, true, nil
}
