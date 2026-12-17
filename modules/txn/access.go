package txn

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/ngnl47/tx/change"
	"github.com/ngnl47/tx/storage"
)

// acquire 只取得一致性域锁，不访问或登记 Store。动态补锁沿用等待图死锁检测。
func (tx *Tx) acquire(ctx context.Context, locks Lockeys, trace string) error {
	prepared, err := prepareLockeys(locks)
	if err != nil {
		return err
	}
	fresh := make(Lockeys, 0, len(prepared))
	for _, lock := range prepared {
		if order, ok := tx.locks[lock.identity()]; ok {
			if order != lock.Order {
				return fmt.Errorf("transaction: conflicting order for %s", lock)
			}
		} else {
			fresh = append(fresh, lock)
		}
	}
	held, err := acquireLocks(ctx, tx.id, fresh, trace)
	if err != nil {
		if errors.Is(err, ErrDeadlock) {
			tx.deadlock = err
		}
		return err
	}
	tx.heldLocks.appendSet(&held)
	for _, lock := range fresh {
		tx.locks[lock.identity()] = lock.Order
	}
	return nil
}

// Enlist 将已加载的唯一对象登记到事务，先复用或取得锁，再预留写回和绑定 undo。
func (tx *Tx) Enlist(target StoreTarget) error { return tx.enlist(target, false) }
func (tx *Tx) enlist(target StoreTarget, creating bool) error {
	if tx == nil || !tx.active {
		return ErrInactive
	}
	if tx.deadlock != nil {
		return tx.deadlock
	}
	if isNil(target.Store) || !target.Key.valid() {
		return fmt.Errorf("transaction: invalid Store target")
	}
	if i, ok := tx.stores[target.Key]; ok {
		existing := tx.targets[i]
		if existing.Lock != target.Lock {
			return fmt.Errorf("transaction: record %s binds different Lockey", target.Key)
		}
		if !sameStore(existing.Store, target.Store) {
			return fmt.Errorf("transaction: record %s binds different Store", target.Key)
		}
		return nil
	}
	if tx.fusion != nil {
		if _, persistent := target.Store.(storage.ChangeStore); persistent && !creating && target.revision == "" {
			return fmt.Errorf("transaction: persistent target %s requires a versioned Find", target.Key)
		}
	}
	if err := tx.acquireStoreLock(tx.ctx, target.Lock); err != nil {
		return err
	}
	// 跨请求缓存允许合并待写变更，事务私有根必须从本轮干净基线开始。
	if (!creating && target.TransactionLocal()) || (!tx.options.AllowPendingChanges && CurrentConfig().Debug.CheckCleanLockTargets) {
		if source, ok := target.Store.(change.Source); ok && source.HasChanges() {
			return fmt.Errorf("transaction: lock target %s has pending changes before transaction", target.Key)
		}
	}
	if tx.hooks.reserveDynamicTargets != nil && !creating {
		if err := tx.hooks.reserveDynamicTargets([]StoreTarget{target}); err != nil {
			return err
		}
	}
	tx.stores[target.Key] = len(tx.targets)
	tx.targets = append(tx.targets, target)
	target.Store.SetUndoRecorder(targetUndoRecorder{tx: tx, target: target})
	return nil
}

func (tx *Tx) acquireStoreLock(ctx context.Context, lock Lockey) error {
	if order, held := tx.locks[lock.identity()]; held && order == lock.Order {
		return nil
	}
	return tx.acquire(ctx, Lockeys{lock}, strings.Join(tx.procedures, " -> "))
}

// OnFinish 在根事务及全部业务回调结束后释放使用权；每轮重试独立执行。
func (tx *Tx) OnFinish(fn func()) {
	if tx == nil || !tx.active {
		panic(ErrInactive)
	}
	tx.finish = append(tx.finish, fn)
}
