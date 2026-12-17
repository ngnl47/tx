package tests

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/txn"
	"github.com/ngnl47/tx/modules/writeback"
	"github.com/ngnl47/tx/storage"
)

// 一个角色锁可保护多个类型和路由的持久根。复用标脏和回滚夹具，不装配缓存。
type scopedRoot struct {
	mapEntity
	key storage.RecordKey
}

func (v *scopedRoot) RecordKey() storage.RecordKey { return v.key }
func (v *scopedRoot) StoreTarget() txn.StoreTarget {
	return txn.NewStoreTarget(txn.NewLockey("RoleLock", 1, v.key.ID), v)
}

func newScopedRoot(name string, key storage.RecordKey) *scopedRoot {
	v := &scopedRoot{key: key}
	v.typeName = name
	v.values = make(map[string]int64)
	return v
}

func TestTransactionFindSharesOnlyWithinRoot(t *testing.T) {
	runtime := txn.NewRuntime()
	sink := &recordingCommitParticipant{}
	if err := runtime.BindCommitParticipant(sink); err != nil {
		t.Fatal(err)
	}
	key := storage.RecordKey{ID: int64(1001), ShardKey: int64(7)}
	role := newScopedRoot("Role", key)
	lock := role.StoreTarget().Lock
	loads := 0
	load := func(_ context.Context, key storage.RecordKey) (*scopedRoot, bool, error) {
		loads++
		return newScopedRoot("Role", key), true, nil
	}
	find := func(ctx context.Context) *scopedRoot {
		t.Helper()
		root, found, err := txn.Find(ctx, role.TypeSpec(), key, lock, load)
		if err != nil || !found {
			t.Fatalf("查询未命中 %v", err)
		}
		return root
	}
	var first *scopedRoot
	var stale context.Context
	rollback := errors.New("rollback")
	err := runtime.Call(t.Context(), entityProcedure(func(tx *txn.Tx) error {
		stale = tx.Context()
		first = find(stale)
		first.increment()
		err := tx.Call(entityProcedure(func(child *txn.Tx) error {
			root := find(child.Context())
			if root != first || root.values["counter"] != 1 {
				t.Fatal("子过程没有读到父过程的对象和修改")
			}
			root.increment()
			return rollback
		}))
		if !errors.Is(err, rollback) || find(stale) != first || first.values["counter"] != 1 || len(first.changes) != 1 {
			t.Fatal("子过程回滚没有恢复父过程的值和标脏")
		}
		return nil
	}))
	if err != nil || loads != 1 || first.recorder != nil || len(sink.commits) != 1 || len(sink.commits[0]) != 1 || sink.commits[0][0].Store != first {
		t.Fatalf("根提交 err=%v loads=%d commits=%v", err, loads, sink.commits)
	}
	for _, ctx := range []context.Context{t.Context(), stale} {
		if _, _, err := txn.Find(ctx, role.TypeSpec(), key, lock, load); !errors.Is(err, txn.ErrInactive) {
			t.Fatalf("事务外查询 %v", err)
		}
	}
	var second *scopedRoot
	err = runtime.Call(t.Context(), entityProcedure(func(tx *txn.Tx) error {
		second = find(tx.Context())
		second.increment()
		return rollback
	}))
	if !errors.Is(err, rollback) || loads != 2 || second == first || second.HasChanges() || second.values["counter"] != 0 || second.recorder != nil || sink.aborts != 1 {
		t.Fatalf("新根独立加载及回滚 err=%v loads=%d aborts=%d", err, loads, sink.aborts)
	}
}

func TestTransactionFindChecksIdentityBeforeBinding(t *testing.T) {
	key := storage.RecordKey{ID: int64(1001), ShardKey: int64(7)}
	other := storage.RecordKey{ID: key.ID, ShardKey: int64(8)}
	lock := txn.NewLockey("RoleLock", 1, key.ID)
	err := txn.NewRuntime().Call(t.Context(), entityProcedure(func(tx *txn.Tx) error {
		find := func(name string, key storage.RecordKey, lock txn.Lockey, root *scopedRoot) (*scopedRoot, bool, error) {
			return txn.Find(tx.Context(), newScopedRoot(name, key).TypeSpec(), key, lock,
				func(context.Context, storage.RecordKey) (*scopedRoot, bool, error) { return root, root != nil, nil })
		}
		if _, exists, err := find("Role", key, lock, nil); err != nil || exists {
			t.Fatalf("未命中被误登记 %v", err)
		}
		canceled, cancel := context.WithCancel(tx.Context())
		stale := newScopedRoot("Role", key)
		_, _, err := txn.Find(canceled, stale.TypeSpec(), key, lock, func(context.Context, storage.RecordKey) (*scopedRoot, bool, error) {
			cancel()
			return stale, true, nil
		})
		cancel()
		if !errors.Is(err, context.Canceled) || stale.recorder != nil {
			t.Fatalf("取消后仍登记了加载结果 %v", err)
		}
		wrong := newScopedRoot("Role", other)
		if _, _, err := find("Role", key, lock, wrong); err == nil || wrong.recorder != nil {
			t.Fatal("错误路由进入了事务")
		}
		dirty := newScopedRoot("Role", key)
		dirty.increment()
		if _, _, err := find("Role", key, lock, dirty); err == nil || dirty.recorder != nil {
			t.Fatal("加载器携带上次变更的根进入了本轮事务")
		}
		for _, root := range []*scopedRoot{newScopedRoot("Role", key), newScopedRoot("Bag", key), wrong} {
			got, found, err := find(root.name(), root.key, lock, root)
			if err != nil || !found || got != root {
				t.Fatalf("共锁的不同记录混用 %v", err)
			}
		}
		if _, _, err := find("Role", key, txn.NewLockey("Other", 2, key.ID), nil); err == nil {
			t.Fatal("同一记录复用了错误的锁")
		}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
}

func TestTransactionFindRejectsDeferredWriteBack(t *testing.T) {
	runtime, manager := newWriteBackRuntime(t, &recordingChangeStoreApplier{}, writeback.Config{})
	root := newScopedRoot("Role", storage.RecordKey{ID: int64(1)})
	err := runtime.Call(t.Context(), entityProcedure(func(tx *txn.Tx) error {
		_, _, err := txn.Find(tx.Context(), root.TypeSpec(), root.key, root.StoreTarget().Lock,
			func(context.Context, storage.RecordKey) (*scopedRoot, bool, error) { return root, true, nil })
		return err
	}))
	if !errors.Is(err, writeback.ErrInvalidTarget) || root.recorder != nil || manager.Pending() != 0 {
		t.Fatalf("事务私有对象交给延迟写回 %v", err)
	}
}

// 两个根按相反顺序动态加载。第一轮各自持有一把锁，形成等待环。
func TestTransactionFindRetriesWithFreshRoots(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	runtime := txn.NewRuntime()
	ready := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	var run sync.WaitGroup
	var loaded [2][]*scopedRoot
	for player := range 2 {
		run.Go(func() {
			spec := (&runtimeTestStore{typeName: "Role"}).TypeSpec()
			load := func(_ context.Context, key storage.RecordKey) (*scopedRoot, bool, error) {
				root := newScopedRoot("Role", key)
				loaded[player] = append(loaded[player], root)
				return root, true, nil
			}
			err := runtime.Call(ctx, entityProcedure(func(tx *txn.Tx) error {
				for _, id := range []int{player, 1 - player} {
					key := storage.RecordKey{ID: int64(id + 1)}
					root, _, err := txn.Find(tx.Context(), spec, key, txn.NewLockey("RoleLock", 1, key.ID), load)
					if err != nil {
						return err
					}
					root.increment()
					if len(loaded[player]) == 1 {
						close(ready[player])
						select {
						case <-ready[1-player]:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
				}
				return nil
			}))
			if err != nil {
				t.Error(err)
			}
		})
	}
	run.Wait()
	if len(loaded[0])+len(loaded[1]) != 5 {
		t.Fatalf("两次成功各加载两根，死锁受害者仅在回滚前加载一根，实际 %d + %d", len(loaded[0]), len(loaded[1]))
	}
	for _, roots := range loaded {
		for i, root := range roots {
			want := int64(1)
			if len(roots) == 3 && i == 0 {
				want = 0 // 死锁受害者的首次尝试
			}
			if root.recorder != nil || root.HasChanges() != (want == 1) || root.values["counter"] != want {
				t.Fatalf("重试丢失回滚或复用上轮对象 %v", root.values)
			}
		}
	}
}

func TestTransactionFindDrainWaitsForAcceptedLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	runtime := txn.NewRuntime()
	root := newScopedRoot("Role", storage.RecordKey{ID: int64(1)})
	entered, resume := make(chan struct{}), make(chan struct{})
	future, err := runtime.Submit(ctx, entityProcedure(func(tx *txn.Tx) error {
		_, _, err := txn.Find(tx.Context(), root.TypeSpec(), root.key, root.StoreTarget().Lock,
			func(context.Context, storage.RecordKey) (*scopedRoot, bool, error) {
				close(entered)
				select {
				case <-resume:
					return root, true, nil
				case <-ctx.Done():
					return nil, false, ctx.Err()
				}
			})
		return err
	}))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	wait, stop := context.WithCancel(ctx)
	stop()
	if err := runtime.Drain(wait); !errors.Is(err, context.Canceled) {
		t.Fatalf("加载尚未结束时排水 %v", err)
	}
	if err := runtime.Call(ctx, entityProcedure(nil)); !errors.Is(err, lifecycle.ErrDraining) {
		t.Fatalf("未拒绝新根事务 %v", err)
	}
	close(resume)
	if err := runtime.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := future.Await(ctx); err != nil || root.recorder != nil {
		t.Fatalf("已接纳的查询未完成清理 %v", err)
	}
}
