package runtime

import (
	"context"
	"errors"

	"github.com/ngnl47/tx/modules/entitycache"
	"github.com/ngnl47/tx/modules/txn"
	"github.com/ngnl47/tx/storage"
)

// ErrProcedureWrite 表示直接持久化会绕过 Procedure 的提交与回滚。
var ErrProcedureWrite = errors.New("runtime: direct persistence inside Procedure is forbidden")

func checkWriteContext(ctx context.Context) error {
	if tx, active := txn.FromContext(ctx); tx != nil {
		if !active {
			return txn.ErrInactive
		}
		return ErrProcedureWrite
	}
	return nil
}

func checkIndependent(value any) error {
	switch value.(type) {
	case txn.FusionRoot:
		return txn.ErrProcedureRequired
	case entitycache.Described:
		return entitycache.ErrProcedureRequired
	}
	return nil
}

// Save 仅允许在 Procedure 外直接保存独立对象，成功清理 Store 变更，失败保留。
// 直接保存按当前 Writer 的确认边界返回，Fusion 不等待 Mongo 回写。
// 受管根在 Procedure 内修改。默认 Fusion 模式同步提交数据 Redis 和 Dirty Index，
// 独占宿主显式启用 EntityCache 时才将共享根的变更登记给 WriteBack。
func Save[S storage.ChangeStore](ctx context.Context, value storage.StoreProvider[S]) error {
	if err := checkWriteContext(ctx); err != nil {
		return err
	}
	if err := checkIndependent(value); err != nil {
		return err
	}
	return storage.Save(ctx, Writer(ctx), value.Store())
}

// Create 在有效 Procedure 内登记创建。根事务提交时，默认 Fusion 模式执行条件创建，
// 显式缓存模式将首次写入登记给 WriteBack。
// 事务外仅允许独立对象，走全字段 Upsert，成功清理变更；不保证已有记录被拒绝。
// 两条路径的确认边界不同，均不得把未知写入结果解释为未写入后盲目重投。
func Create[S storage.ChangeStore](ctx context.Context, value storage.StoreProvider[S]) error {
	if tx, active := txn.FromContext(ctx); tx != nil {
		if !active {
			return txn.ErrInactive
		}
		if _, managed := value.(txn.FusionRoot); managed {
			require(ctx).RequireStorage(value.Store().TypeSpec().Storage.Mode)
		} else if _, shared := value.(entitycache.Described); shared {
			if _, err := EntityCache(ctx); err != nil {
				return err
			}
		}
		return txn.Create(ctx, value)
	}
	if err := checkIndependent(value); err != nil {
		return err
	}
	return storage.Create(ctx, Writer(ctx), value.Store())
}

// Remove 在缓存模式的有效 Procedure 内登记删除，拒绝以独立副本替代共享缓存原对象；
// 此时成功仅表示待提交，回滚保留原对象，根提交后由 WriteBack 持久化删除。
// 事务外仅允许独立对象，直接调用当前 Writer 的删除能力，成功后清理 Store 变更。
// 直接删除失败保留本地变更标记，不表示后端完全未执行。
func Remove[S storage.ChangeStore](ctx context.Context, value storage.StoreProvider[S]) error {
	if tx, active := txn.FromContext(ctx); tx != nil {
		if !active {
			return txn.ErrInactive
		}
		return txn.Remove(ctx, value)
	}
	if err := checkIndependent(value); err != nil {
		return err
	}
	writer, ok := Writer(ctx).(storage.DeleteApplier)
	if !ok {
		return errors.New("runtime: deletion writer is required")
	}
	store := value.Store()
	if err := writer.ApplyDelete(ctx, store.TypeSpec(), store.RecordKey()); err != nil {
		return err
	}
	store.ClearChanges()
	return nil
}
