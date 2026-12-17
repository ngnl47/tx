package txn

import (
	"context"
	"errors"
	"fmt"

	"github.com/ngnl47/tx/storage"
)

// ErrInactive 表示操作仍携带已经结束的事务上下文，不能退回普通存储写入。
var ErrInactive = errors.New("transaction: inactive transaction context")

// CreationParticipant 由具备唯一缓存和首次写入能力的提交参与者实现。
// PrepareCreate 在对应记录锁内预留新对象身份和首次写回；成功不表示已提交或落盘。
// 返回错误前须清理本次未交出的预留，不能遗留半创建对象。
type CreationParticipant interface {
	PrepareCreate(context.Context, StoreTarget, any) (CreationReservation, error)
}

// CreationReservation 持有创建或删除的身份及写回预留，不承担最终持久化。
type CreationReservation interface {
	// Validate 在根提交前、仍持锁时检查身份与预留有效性；失败转入回滚。
	Validate() error
	// Commit 在持锁阶段发布创建或确认删除，只做不可失败的内存登记，不能执行 I/O。
	Commit()
	// Abort 在所属 savepoint 或根事务回滚时撤销预留，不保留待提交的创建或删除。
	Abort()
}

type creation struct {
	value       StoreProvider
	target      StoreTarget
	reservation CreationReservation
}

// Create 将新根对象登记到当前 Procedure，成功只表示待提交，不立即写入存储。
// 由宿主选择同步 Fusion 或缓存与 WriteBack，普通 Run 不支持创建。
func Create(ctx context.Context, value any) error {
	tx, active := FromContext(ctx)
	if !active {
		return ErrInactive
	}
	lockable, ok := value.(StoreProvider)
	if !ok || isNil(lockable) {
		return errors.New("transaction: creation requires a StoreProvider root")
	}
	if tx.creator == nil && tx.fusion == nil {
		return errors.New("transaction: creation participant is not bound")
	}
	return tx.Call(createProcedureCall{value: lockable, original: value})
}

type createProcedureCall struct {
	value    StoreProvider
	original any
}

func (p createProcedureCall) Locks(context.Context) (Lockeys, error) { return Locks(p.value), nil }
func (p createProcedureCall) Process(tx *Tx) error {
	target := p.value.StoreTarget()
	if tx.fusion != nil {
		root, ok := p.value.(FusionRoot)
		store, persistent := target.Store.(storage.ChangeStore)
		if !ok || !persistent {
			return ErrProcedureRequired
		}
		if _, exists := tx.stores[target.Key]; exists {
			return fmt.Errorf("transaction: record already enlisted: %s", target.Key)
		}
		if err := tx.fusion.bind(store.TypeSpec(), store.RecordKey(), root.FusionDomain()); err != nil {
			return err
		}
		target.localRoot = root
		if err := tx.enlist(target, true); err != nil {
			return err
		}
		tx.creations = append(tx.creations, creation{value: root, target: target})
		return nil
	}
	for _, entry := range tx.creations {
		if entry.target.Key == target.Key {
			return fmt.Errorf("transaction: duplicate creation %s", target.Key)
		}
	}
	reservation, err := tx.creator.PrepareCreate(tx.ctx, target, p.original)
	if err != nil {
		return err
	}
	if isNil(reservation) {
		return errors.New("transaction: nil creation reservation")
	}
	if err := tx.enlist(target, true); err != nil {
		reservation.Abort()
		return err
	}
	// 子 savepoint 撤销创建后可能复用同一对象，重新接回 Store 的 undo。
	target.Store.SetUndoRecorder(targetUndoRecorder{tx: tx, target: target})
	tx.creations = append(tx.creations, creation{value: p.value, target: target, reservation: reservation})
	return nil
}

func (tx *Tx) validateCreations() error {
	for _, entry := range tx.creations {
		current := entry.value.StoreTarget()
		if current.Key != entry.target.Key || current.Lock != entry.target.Lock || !sameStore(current.Store, entry.target.Store) {
			return fmt.Errorf("transaction: created root identity changed: %s", entry.target.Key)
		}
		if entry.reservation != nil {
			if err := entry.reservation.Validate(); err != nil {
				return err
			}
		}
	}
	return nil
}
