package msgq

import (
	"context"
	"log/slog"

	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/modules/discovery"
	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/grpc/status"
)

// TerminateLogicalSession 按既有角色归属撤销指定 SID，离线退出不会建立邮箱。
func (r *SessionControlRouter) TerminateLogicalSession(ctx context.Context, roleID, sessionID int64) error {
	if roleID <= 0 || sessionID <= 0 {
		return ErrInvalidSession
	}
	binding, found, err := r.store.FindRole(ctx, roleID)
	if err != nil {
		return err
	}
	if !found {
		store, ok := r.store.(AdmissionStore)
		if !ok {
			return ErrAdmissionStoreNil
		}
		for {
			old, err := store.LoadAdmission(ctx, roleID)
			if err != nil {
				return err
			}
			if old.SessionID != sessionID {
				return nil
			}
			if old.Attached {
				return ErrRouteUnavailable
			}
			next := old
			next.SessionID = 0
			next.Ready = false
			next.Header = SessionHeader{}
			changed, err := store.CompareAdmission(ctx, roleID, old, next)
			if err != nil {
				return err
			}
			if changed {
				return nil
			}
			if err = ctx.Err(); err != nil {
				return err
			}
		}
	}
	instance, available := r.directory.LookupInstance(binding.InstanceID)
	if !available || instance.Status != discovery.StatusRunning || !providesService(instance, r.serviceName) {
		return ErrRouteUnavailable
	}
	// 目录只核对服务资格。按归属 ID 定向，不借用地址，也不在此重复写入目标元数据。
	client := msgqpb.NewSessionControlServiceClient(r.client.Target(binding.InstanceID))
	_, err = client.TerminateLogicalSession(ctx, &msgqpb.LogicalSessionRequest{RoleId: roleID, SessionId: sessionID})
	if txlog.Default().Enabled(ctx, slog.LevelDebug) {
		txlog.DebugContext(ctx, "msgq terminate session RPC returned", "targetInstanceID", binding.InstanceID,
			"roleID", roleID, "sessionID", sessionID, "grpcCode", status.Code(err).String(), "callerErr", ctx.Err())
	}
	return mailboxClientError(err)
}

// InspectSession 只读权威许可，不因查询建立角色归属。
func (r *SessionControlRouter) InspectSession(ctx context.Context, roleID int64) (AdmissionRecord, error) {
	if roleID <= 0 {
		return AdmissionRecord{}, ErrInvalidSession
	}
	store, ok := r.store.(AdmissionStore)
	if !ok {
		return AdmissionRecord{}, ErrAdmissionStoreNil
	}
	return store.LoadAdmission(ctx, roleID)
}
