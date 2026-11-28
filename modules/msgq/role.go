package msgq

import (
	"context"

	"time"

)

// RoleBinding 标识角色唯一的 MsgQ 归属；重新申请必须使用新的 Generation。
type RoleBinding struct {
	RoleID     int64  `json:"roleId"`
	InstanceID string `json:"instanceId"`
	Generation string `json:"generation"`
}

func (b RoleBinding) Validate() error {
	if b.RoleID <= 0 || !validValue(b.InstanceID) || b.Generation == "" {
		return ErrInvalidSession
	}
	return nil
}

// RoleStore 管理短期角色归属，不保存邮箱内容或 Session 集合。
// ReleaseRole 只能由已排除并发初始化、且确认没有剩余邮箱的归属管理者调用。
type RoleStore interface {
	// RoleLeaseTTL 返回归属租期；本地有效期以续期请求开始时刻保守计算。
	RoleLeaseTTL() time.Duration
	ClaimRole(context.Context, RoleBinding) (RoleBinding, error)
	FindRole(context.Context, int64) (RoleBinding, bool, error)
	RefreshRole(context.Context, RoleBinding) (bool, error)
	ReleaseRole(context.Context, RoleBinding) (bool, error)
}
