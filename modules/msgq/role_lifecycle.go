package msgq

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

type roleLease struct {
	binding   RoleBinding
	expires   time.Time
	refreshAt time.Time
	renewal   *roleRenewal
}

// roleRenewal 合并同一归属的在途续期；err 在 done 关闭后读取。
type roleRenewal struct {
	done chan struct{}
	err  error
}

// Stop 拒绝新初始化，确认已有 Agent 关闭后使邮箱失效并条件释放归属。
// 关闭或持久化失败保留资源，调用方可在独立期限内重试；不扫描 Redis。
func (s *Server) Stop(ctx context.Context) error {
	if err := s.stopAttachments(ctx); err != nil {
		return err
	}
	// 后台回收可能正在邮箱锁外解绑，退出后才能释放归属及其底层依赖。
	s.taskMu.Lock()
	done := s.tasksDone
	if s.stopTasks != nil {
		s.stopTasks()
	}
	s.taskMu.Unlock()
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	for i := range s.initLocks {
		s.initLocks[i].Lock()
	}
	defer func() {
		for i := len(s.initLocks) - 1; i >= 0; i-- {
			s.initLocks[i].Unlock()
		}
	}()
	s.stopped.Store(true)
	// 正常退出不能依赖 SID 自然过期。先确认精确解绑和许可退役，最后才交还角色。
	for _, session := range s.sessionSnapshot() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.stopSession(ctx, session); err != nil {
			return fmt.Errorf("msgq: retire role %d sid %d: %w", session.roleID, session.sessionID, err)
		}
	}
	s.mu.RLock()
	leases := make([]roleLease, 0, len(s.roleLeases))
	for _, lease := range s.roleLeases {
		leases = append(leases, lease)
	}
	s.mu.RUnlock()
	var errs []error
	for _, lease := range leases {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if _, err := s.store.ReleaseRole(ctx, lease.binding); err != nil {
			errs = append(errs, fmt.Errorf("msgq: release role %d: %w", lease.binding.RoleID, err))
		} else {
			s.retireRole(lease)
		}
	}
	return errors.Join(errs...)
}

// stopSession 在准入和后台任务退出后执行。失败保留本地邮箱，重试仍按原身份条件清理。
func (s *Server) stopSession(ctx context.Context, session *mailboxSession) error {
	session.mu.Lock()
	defer session.mu.Unlock()
	h := session.header()
	binding := SessionBinding{RoleID: h.RoleID, SessionID: h.SessionID, ConnectionID: h.ConnectionID, InstanceID: s.instanceID}
	if _, err := s.store.Unbind(ctx, binding); err != nil {
		return err
	}
	if store, ok := s.store.(AdmissionStore); ok {
		old, err := store.LoadAdmission(ctx, h.RoleID)
		if err != nil {
			return err
		}
		if old.SessionID == h.SessionID && old.Header == h {
			if err := s.retireAdmission(ctx, h.RoleID, old); err != nil {
				return err
			}
		}
	}
	s.removeLocked(session)
	return nil
}

// ensureRole 与维护循环共用角色初始化锁，防止最后邮箱释放与新登录交错。
func (s *Server) ensureRole(ctx context.Context, request InitRequest) error {
	roleID := request.Header.RoleID
	started := time.Now()
	s.mu.RLock()
	lease, exists := s.roleLeases[roleID]
	s.mu.RUnlock()
	if exists && !lease.expires.IsZero() {
		if !started.Before(lease.expires) {
			return ErrSessionChanged
		}
		return nil
	}
	// 旧 SID 只能恢复本地已有邮箱，不能重新占用已交还给其他 Gate 的角色。
	if request.Restore {
		return ErrSessionOffline
	}
	binding, err := s.store.ClaimRole(ctx, RoleBinding{RoleID: roleID, InstanceID: s.instanceID, Generation: uuid.NewString()})
	if err != nil {
		return err
	}
	if binding.Validate() != nil || binding.RoleID != roleID {
		return ErrSessionStoreResponse
	}
	if binding.InstanceID != s.instanceID {
		return ErrSessionChanged
	}
	// ClaimRole 可能返回临近过期的既有绑定，只有条件续期成功才获得完整本地租期。
	refreshed, err := s.store.RefreshRole(ctx, binding)
	if err != nil {
		s.rememberClaim(binding)
		return err
	}
	if !refreshed {
		return ErrSessionChanged
	}
	lease = s.newRoleLease(binding, started)
	if !time.Now().Before(lease.expires) {
		s.rememberClaim(binding)
		return ErrSessionChanged
	}
	s.mu.Lock()
	s.roleLeases[roleID] = lease
	s.mu.Unlock()
	return nil
}

// 已确认的代次即使没有有效租期也需交还。零期限只供条件清理，不能授权投递或跳过下次认领。
func (s *Server) rememberClaim(binding RoleBinding) {
	s.mu.Lock()
	s.roleLeases[binding.RoleID] = roleLease{binding: binding}
	s.mu.Unlock()
}

func (s *Server) newRoleLease(binding RoleBinding, started time.Time) roleLease {
	ttl := s.store.RoleLeaseTTL()
	return roleLease{binding: binding, expires: started.Add(ttl), refreshAt: started.Add(ttl / 2)}
}

func (s *Server) roleCurrent(roleID int64, now time.Time) bool {
	s.mu.RLock()
	lease, found := s.roleLeases[roleID]
	s.mu.RUnlock()
	return found && now.Before(lease.expires)
}

// maintainRoles 只遍历本地角色归属；错误不会延长本地有效期，过期后拒绝旧邮箱活动。
func (s *Server) maintainRoles(ctx context.Context, now time.Time) error {
	s.mu.RLock()
	ids := make([]int64, 0, len(s.roleLeases))
	for id := range s.roleLeases {
		ids = append(ids, id)
	}
	s.mu.RUnlock()
	var errs []error
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return errors.Join(errors.Join(errs...), err)
		}
		if err := s.maintainRole(ctx, id, now); err != nil {
			errs = append(errs, fmt.Errorf("role %d: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

func (s *Server) maintainRole(ctx context.Context, roleID int64, now time.Time) (result error) {
	lock := &s.initLocks[uint64(roleID)%initLockShards]
	lock.Lock()
	defer lock.Unlock()
	if s.stopped.Load() {
		return ErrSessionOffline
	}
	s.mu.RLock()
	lease, found := s.roleLeases[roleID]
	count := len(s.roles[roleID])
	s.mu.RUnlock()
	if !found {
		return nil
	}
	if (count == 0 && !s.admissionBusy(roleID)) || !now.Before(lease.expires) {
		_, err := s.store.ReleaseRole(ctx, lease.binding)
		if err != nil && ctx.Err() != nil {
			// 空角色的释放结果未知，不能凭原租期再次放行。已过期的邮箱留给 Stop 退役。
			if count == 0 {
				s.rememberClaim(lease.binding)
			}
			return err
		}
		s.retireRole(lease)
		return err
	}
	if now.Before(lease.refreshAt) {
		return nil
	}
	if renewal := lease.renewal; renewal != nil {
		lock.Unlock()
		select {
		case <-ctx.Done():
			result = ctx.Err()
		case <-renewal.done:
			result = renewal.err
		}
		lock.Lock()
		return result
	}
	renewal := &roleRenewal{done: make(chan struct{})}
	lease.renewal = renewal
	s.mu.Lock()
	s.roleLeases[roleID] = lease
	s.mu.Unlock()
	defer func() { renewal.err = result; close(renewal.done) }()
	started := time.Now()
	lock.Unlock()
	refreshed, err := s.store.RefreshRole(ctx, lease.binding)
	lock.Lock()
	if s.stopped.Load() {
		return ErrSessionOffline
	}
	s.mu.Lock()
	current, found := s.roleLeases[roleID]
	matched := found && current.binding == lease.binding && current.renewal == renewal
	if matched {
		current.renewal = nil
		s.roleLeases[roleID] = current
	}
	s.mu.Unlock()
	if !matched {
		return fmt.Errorf("renewal superseded: %w", ErrSessionChanged)
	}
	if err != nil && ctx.Err() != nil {
		return err
	}
	// 已过期的本地归属不能靠迟到结果复活；新初始化仍需重新申请归属。
	if !time.Now().Before(current.expires) {
		s.retireRole(current)
		return fmt.Errorf("local lease expired during renewal: %w", ErrSessionChanged)
	}
	if err != nil {
		return err
	}
	if !refreshed {
		s.retireRole(lease)
		return fmt.Errorf("stored ownership no longer matches generation %s: %w", lease.binding.Generation, ErrSessionChanged)
	}
	updated := s.newRoleLease(lease.binding, started)
	if !time.Now().Before(updated.expires) {
		s.retireRole(lease)
		return fmt.Errorf("renewal exceeded lease duration: %w", ErrSessionChanged)
	}
	s.mu.Lock()
	s.roleLeases[roleID] = updated
	s.mu.Unlock()
	return nil
}

// retireRole 使归属下所有旧邮箱失效；Redis 精确 Session 记录由自身 TTL 清理。
func (s *Server) retireRole(lease roleLease) {
	s.mu.Lock()
	delete(s.roleLeases, lease.binding.RoleID)
	sessions := make([]*mailboxSession, 0, len(s.roles[lease.binding.RoleID]))
	for session := range s.roles[lease.binding.RoleID] {
		sessions = append(sessions, session)
	}
	s.mu.Unlock()
	for _, session := range sessions {
		session.mu.Lock()
		s.removeLocked(session)
		session.mu.Unlock()
	}
}
