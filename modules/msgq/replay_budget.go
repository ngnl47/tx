package msgq

import (
	"context"
	"errors"
	"sync/atomic"

	txlog "github.com/ngnl47/tx/log"
	txmetrics "github.com/ngnl47/tx/metrics"
)

// 这是每条记录的固定预算单位，包含队列元数据的余量，不用于推算堆内存。
const replayEntryCharge int64 = 64

type replayBudget struct {
	limit, watermark int64
	wake             chan struct{}

	used atomic.Int64
}

func (b *replayBudget) admit(size int) bool {
	if b.limit == 0 {
		return true
	}
	charge := int64(size) + replayEntryCharge
	after := b.used.Add(charge)
	if after-charge < b.limit {
		if b.wake != nil && after > b.watermark {
			select {
			case b.wake <- struct{}{}:
			default:
			}
		}
		return true
	}
	b.used.Add(-charge)
	return false
}

func (q *downMsgQueue) charge() int64 { return int64(q.bytes) + int64(q.len())*replayEntryCharge }

func (s *Server) releaseCharge(n int64) {
	if s.budget.limit != 0 && n != 0 {
		s.budget.used.Add(-n)
	}
}

// ReplayBudgetUsed 返回本实例未确认队列已占用的计费字节数。
func (s *Server) ReplayBudgetUsed() int64 { return s.budget.used.Load() }

// 调用方持有邮箱锁。容量不足时就地退休，释放锁后按原绑定做外部清理。
func (s *Server) enqueueLocked(session *mailboxSession, payload []byte) (int64, bool) {
	q := &session.downMsgs
	if q.exceeds(s.maxBacklogMessages, s.maxBacklogBytes, payload) || !s.budget.admit(len(payload)) {
		s.removeLocked(session)
		return 0, false
	}
	return q.enqueue(payload), true
}

func (s *Server) confirmLocked(q *downMsgQueue, ack int64) error {
	before := q.charge()
	if err := q.confirm(ack); err != nil {
		return err
	}
	s.releaseCharge(before - q.charge())
	return nil
}

func (s *Server) finishOverflow(ctx context.Context, header SessionHeader) {
	// 业务发布取消也不能撤销已经作出的本地淘汰。按精确 CID 撤销在线接入。
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), mailboxControlTimeout)
	defer cancel()
	txlog.WarnContext(cleanup, "msgq session evicted", "roleID", header.RoleID, "sessionID", header.SessionID,
		"connectionID", header.ConnectionID, "instanceID", s.instanceID, "reason", "backlog_overflow")
	// 等待在途 Open 登记其接入。即使这期间已有新 SID，也只关闭捕获的旧连接。
	finish, err := s.beginAdmission(cleanup, header.RoleID)
	if err == nil {
		defer finish()
		err = s.revokeAttachment(cleanup, header)
		if errors.Is(err, ErrRouteUnavailable) {
			// 短断与低层 Init 都可能没有本地接入；仍需按旧 SID 收尾其许可。
			err = nil
		}
		if _, managed := s.store.(AdmissionStore); managed && err == nil {
			err = s.terminateLogicalSession(cleanup, header.RoleID, header.SessionID)
		}
	}
	if err != nil && !errors.Is(err, ErrSessionOffline) {
		txlog.WarnContext(cleanup, "Gate 关闭溢出接入失败", "sid", header.SessionID, "err", err)
	}
	_, err = s.store.Unbind(cleanup, SessionBinding{RoleID: header.RoleID, SessionID: header.SessionID, ConnectionID: header.ConnectionID, InstanceID: s.instanceID})
	if err != nil {
		txlog.ErrorContext(cleanup, "Gate 解除溢出会话绑定失败", "sid", header.SessionID, "err", err)
	}
}

// 每个启用水位的 Gate 只有一个回收任务，入队只投递可合并的唤醒信号。
func (s *Server) runReplayReclaimer(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.budget.wake:
		}
		for ctx.Err() == nil && s.budget.used.Load() > s.budget.watermark {
			candidate, charge := s.largestReplayBacklog()
			if candidate == nil {
				break
			}
			s.reclaimReplayBacklog(ctx, candidate, charge)
		}
	}
}

// 各邮箱分别取样，复用现有 SID 目录，扫描时仅持有一个邮箱锁。
func (s *Server) largestReplayBacklog() (*mailboxSession, int64) {
	var candidate *mailboxSession
	var largest int64
	for _, session := range s.sessionSnapshot() {
		session.mu.Lock()
		charge := session.downMsgs.charge()
		if session.active && charge > largest {
			candidate, largest = session, charge
		}
		session.mu.Unlock()
	}
	return candidate, largest
}

// Ack 可能发生在扫描与淘汰之间。总量回落则取消，候选积压减少则重新选取。
func (s *Server) reclaimReplayBacklog(ctx context.Context, candidate *mailboxSession, observed int64) {
	candidate.mu.Lock()
	if !candidate.active || candidate.downMsgs.charge() < observed || ctx.Err() != nil || s.budget.used.Load() <= s.budget.watermark {
		candidate.mu.Unlock()
		return
	}
	header := candidate.header()
	s.removeLocked(candidate)
	txmetrics.RecordReplayReclaim()
	candidate.mu.Unlock()
	s.finishOverflow(ctx, header)
}
