package msgq

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	txlog "github.com/ngnl47/tx/log"
	txmetrics "github.com/ngnl47/tx/metrics"
)

const (
	defaultOfflineTimeout               = 180 * time.Second
	defaultTerminateDeadSessionInterval = 2 * time.Second
	defaultMaxBacklogBytes              = 64 * 1024 * 1024
	initLockShards                      = 64
)

// Server 在本进程维护客户端会话与未确认下行消息。
// Redis 保存角色归属租约和精确会话归属，不保存下行编码载荷。
type Server struct {
	budget                       replayBudget
	startupAdmission             lifecycle.Admission
	instanceID                   string
	store                        SessionStore
	maxBacklogMessages           int
	maxBacklogBytes              int
	offlineTimeout               time.Duration
	terminateDeadSessionInterval time.Duration
	leaseRefreshInterval         time.Duration
	// beforeRestoreSessionLock 仅供包内测试观察 Restore 即将等待会话锁的阶段。
	beforeRestoreSessionLock func()

	startupOpened atomic.Bool
	taskMu        sync.Mutex
	stopTasks     context.CancelFunc
	tasksDone     chan struct{}
	stopped       atomic.Bool

	// 接入控制独立于邮箱初始化锁，等待旧 CID 解绑期间分片锁可供其他操作使用。
	admissionMu    sync.Mutex
	admissions     map[int64]*roleAdmission
	admissionUsers int
	admissionIdle  chan struct{}

	// 初始化锁按角色分片，串行化同角色创建/恢复；目录和邮箱另有各自的锁。
	initLocks [initLockShards]sync.Mutex

	mu         sync.RWMutex
	sessions   map[int64]*mailboxSession
	roles      map[int64]map[*mailboxSession]struct{}
	roleLeases map[int64]roleLease

	topicMu sync.RWMutex
	topics  map[string]map[*mailboxSession]struct{}
}

// ServerOptions 配置会话邮箱服务。
type ServerOptions struct {
	// StartupAdmission 在首次业务请求时检查启动准入；不替代邮箱的排水和停止协议。
	// nil 不附加启动准入检查。
	StartupAdmission lifecycle.Admission
	// InstanceID 是宿主提供的非空运行身份，用于归属记录。
	InstanceID string
	// Store 是必填的共享归属存储，服务借用，不拥有其底层连接。
	Store SessionStore
	// MaxBacklogMessages 为单会话未确认下行条数上限，必须为正。
	MaxBacklogMessages int
	// MaxBacklogBytes 限制每个会话中尚未确认编码载荷的总字节数。零值使用安全默认值。
	MaxBacklogBytes int
	// MaxTotalBacklogBytes 是本实例未确认队列的软预算，每条按载荷加 64 字节计费。
	// 零值关闭。总量尚低于预算时允许一条消息跨线。
	MaxTotalBacklogBytes int64
	// ReplayReclaimWatermark 是主动回收水位；零值关闭，正值必须小于实例预算。
	ReplayReclaimWatermark int64
	// OfflineTimeout 为会话无活动或未确认下行积压的过期期限；零值使用默认值，不接受负值。
	OfflineTimeout time.Duration
	// TerminateDeadSessionInterval 为过期会话清理间隔；零值使用默认值，不接受负值。
	TerminateDeadSessionInterval time.Duration
}

// SessionHeader 唯一标识一次客户端连接。
type SessionHeader struct {
	RoleID       int64
	SessionID    int64
	ConnectionID int64
}

// InitRequest 建立或恢复会话。Restore 会重置发送游标并确认已有 Ack。
type InitRequest struct {
	// Admission 在流接入时声明独占策略；低层 Init 不接受该字段。
	Admission *SessionAdmission
	Header    SessionHeader
	Restore   bool
	Ack       int64
}

// PubResult 返回下行消息序号，供 Agent 写入协议包。
type PubResult struct {
	Seq int64
}

// FetchRequest 从当前会话读取下一条尚未发送的下行消息。
type FetchRequest struct {
	Header SessionHeader
}

// FetchResult 是一条待发送消息及其确认序号。
type FetchResult struct {
	Seq int64
	// Payload 引用 msgq 当前持有的只读数据，调用方不得修改、append、复用或归还该切片。
	Payload []byte
}

// FetchSomeRequest 从当前会话批量读取尚未发送的下行消息。Max 为零时读取当前全部可发送消息。
type FetchSomeRequest struct {
	Header SessionHeader
	Max    int
}

// FetchSomeResult 是一批保持发送顺序的下行消息。
type FetchSomeResult struct {
	Messages []FetchResult
}

// ConfirmRequest 确认客户端已收到指定序号及之前的所有下行消息。
type ConfirmRequest struct {
	Header SessionHeader
	Ack    int64
}

// TouchRequest 记录当前会话活动，并在达到限频阈值时续期 Redis 归属。
type TouchRequest struct {
	Header SessionHeader
}

// TopicRequest 对当前连接管理本机 topic 订阅。
type TopicRequest struct {
	Header SessionHeader
	Topics []string
}

// TopicsResult 返回当前会话的 topic 快照，按字典序排列。
type TopicsResult struct {
	Topics []string
}

// BroadcastTopicRequest 向当前 msgq 实例内订阅 topic 的会话发送 BON 数据。
type BroadcastTopicRequest struct {
	Topic string
	// Payload 从调用开始交给 msgq 只读持有；即使返回错误也可能已被部分邮箱引用，调用方不得修改或复用。
	Payload []byte
}

// BroadcastResult 说明一次本地广播的实际投递结果。
// 远程调用发生传输错误且没有服务端统计时，零值表示结果未知，不表示无人收到。
type BroadcastResult struct {
	Attempted  int
	Delivered  int
	Skipped    int
	Overflowed int
}

// ValidateLimits 检查邮箱容量及回收参数，不需要实例身份、租约或已打开的存储。
func (options ServerOptions) ValidateLimits() error {
	switch {
	case options.MaxBacklogMessages <= 0:
		return errors.New("maxBacklogMessages 必须为正数")
	case options.MaxBacklogBytes < 0 || options.MaxTotalBacklogBytes < 0:
		return errors.New("maxBacklogBytes 和 maxTotalBacklogBytes 不能为负数")
	case options.OfflineTimeout < 0 || options.TerminateDeadSessionInterval < 0:
		return errors.New("邮箱过期时间和回收间隔不能为负数")
	case options.ReplayReclaimWatermark != 0 && (options.ReplayReclaimWatermark < 0 || options.ReplayReclaimWatermark >= options.MaxTotalBacklogBytes):
		return errors.New("replayReclaimWatermark 必须为零或小于 maxTotalBacklogBytes 的正数")
	}
	return nil
}

// NewServer 创建一个有界的进程内会话邮箱。
func NewServer(options ServerOptions) (*Server, error) {
	if !validValue(options.InstanceID) || options.Store == nil || options.ValidateLimits() != nil {
		return nil, ErrInvalidServer
	}
	if options.OfflineTimeout == 0 {
		options.OfflineTimeout = defaultOfflineTimeout
	}
	if options.MaxBacklogBytes == 0 {
		options.MaxBacklogBytes = defaultMaxBacklogBytes
	}
	if options.TerminateDeadSessionInterval == 0 {
		options.TerminateDeadSessionInterval = defaultTerminateDeadSessionInterval
	}
	if options.Store.RoleLeaseTTL() <= 0 {
		return nil, ErrInvalidServer
	}
	var leaseRefreshInterval time.Duration
	if provider, ok := options.Store.(interface{ leaseRefreshInterval() time.Duration }); ok {
		leaseRefreshInterval = provider.leaseRefreshInterval()
	}
	var wake chan struct{}
	if options.ReplayReclaimWatermark != 0 {
		wake = make(chan struct{}, 1)
	}
	return &Server{
		budget:                       replayBudget{limit: options.MaxTotalBacklogBytes, watermark: options.ReplayReclaimWatermark, wake: wake},
		startupAdmission:             options.StartupAdmission,
		instanceID:                   options.InstanceID,
		store:                        options.Store,
		maxBacklogMessages:           options.MaxBacklogMessages,
		maxBacklogBytes:              options.MaxBacklogBytes,
		offlineTimeout:               options.OfflineTimeout,
		terminateDeadSessionInterval: options.TerminateDeadSessionInterval,
		leaseRefreshInterval:         leaseRefreshInterval,
		sessions:                     make(map[int64]*mailboxSession),
		roles:                        make(map[int64]map[*mailboxSession]struct{}),
		roleLeases:                   make(map[int64]roleLease),
		topics:                       make(map[string]map[*mailboxSession]struct{}),
	}, nil
}

// Init 建立新会话，或在相同 SessionID 重连时恢复未确认下行消息。
func (s *Server) Init(ctx context.Context, request InitRequest) error {
	if request.Admission != nil {
		return ErrSessionAdmission
	}
	return s.initMailbox(ctx, request)
}

func (s *Server) initMailbox(ctx context.Context, request InitRequest) error {
	if s == nil {
		return ErrServerNil
	}
	if err := s.checkStartup(); err != nil {
		return err
	}
	if err := request.Header.validateConnection(); err != nil || request.Ack < 0 || (!request.Restore && request.Ack != 0) {
		return ErrInvalidHeader
	}
	initLock := &s.initLocks[uint64(request.Header.RoleID)%initLockShards]
	initLock.Lock()
	defer initLock.Unlock()
	if s.stopped.Load() {
		return ErrSessionOffline
	}
	if err := s.ensureRole(ctx, request); err != nil {
		return err
	}
	if request.Restore {
		previous, found := s.lookup(request.Header.SessionID)
		if !found {
			return ErrSessionOffline
		}
		if previous.roleID != request.Header.RoleID {
			return ErrSessionChanged
		}
	}

	var session *mailboxSession
	var previousConnectionID int64
	if request.Restore {
		current, found := s.lookup(request.Header.SessionID)
		if !found {
			return ErrSessionOffline
		}
		if s.beforeRestoreSessionLock != nil {
			s.beforeRestoreSessionLock()
		}
		current.mu.Lock()
		if !current.active {
			current.mu.Unlock()
			return ErrSessionOffline
		}
		if current.roleID != request.Header.RoleID {
			current.mu.Unlock()
			return ErrSessionChanged
		}
		if err := current.downMsgs.validateAck(request.Ack); err != nil {
			current.mu.Unlock()
			return err
		}
		session = current
		previousConnectionID = current.connectionID
	} else {
		var reserved bool
		session, reserved = s.reserveFresh(request.Header)
		if !reserved {
			return ErrSessionChanged
		}
	}
	binding := SessionBinding{
		RoleID:       request.Header.RoleID,
		SessionID:    request.Header.SessionID,
		ConnectionID: request.Header.ConnectionID,
		InstanceID:   s.instanceID,
	}
	if request.Restore {
		expected := SessionBinding{
			RoleID:       session.roleID,
			SessionID:    session.sessionID,
			ConnectionID: session.connectionID,
			InstanceID:   s.instanceID,
		}
		rebound, err := s.store.Rebind(ctx, expected, binding)
		if err != nil {
			session.mu.Unlock()
			return err
		}
		if !rebound {
			s.removeLocked(session)
			session.mu.Unlock()
			return ErrSessionChanged
		}
	} else {
		created, err := s.store.Create(ctx, binding)
		if err != nil {
			s.abortFreshLocked(session)
			return err
		}
		if !created {
			s.abortFreshLocked(session)
			return ErrSessionChanged
		}
		session.active = true
		s.addRoleLocked(session)
	}
	if !s.roleCurrent(request.Header.RoleID, time.Now()) {
		s.removeLocked(session)
		session.mu.Unlock()
		return ErrSessionChanged
	}
	if !session.active || session.sessionID != request.Header.SessionID {
		session.mu.Unlock()
		return ErrSessionChanged
	}
	now := time.Now()
	session.connectionID = request.Header.ConnectionID
	session.lastActivity = now
	if s.leaseRefreshInterval > 0 {
		session.nextLeaseRefresh = now.Add(s.leaseRefreshInterval)
	}
	if request.Restore {
		session.downMsgs.resetSent()
		if err := s.confirmLocked(&session.downMsgs, request.Ack); err != nil {
			session.mu.Unlock()
			return err
		}
	}
	pending := session.downMsgs.len()
	session.signal()
	session.mu.Unlock()
	logArgs := []any{
		"roleID", request.Header.RoleID,
		"sessionID", request.Header.SessionID,
		"connectionID", request.Header.ConnectionID,
		"restore", request.Restore,
		"downAck", request.Ack,
		"pending", pending,
	}
	if request.Restore {
		logArgs = append(logArgs, "previousConnectionID", previousConnectionID)
	}
	txlog.DebugContext(ctx, "msgq session initialized", logArgs...)
	return nil
}

// PubSession 将数据追加到精确会话的未确认下行队列。
//
// Message 的所有权在调用成功后移交给 msgq：调用方不得再修改、append、复用或归还该切片，直到对应会话关闭或消息被确认。
// 该约束使本地广播可以让多个会话共享同一份已序列化正文；跨进程 gRPC 调用在传输边界自然拥有独立字节副本。
func (s *Server) PubSession(ctx context.Context, sessionID int64, payload []byte) (result PubResult, err error) {
	started := txmetrics.StartMsgQPublish()
	defer func() {
		delivered := 0
		if err == nil {
			delivered = 1
		}
		txmetrics.FinishMsgQPublish(txmetrics.PublishSession, delivered, started, err)
	}()
	if s == nil {
		return PubResult{}, ErrServerNil
	}
	if err := s.checkStartup(); err != nil {
		return PubResult{}, err
	}
	if sessionID <= 0 {
		return PubResult{}, ErrInvalidHeader
	}
	session, found := s.lookup(sessionID)
	if !found {
		return PubResult{}, ErrSessionOffline
	}
	session.mu.Lock()
	if !s.roleCurrent(session.roleID, time.Now()) {
		session.mu.Unlock()
		return PubResult{}, ErrSessionChanged
	}
	if !session.active {
		session.mu.Unlock()
		return PubResult{}, ErrSessionOffline
	}
	seq, accepted := s.enqueueLocked(session, payload)
	if !accepted {
		header := session.header()
		session.mu.Unlock()
		s.finishOverflow(ctx, header)
		return PubResult{}, ErrDownMsgOverflow
	}
	pending := session.downMsgs.len()
	pendingBytes := session.downMsgs.bytes
	header := session.header()
	session.signal()
	session.mu.Unlock()
	if txlog.Default().Enabled(ctx, slog.LevelDebug) {
		txlog.DebugContext(ctx, "msgq downMsg published",
			"roleID", header.RoleID,
			"sessionID", header.SessionID,
			"connectionID", header.ConnectionID,
			"seq", seq,
			"bytes", len(payload),
			"pending", pending,
			"pendingBytes", pendingBytes,
		)
	}
	return PubResult{Seq: seq}, nil
}

// Fetch 返回下一条尚未发送的下行消息；队列为空时等待下行发布或 ctx 结束。
func (s *Server) Fetch(ctx context.Context, request FetchRequest) (FetchResult, error) {
	for {
		session, err := s.touch(ctx, request.Header)
		if err != nil {
			return FetchResult{}, err
		}
		session.mu.Lock()
		current, err := session.checkConnection(request.Header)
		if err != nil {
			session.mu.Unlock()
			s.logStaleConnection(ctx, request.Header, current, err)
			return FetchResult{}, err
		}
		if entry, found := session.downMsgs.dequeue(); found {
			session.mu.Unlock()
			return FetchResult{Seq: entry.seq, Payload: entry.payload}, nil
		}
		notify := session.notify
		session.mu.Unlock()

		select {
		case <-ctx.Done():
			return FetchResult{}, ctx.Err()
		case <-notify:
		}
	}
}

// FetchSome 返回当前可发送的一批消息；队列为空时等待下行发布或 ctx 结束。
func (s *Server) FetchSome(ctx context.Context, request FetchSomeRequest) (FetchSomeResult, error) {
	if request.Max < 0 {
		return FetchSomeResult{}, ErrInvalidHeader
	}
	for {
		session, err := s.touch(ctx, request.Header)
		if err != nil {
			return FetchSomeResult{}, err
		}
		session.mu.Lock()
		current, err := session.checkConnection(request.Header)
		if err != nil {
			session.mu.Unlock()
			s.logStaleConnection(ctx, request.Header, current, err)
			return FetchSomeResult{}, err
		}
		entries := session.downMsgs.dequeueSome(request.Max)
		if len(entries) > 0 {
			messages := make([]FetchResult, len(entries))
			for index, entry := range entries {
				messages[index] = FetchResult{Seq: entry.seq, Payload: entry.payload}
			}
			session.mu.Unlock()
			return FetchSomeResult{Messages: messages}, nil
		}
		notify := session.notify
		session.mu.Unlock()

		select {
		case <-ctx.Done():
			return FetchSomeResult{}, ctx.Err()
		case <-notify:
		}
	}
}

// Confirm 释放指定 Ack 之前的下行消息。
func (s *Server) Confirm(ctx context.Context, request ConfirmRequest) error {
	if request.Ack < 0 {
		return ErrInvalidHeader
	}
	session, err := s.touch(ctx, request.Header)
	if err != nil {
		return err
	}
	session.mu.Lock()
	current, err := session.checkConnection(request.Header)
	if err != nil {
		session.mu.Unlock()
		s.logStaleConnection(ctx, request.Header, current, err)
		return err
	}
	if err := s.confirmLocked(&session.downMsgs, request.Ack); err != nil {
		session.mu.Unlock()
		return err
	}
	pending := session.downMsgs.len()
	pendingBytes := session.downMsgs.bytes
	session.mu.Unlock()
	if txlog.Default().Enabled(ctx, slog.LevelDebug) {
		txlog.DebugContext(ctx, "msgq downMsg confirmed",
			"roleID", request.Header.RoleID,
			"sessionID", request.Header.SessionID,
			"connectionID", request.Header.ConnectionID,
			"ack", request.Ack,
			"pending", pending,
			"pendingBytes", pendingBytes,
		)
	}
	return nil
}

// Touch 仅续期会话 owner，供连接空闲但仍保持在线时调用。
func (s *Server) Touch(ctx context.Context, request TouchRequest) error {
	_, err := s.touch(ctx, request.Header)
	return err
}

// JoinTopics 将当前连接加入本机 topic 索引。
func (s *Server) JoinTopics(ctx context.Context, request TopicRequest) error {
	if err := validateTopics(request.Topics); err != nil {
		return err
	}
	session, err := s.touch(ctx, request.Header)
	if err != nil {
		return err
	}
	session.mu.Lock()
	current, err := session.checkConnection(request.Header)
	if err != nil {
		session.mu.Unlock()
		s.logStaleConnection(ctx, request.Header, current, err)
		return err
	}
	for _, topic := range request.Topics {
		if _, exists := session.topics[topic]; exists {
			continue
		}
		session.topics[topic] = struct{}{}
		s.addTopicLocked(session, topic)
	}
	session.mu.Unlock()
	return nil
}

// LeaveTopics 将当前连接移出本机 topic 索引。
func (s *Server) LeaveTopics(ctx context.Context, request TopicRequest) error {
	if err := validateTopics(request.Topics); err != nil {
		return err
	}
	session, err := s.touch(ctx, request.Header)
	if err != nil {
		return err
	}
	session.mu.Lock()
	current, err := session.checkConnection(request.Header)
	if err != nil {
		session.mu.Unlock()
		s.logStaleConnection(ctx, request.Header, current, err)
		return err
	}
	for _, topic := range request.Topics {
		if _, exists := session.topics[topic]; !exists {
			continue
		}
		delete(session.topics, topic)
		s.removeTopicLocked(session, topic)
	}
	session.mu.Unlock()
	return nil
}

// Topics 返回当前连接已加入的本机 topic 快照。
func (s *Server) Topics(ctx context.Context, request TopicRequest) (TopicsResult, error) {
	session, err := s.touch(ctx, request.Header)
	if err != nil {
		return TopicsResult{}, err
	}
	session.mu.Lock()
	current, err := session.checkConnection(request.Header)
	if err != nil {
		session.mu.Unlock()
		s.logStaleConnection(ctx, request.Header, current, err)
		return TopicsResult{}, err
	}
	topics := make([]string, 0, len(session.topics))
	for topic := range session.topics {
		topics = append(topics, topic)
	}
	session.mu.Unlock()
	sort.Strings(topics)
	return TopicsResult{Topics: topics}, nil
}

// BroadcastTopic 向当前实例内订阅 topic 的会话广播。
// 部分会话队列满时，已成功投递的会话不会回滚，返回值会保留完整统计并返回 ErrDownMsgOverflow。
func (s *Server) BroadcastTopic(ctx context.Context, request BroadcastTopicRequest) (BroadcastResult, error) {
	if s == nil {
		return BroadcastResult{}, ErrServerNil
	}
	if err := s.checkStartup(); err != nil {
		return BroadcastResult{}, err
	}
	if !validValue(request.Topic) {
		return BroadcastResult{}, ErrInvalidTopic
	}
	sessions := s.topicSnapshot(request.Topic)
	return s.broadcastSessions(ctx, sessions, request.Payload)
}

func (s *Server) broadcastSessions(ctx context.Context, sessions []*mailboxSession, payload []byte) (BroadcastResult, error) {
	result := BroadcastResult{Attempted: len(sessions)}
	var overflowed []SessionHeader
	defer func() {
		for _, header := range overflowed {
			s.finishOverflow(ctx, header)
		}
	}()
	for _, session := range sessions {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		session.mu.Lock()
		if !s.roleCurrent(session.roleID, time.Now()) {
			result.Skipped++
			session.mu.Unlock()
			continue
		}
		if !session.active {
			result.Skipped++
			session.mu.Unlock()
			continue
		}
		if _, accepted := s.enqueueLocked(session, payload); !accepted {
			result.Overflowed++
			overflowed = append(overflowed, session.header())
			session.mu.Unlock()
			continue
		}
		session.signal()
		result.Delivered++
		session.mu.Unlock()
	}
	if result.Overflowed > 0 {
		return result, ErrDownMsgOverflow
	}
	return result, nil
}

// TerminateSession 终止当前逻辑会话。只有 Redis 仍保存完全相同 binding 时才会删除 owner。
func (s *Server) TerminateSession(ctx context.Context, header SessionHeader) error {
	if s == nil {
		return ErrServerNil
	}
	if err := header.validateConnection(); err != nil {
		return err
	}
	session, found := s.lookup(header.SessionID)
	if !found {
		return ErrSessionOffline
	}
	session.mu.Lock()
	current, err := session.checkConnection(header)
	if err != nil {
		session.mu.Unlock()
		s.logStaleConnection(ctx, header, current, err)
		return err
	}
	binding := SessionBinding{
		RoleID:       header.RoleID,
		SessionID:    header.SessionID,
		ConnectionID: header.ConnectionID,
		InstanceID:   s.instanceID,
	}
	removed, err := s.terminateSessionLocked(ctx, session, binding)
	session.mu.Unlock()
	if err != nil {
		return err
	}
	if !removed {
		return ErrSessionChanged
	}
	return nil
}

// SessionCount 返回本地 SID 目录条目数，包含初始化期间的预登记和短断保留的会话。
func (s *Server) SessionCount() int {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.sessions)
}

// BacklogSnapshot 逐个锁定邮箱，汇总已激活会话数、未确认消息条数和编码载荷字节数。
// 供专项取证使用，遍历期间其他会话仍可变化。常规监控使用 SessionCount 和 ReplayBudgetUsed。
func (s *Server) BacklogSnapshot() (sessions, messages, bytes int) {
	if s == nil {
		return 0, 0, 0
	}
	for _, session := range s.sessionSnapshot() {
		session.mu.Lock()
		if session.active {
			sessions++
			messages += session.downMsgs.len()
			bytes += session.downMsgs.bytes
		}
		session.mu.Unlock()
	}
	return sessions, messages, bytes
}

// TerminateDeadSessions 终止超过 OfflineTimeout 未产生客户端会话活动的本地 Session。
// 常规解绑失败仍按原过期语义移除。维护被取消时，未确认的 SID 留给下一轮或 Stop 处理。
func (s *Server) TerminateDeadSessions(ctx context.Context, now time.Time) (int, error) {
	if s == nil {
		return 0, ErrServerNil
	}
	if ctx == nil {
		return 0, ErrLifecycleNil
	}
	if now.IsZero() {
		now = time.Now()
	}
	sessions := s.sessionSnapshot()
	removed := 0
	var errs []error
	for _, session := range sessions {
		if err := ctx.Err(); err != nil {
			return removed, errors.Join(errors.Join(errs...), err)
		}
		session.mu.Lock()
		activityExpired := now.Sub(session.lastActivity) >= s.offlineTimeout
		backlogExpired := session.downMsgs.expired(now, s.offlineTimeout)
		expired := activityExpired || backlogExpired
		if !session.active || !expired {
			session.mu.Unlock()
			continue
		}
		binding := SessionBinding{
			RoleID:       session.roleID,
			SessionID:    session.sessionID,
			ConnectionID: session.connectionID,
			InstanceID:   s.instanceID,
		}
		_, err := s.store.Unbind(ctx, binding)
		if err != nil && ctx.Err() != nil {
			session.mu.Unlock()
			return removed, errors.Join(errors.Join(errs...), err)
		}
		s.removeLocked(session)
		session.mu.Unlock()
		removed++
		txlog.DebugContext(ctx, "msgq dead session terminated",
			"roleID", binding.RoleID,
			"sessionID", binding.SessionID,
			"connectionID", binding.ConnectionID,
			"instanceID", binding.InstanceID,
			"activityExpired", activityExpired,
			"backlogExpired", backlogExpired,
		)
		if err != nil {
			txlog.ErrorContext(ctx, "msgq terminate dead session unbind failed",
				"roleID", binding.RoleID,
				"sessionID", binding.SessionID,
				"connectionID", binding.ConnectionID,
				"instanceID", binding.InstanceID,
				"err", err,
			)
			errs = append(errs, err)
		}
	}
	if err := s.maintainRoles(ctx, now); err != nil {
		errs = append(errs, err)
	}
	return removed, errors.Join(errs...)
}

// Start 登记会话维护任务。启用水位时，独立回收协程与租约维护共用关闭屏障。
func (s *Server) Start(tasks waitGroupContext) error {
	if s == nil {
		return ErrServerNil
	}
	if tasks == nil {
		return ErrLifecycleNil
	}
	s.taskMu.Lock()
	defer s.taskMu.Unlock()
	if s.stopped.Load() {
		return ErrSessionOffline
	}
	if s.tasksDone != nil {
		return ErrDeadSessionTerminatorRunning
	}
	done := make(chan struct{})
	err := tasks.Go(func(taskCtx context.Context) {
		defer func() {
			s.taskMu.Lock()
			defer s.taskMu.Unlock()
			close(done)
			s.tasksDone = nil
			s.stopTasks = nil
		}()
		ctx, cancel := context.WithCancel(taskCtx)
		s.taskMu.Lock()
		s.stopTasks = cancel
		if s.stopped.Load() {
			cancel()
		}
		s.taskMu.Unlock()
		var workers sync.WaitGroup
		defer func() {
			cancel()
			workers.Wait()
		}()
		if s.budget.wake != nil {
			workers.Go(func() { s.runReplayReclaimer(ctx) })
		}
		ticker := time.NewTicker(s.terminateDeadSessionInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				if _, err := s.TerminateDeadSessions(ctx, now); err != nil && ctx.Err() == nil {
					txlog.ErrorContext(ctx, "msgq terminate dead sessions failed", "err", err)
				}
			}
		}
	})
	if err != nil {
		return err
	}
	s.tasksDone = done
	return nil
}

// reserveFresh 在返回成功时保持新 session.mu 锁定，直到 Init 完成或回滚。
func (s *Server) reserveFresh(header SessionHeader) (*mailboxSession, bool) {
	session := newMailboxSession(header)
	session.active = false
	session.mu.Lock()
	s.mu.Lock()
	if _, found := s.sessions[header.SessionID]; found {
		s.mu.Unlock()
		session.mu.Unlock()
		return nil, false
	}
	s.sessions[header.SessionID] = session
	s.mu.Unlock()
	return session, true
}

func (s *Server) abortFreshLocked(session *mailboxSession) {
	s.removeLocked(session)
	session.mu.Unlock()
}

func (s *Server) lookup(sessionID int64) (*mailboxSession, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	session, found := s.sessions[sessionID]
	return session, found
}

// LocalSessionHeaders 返回本实例有效逻辑会话的身份快照，包含短断但未终止的 SID。
// 不查询远端归属，不续期；快照不授予接入权限，发布和订阅变更仍校验具体 SID/CID。
// 用于 Gate 本地批量选择收件人，不允许把旧 UID 再解析成另一个新 SID 后投递。
func (s *Server) LocalSessionHeaders() []SessionHeader {
	sessions := s.sessionSnapshot()
	headers := make([]SessionHeader, 0, len(sessions))
	for _, session := range sessions {
		session.mu.Lock()
		if session.active && s.roleCurrent(session.roleID, time.Now()) {
			headers = append(headers, session.header())
		}
		session.mu.Unlock()
	}
	return headers
}

func (s *Server) sessionSnapshot() []*mailboxSession {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sessions := make([]*mailboxSession, 0, len(s.sessions))
	for _, session := range s.sessions {
		sessions = append(sessions, session)
	}
	return sessions
}

func (s *Server) removeLocked(session *mailboxSession) {
	s.mu.Lock()
	if s.sessions[session.sessionID] == session {
		delete(s.sessions, session.sessionID)
	}
	if sessions := s.roles[session.roleID]; sessions != nil {
		delete(sessions, session)
		if len(sessions) == 0 {
			delete(s.roles, session.roleID)
		}
	}
	s.mu.Unlock()
	session.active = false
	charge := session.downMsgs.charge()
	session.downMsgs = downMsgQueue{}
	s.releaseCharge(charge)
	s.removeSessionTopicsLocked(session)
	if session.ended != nil {
		close(session.ended)
		session.ended = nil
	}
	session.signal()
}

// terminateSessionLocked 必须在持有 session.mu 时调用。
func (s *Server) terminateSessionLocked(ctx context.Context, session *mailboxSession, binding SessionBinding) (bool, error) {
	removed, err := s.store.Unbind(ctx, binding)
	s.removeLocked(session)
	return removed, err
}

func (s *Server) addTopicLocked(session *mailboxSession, topic string) {
	s.topicMu.Lock()
	defer s.topicMu.Unlock()
	sessions := s.topics[topic]
	if sessions == nil {
		sessions = make(map[*mailboxSession]struct{})
		s.topics[topic] = sessions
	}
	sessions[session] = struct{}{}
}

func (s *Server) removeTopicLocked(session *mailboxSession, topic string) {
	s.topicMu.Lock()
	defer s.topicMu.Unlock()
	sessions := s.topics[topic]
	if sessions == nil {
		return
	}
	delete(sessions, session)
	if len(sessions) == 0 {
		delete(s.topics, topic)
	}
}

func (s *Server) removeSessionTopicsLocked(session *mailboxSession) {
	for topic := range session.topics {
		s.removeTopicLocked(session, topic)
	}
	clear(session.topics)
}

func (s *Server) topicSnapshot(topic string) []*mailboxSession {
	s.topicMu.RLock()
	defer s.topicMu.RUnlock()
	sessions := s.topics[topic]
	result := make([]*mailboxSession, 0, len(sessions))
	for session := range sessions {
		result = append(result, session)
	}
	return result
}

func (s *Server) touch(ctx context.Context, header SessionHeader) (*mailboxSession, error) {
	if s == nil {
		return nil, ErrServerNil
	}
	if err := s.checkStartup(); err != nil {
		return nil, err
	}
	if err := header.validateConnection(); err != nil {
		return nil, err
	}
	session, found := s.lookup(header.SessionID)
	if !found {
		return nil, ErrSessionOffline
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		session.mu.Lock()
		current, err := session.checkConnection(header)
		if err != nil {
			session.mu.Unlock()
			s.logStaleConnection(ctx, header, current, err)
			return nil, err
		}
		if !s.roleCurrent(header.RoleID, time.Now()) {
			session.mu.Unlock()
			return nil, ErrSessionChanged
		}
		now := time.Now()
		if s.leaseRefreshInterval > 0 && now.Before(session.nextLeaseRefresh) {
			session.lastActivity = now
			session.mu.Unlock()
			return session, nil
		}
		if pending := session.renewal; pending != nil {
			session.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-pending:
				continue
			}
		}
		pending := make(chan struct{})
		session.renewal = pending
		session.mu.Unlock()

		// 网络等待不占用队列锁；同邮箱到期活动合并等待，恢复和下行仍可继续。
		refreshed, refreshErr := s.store.Refresh(ctx, SessionBinding{
			RoleID: header.RoleID, SessionID: header.SessionID,
			ConnectionID: header.ConnectionID, InstanceID: s.instanceID,
		})

		session.mu.Lock()
		session.renewal = nil
		close(pending)
		// 旧连接的续期结果不能改变重连后的活动时间，也不能删除新连接。
		current, err = session.checkConnection(header)
		if err != nil {
			session.mu.Unlock()
			s.logStaleConnection(ctx, header, current, err)
			return nil, err
		}
		if !s.roleCurrent(header.RoleID, time.Now()) {
			session.mu.Unlock()
			return nil, ErrSessionChanged
		}
		if refreshErr != nil {
			session.mu.Unlock()
			return nil, refreshErr
		}
		if !refreshed {
			s.removeLocked(session)
			session.mu.Unlock()
			return nil, ErrSessionChanged
		}
		session.lastActivity = now
		if s.leaseRefreshInterval > 0 {
			session.nextLeaseRefresh = now.Add(s.leaseRefreshInterval)
		}
		session.mu.Unlock()
		return session, nil
	}
}

func (h SessionHeader) validateConnection() error {
	if h.RoleID <= 0 || h.SessionID <= 0 || h.ConnectionID <= 0 {
		return ErrInvalidHeader
	}
	return nil
}

// logStaleConnection 在释放 session.mu 后记录被栅栏拒绝的新旧连接身份。
func (s *Server) logStaleConnection(ctx context.Context, requested, current SessionHeader, err error) {
	if !errors.Is(err, ErrSessionChanged) || !txlog.Default().Enabled(ctx, slog.LevelDebug) {
		return
	}
	txlog.DebugContext(ctx, "msgq stale connection rejected",
		"roleID", requested.RoleID,
		"sessionID", requested.SessionID,
		"connectionID", requested.ConnectionID,
		"currentSessionID", current.SessionID,
		"currentConnectionID", current.ConnectionID,
		"instanceID", s.instanceID,
	)
}

type mailboxSession struct {
	roleID    int64
	sessionID int64
	notify    chan struct{}

	mu               sync.Mutex
	connectionID     int64
	active           bool
	ended            chan struct{} // 按需创建；本地邮箱移除后关闭，短断和换 CID 不改变。
	lastActivity     time.Time
	nextLeaseRefresh time.Time
	renewal          chan struct{} // 关闭后唤醒等待续期的活动。
	downMsgs         downMsgQueue
	topics           map[string]struct{}
}

func newMailboxSession(header SessionHeader) *mailboxSession {
	return &mailboxSession{
		roleID:       header.RoleID,
		sessionID:    header.SessionID,
		connectionID: header.ConnectionID,
		active:       true,
		lastActivity: time.Now(),
		notify:       make(chan struct{}, 1),
		topics:       make(map[string]struct{}),
	}
}

func (s *mailboxSession) requireConnection(header SessionHeader) error {
	if !s.active {
		return ErrSessionOffline
	}
	if s.roleID != header.RoleID || s.sessionID != header.SessionID || s.connectionID != header.ConnectionID {
		return ErrSessionChanged
	}
	return nil
}

// checkConnection 必须在持有 s.mu 时调用；发生错误时返回当前身份供解锁后记录。
func (s *mailboxSession) checkConnection(header SessionHeader) (SessionHeader, error) {
	err := s.requireConnection(header)
	if err == nil {
		return SessionHeader{}, nil
	}
	return s.header(), err
}

func (s *mailboxSession) signal() {
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *mailboxSession) header() SessionHeader {
	return SessionHeader{RoleID: s.roleID, SessionID: s.sessionID, ConnectionID: s.connectionID}
}

type downMsgEntry struct {
	seq       int64
	payload   []byte
	createdAt time.Time
}

type downMsgQueue struct {
	entries      []downMsgEntry
	head         int
	sent         int
	nextSeq      int64
	sentSeq      int64
	confirmedSeq int64
	bytes        int
}

func (q *downMsgQueue) enqueue(payload []byte) int64 {
	q.nextSeq++
	q.entries = append(q.entries, downMsgEntry{seq: q.nextSeq, payload: payload, createdAt: time.Now()})
	q.bytes += len(payload)
	return q.nextSeq
}

func (q *downMsgQueue) dequeue() (downMsgEntry, bool) {
	if q.sent >= len(q.entries) {
		return downMsgEntry{}, false
	}
	entry := q.entries[q.sent]
	q.sent++
	q.sentSeq = entry.seq
	return entry, true
}

func (q *downMsgQueue) dequeueSome(max int) []downMsgEntry {
	available := len(q.entries) - q.sent
	if available <= 0 {
		return nil
	}
	if max > 0 && available > max {
		available = max
	}
	entries := q.entries[q.sent : q.sent+available]
	q.sent += available
	q.sentSeq = entries[len(entries)-1].seq
	return entries
}

func (q *downMsgQueue) resetSent() {
	q.sent = q.head
}

func (q *downMsgQueue) validateAck(ack int64) error {
	if ack < q.confirmedSeq || ack > q.sentSeq {
		return ErrDownMsgAcknowledgement
	}
	return nil
}

func (q *downMsgQueue) confirm(ack int64) error {
	if err := q.validateAck(ack); err != nil {
		return err
	}
	q.confirmedSeq = ack
	cut := q.head
	for cut < len(q.entries) && q.entries[cut].seq <= ack {
		q.bytes -= len(q.entries[cut].payload)
		q.entries[cut] = downMsgEntry{}
		cut++
	}
	if cut == q.head {
		return nil
	}
	q.head = cut
	if q.sent < q.head {
		q.sent = q.head
	}
	q.compactStorage()
	return nil
}

func (q *downMsgQueue) len() int {
	return len(q.entries) - q.head
}

func (q *downMsgQueue) exceeds(maxMessages, maxBytes int, payload []byte) bool {
	return q.len() >= maxMessages || len(payload) > maxBytes-q.bytes
}

func (q *downMsgQueue) expired(now time.Time, ttl time.Duration) bool {
	return q.len() > 0 && now.Sub(q.entries[q.head].createdAt) >= ttl
}

func (q *downMsgQueue) compactStorage() {
	pending := q.len()
	if pending == 0 {
		q.entries = nil
		q.head = 0
		q.sent = 0
		return
	}
	if q.head < 64 || q.head*2 < len(q.entries) {
		return
	}
	entries := make([]downMsgEntry, pending, pending*2)
	copy(entries, q.entries[q.head:])
	q.entries = entries
	q.sent -= q.head
	q.head = 0
}

func validateTopics(topics []string) error {
	if len(topics) == 0 {
		return ErrInvalidTopic
	}
	for _, topic := range topics {
		if !validValue(topic) {
			return ErrInvalidTopic
		}
	}
	return nil
}

type waitGroupContext interface {
	context.Context
	Go(func(context.Context)) error
}
