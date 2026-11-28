package msgq

// SessionDone 返回本地逻辑邮箱的结束信号，不创建或续期会话、不查询远端归属。
// 同一 SID 在短断和换 CID 后沿用同一信号；退出、过期、淘汰或 Stop 移除邮箱时关闭。
// 注册时邮箱已经不存在或尚未接纳，返回 ErrSessionOffline；与移除并发时要么返回该错误，
// 要么取得最终会关闭的信号。调用方只能观察，不得尝试关闭它。
//
// 信号关闭表示本地积压、预算和订阅已清理，不表示 Redis 解绑成功、物理连接关闭或外部收尾完成。
// 需要释放额外资源的所有者自行观察，并在关闭依赖前等待其清理工作结束、处理清理错误。
func (s *Server) SessionDone(sessionID int64) (<-chan struct{}, error) {
	if s == nil {
		return nil, ErrServerNil
	}
	session, found := s.lookup(sessionID)
	if !found {
		return nil, ErrSessionOffline
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	if !session.active {
		return nil, ErrSessionOffline
	}
	if session.ended == nil {
		session.ended = make(chan struct{})
	}
	return session.ended, nil
}
