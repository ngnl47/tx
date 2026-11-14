package agent

import "context"

// selectRole 只持有当前连接。每次请求结束后先释放业务准入，再等待下一帧。
func (s *Server) selectRole(ctx context.Context, transport Transport, ticket []byte) (RoleSelection, error) {
	commands, err := s.accountAccess(ctx, ticket)
	if err != nil {
		return RoleSelection{}, err
	}
	if commands == nil {
		return RoleSelection{}, ErrInvalidIdentity
	}
	if err := transport.Write(ctx, Frame{Kind: FrameAccountReady}); err != nil {
		return RoleSelection{}, err
	}
	for {
		frame, err := transport.Read(ctx)
		if err != nil {
			return RoleSelection{}, err
		}
		if frame.Kind != FrameAccountRequest || !frame.validAccountFrame() {
			return RoleSelection{}, ErrInvalidFrame
		}
		reply, selected, err := s.handleAccountCommand(ctx, commands, frame.Payload)
		if err != nil {
			return RoleSelection{}, err
		}
		if selected != nil {
			if len(selected.RecoveryCredential) == 0 || len(reply) != 0 {
				return RoleSelection{}, ErrInvalidIdentity
			}
			return *selected, nil
		}
		if len(reply) == 0 {
			return RoleSelection{}, ErrInvalidFrame
		}
		if err := transport.Write(ctx, Frame{Kind: FrameAccountResult, Payload: reply}); err != nil {
			return RoleSelection{}, err
		}
	}
}

// 准入计数覆盖一次已接纳的账号请求，包括应用回调异常退出时的清理。
func (s *Server) handleAccountCommand(ctx context.Context, commands AccountCommands, payload []byte) ([]byte, *RoleSelection, error) {
	if s.admission != nil {
		done, err := s.admission.Enter()
		if err != nil {
			return nil, nil, err
		}
		defer done()
	}
	return commands(ctx, payload)
}
