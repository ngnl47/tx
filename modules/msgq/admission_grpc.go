package msgq

import (
	"context"

	"github.com/ngnl47/tx/internal/transport/grpctarget"
	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
)

func (s *sessionControlService) TerminateLogicalSession(ctx context.Context, r *msgqpb.LogicalSessionRequest) (*msgqpb.Empty, error) {
	if !grpctarget.Matches(ctx, s.mailbox.instanceID) {
		return nil, mailboxStatusError(ErrRouteUnavailable)
	}
	if err := s.mailbox.TerminateLogicalSession(ctx, r.GetRoleId(), r.GetSessionId()); err != nil {
		return nil, mailboxStatusError(err)
	}
	return &msgqpb.Empty{}, nil
}
