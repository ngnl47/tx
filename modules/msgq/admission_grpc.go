package msgq

import (
	"context"
	"time"

	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
)

func (s *sessionControlService) TerminateLogicalSession(ctx context.Context, r *msgqpb.LogicalSessionRequest) (*msgqpb.Empty, error) {
	return emptyResponse(s.mailbox.TerminateLogicalSession(ctx, r.GetRoleId(), r.GetSessionId()))
}
func (c *grpcSessionControlConnection) TerminateLogicalSession(ctx context.Context, roleID, sessionID int64) error {
	_, err := c.client.TerminateLogicalSession(ctx, &msgqpb.LogicalSessionRequest{RoleId: roleID, SessionId: sessionID})
	return mailboxClientError(err)
}
func (s *sessionControlService) InspectSession(ctx context.Context, r *msgqpb.InspectSessionRequest) (*msgqpb.AdmissionRecord, error) {
	record, err := s.mailbox.InspectSession(ctx, r.GetRoleId())
	if err != nil {
		return nil, mailboxStatusError(err)
	}
	return &msgqpb.AdmissionRecord{SessionId: record.SessionID, TicketOrder: record.TicketOrder, Header: headerToProto(record.Header), Ready: record.Ready, Attached: record.Attached, ExpiresAtUnixMilli: record.ExpiresAt.UnixMilli()}, nil
}
func (c *grpcSessionControlConnection) InspectSession(ctx context.Context, roleID int64) (AdmissionRecord, error) {
	record, err := c.client.InspectSession(ctx, &msgqpb.InspectSessionRequest{RoleId: roleID})
	if err != nil {
		return AdmissionRecord{}, mailboxClientError(err)
	}
	return AdmissionRecord{SessionID: record.GetSessionId(), TicketOrder: record.GetTicketOrder(), Header: headerFromProto(record.GetHeader()), Ready: record.GetReady(), Attached: record.GetAttached(), ExpiresAt: time.UnixMilli(record.GetExpiresAtUnixMilli())}, nil
}
