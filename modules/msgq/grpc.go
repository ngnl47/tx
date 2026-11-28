package msgq

import (
	"context"
	"errors"
	"fmt"

	"github.com/ngnl47/tx/lifecycle"

	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RegisterSessionControlService 只发布已有会话控制端点；下行、订阅和回放由 Due Gate 与本地邮箱完成。
func RegisterSessionControlService(registrar grpc.ServiceRegistrar, mailbox *Server) error {
	if registrar == nil || mailbox == nil {
		return ErrServerNil
	}
	msgqpb.RegisterSessionControlServiceServer(registrar, &sessionControlService{mailbox: mailbox})
	return nil
}

type sessionControlService struct {
	msgqpb.UnimplementedSessionControlServiceServer
	mailbox *Server
}

func emptyResponse(err error) (*msgqpb.Empty, error) {
	if err != nil {
		return nil, mailboxStatusError(err)
	}
	return &msgqpb.Empty{}, nil
}

func headerFromProto(header *msgqpb.SessionHeader) SessionHeader {
	if header == nil {
		return SessionHeader{}
	}
	return SessionHeader{RoleID: header.GetRoleId(), SessionID: header.GetSessionId(), ConnectionID: header.GetConnectionId()}
}

func mailboxStatusError(err error) error {
	if err == nil {
		return nil
	}
	// Send/Header 等 gRPC 边界已经编码的错误保持原状态，不能再次映射为 Internal。
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, err.Error())
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, err.Error())
	}
	switch {
	case errors.Is(err, ErrInvalidSession), errors.Is(err, ErrInvalidHeader), errors.Is(err, ErrDownMsgAcknowledgement), errors.Is(err, ErrInvalidTopic):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, ErrSessionOccupied):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, ErrSessionAdmission):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, ErrSessionOffline):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, ErrRoleBindingChanged):
		st, _ := status.New(codes.Aborted, err.Error()).WithDetails(&errdetails.ErrorInfo{Reason: "ROLE_BINDING_CHANGED", Domain: "tx.msgq"})
		return st.Err()
	case errors.Is(err, ErrSessionChanged):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, ErrDownMsgOverflow):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, ErrRouteUnavailable), errors.Is(err, lifecycle.ErrNotReady):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, ErrServerNil), errors.Is(err, ErrSessionStoreNil), errors.Is(err, ErrLifecycleNil):
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		return status.Error(codes.Internal, fmt.Sprintf("msgq request failed: %v", err))
	}
}

func mailboxClientError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	switch status.Code(err) {
	case codes.Canceled:
		return context.Canceled
	case codes.DeadlineExceeded:
		return context.DeadlineExceeded
	case codes.InvalidArgument:
		return fmt.Errorf("%w: %v", ErrInvalidHeader, err)
	case codes.AlreadyExists:
		return fmt.Errorf("%w: %v", ErrSessionOccupied, err)
	case codes.PermissionDenied:
		return fmt.Errorf("%w: %v", ErrSessionAdmission, err)
	case codes.NotFound:
		return fmt.Errorf("%w: %v", ErrSessionOffline, err)
	case codes.Aborted:
		for _, detail := range status.Convert(err).Details() {
			if info, ok := detail.(*errdetails.ErrorInfo); ok && info.Domain == "tx.msgq" && info.Reason == "ROLE_BINDING_CHANGED" {
				return fmt.Errorf("%w: %v", ErrRoleBindingChanged, err)
			}
		}
		return fmt.Errorf("%w: %v", ErrSessionChanged, err)
	case codes.ResourceExhausted:
		return fmt.Errorf("%w: %v", ErrDownMsgOverflow, err)
	case codes.Unavailable:
		return fmt.Errorf("%w: %v", ErrRouteUnavailable, err)
	default:
		return err
	}
}
