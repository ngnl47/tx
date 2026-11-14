package agent

import (
	"context"
	"testing"
	"time"

	"github.com/ngnl47/tx/modules/msgq"
	"github.com/ngnl47/tx/protocol"
)

func TestAccountCommandsPrecedeMailboxAdmission(t *testing.T) {
	client := &pendingAdmissionClient{streamOnlySessionClient: streamOnlySessionClient{down: make(chan msgq.FetchResult)}, entered: make(chan struct{}), release: make(chan struct{})}
	entered := make(chan Identity, 1)
	server, err := NewServer(ServerOptions{
		AccountAccess: func(_ context.Context, token []byte) (AccountCommands, error) {
			if string(token) != "ticket" {
				t.Error("账号票据未传递")
			}
			return func(ctx context.Context, payload []byte) ([]byte, *RoleSelection, error) {
				switch string(payload) {
				case "create":
					return []byte("created"), nil, nil
				case "select":
					return nil, &RoleSelection{AuthResult: AuthResult{SessionPrincipal: protocol.SessionPrincipal{RoleID: 1, SessionID: 2}}, RecoveryCredential: []byte("recover"), Enter: func(_ context.Context, id Identity) error { entered <- id; return nil }}, nil
				default:
					return nil, nil, ErrInvalidFrame
				}
			}, nil
		},
		IdentityResolver: IdentityResolverFunc(func(context.Context, AuthRequest) (AuthResult, error) {
			t.Error("账号接入走了恢复入口")
			return AuthResult{}, ErrInvalidIdentity
		}),
		Dispatcher: DispatchFunc(func(context.Context, DispatchRequest) error { t.Error("建角进入了普通角色分发"); return nil }),
		Sessions:   sessionControlRouter{client: client},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	transport := newInitializingSessionTransport()
	finished := make(chan error, 1)
	go func() { finished <- server.Serve(ctx, transport) }()
	read := func() Frame {
		t.Helper()
		select {
		case frame := <-transport.writes:
			return frame
		case err := <-finished:
			t.Fatalf("提前退出: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return Frame{}
	}
	if f := read(); f.Kind != FrameAccountReady {
		t.Fatal(f)
	}
	transport.reads <- Frame{Kind: FrameAccountRequest, Payload: []byte("create")}
	if f := read(); f.Kind != FrameAccountResult || string(f.Payload) != "created" {
		t.Fatal(f)
	}
	select {
	case <-client.entered:
		t.Fatal("未选角时打开了邮箱")
	default:
	}
	transport.reads <- Frame{Kind: FrameAccountRequest, Payload: []byte("select")}
	select {
	case <-client.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case f := <-transport.writes:
		t.Fatalf("接纳前返回凭据: %+v", f)
	default:
	}
	close(client.release)
	if f := read(); f.Kind != FrameReady || string(f.Payload) != "recover" {
		t.Fatal(f)
	}
	select {
	case id := <-entered:
		if id.RoleID != 1 || id.SessionID != 2 || id.ConnectionID <= 0 {
			t.Fatal(id)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	<-finished
}
