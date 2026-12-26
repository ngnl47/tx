package handshake

import (
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/ngnl47/tx/internal/transport"
)

type testSigner struct {
	key []byte
}

func (s *testSigner) Sign(data []byte) ([]byte, error) {
	mac := hmac.New(sha256.New, s.key)
	_, _ = mac.Write(data)

	return mac.Sum(nil), nil
}

func (s *testSigner) Verify(data []byte, signature []byte) (bool, error) {
	mac := hmac.New(sha256.New, s.key)
	_, _ = mac.Write(data)

	return hmac.Equal(mac.Sum(nil), signature), nil
}

func newTestSignerPair() (Signer, Signer) {
	signer := &testSigner{key: []byte("client-handshake-test-key")}

	return signer, signer
}

func establishSession(t testing.TB, suite Suite) (*Session, *Session) {
	t.Helper()

	signer, verifier := newTestSignerPair()

	server := NewServer(signer, suite)
	client := NewClient(verifier, suite)

	hello, err := client.Hello()
	if err != nil {
		t.Fatalf("client hello failed: %v", err)
	}

	pending, serverHello, err := server.Accept(hello)
	if err != nil {
		t.Fatalf("server accept failed: %v", err)
	}

	clientSession, finished, err := client.Handle(serverHello)
	if err != nil {
		t.Fatalf("client handle failed: %v", err)
	}

	serverSession, err := server.Confirm(pending, finished)
	if err != nil {
		t.Fatalf("server confirm failed: %v", err)
	}

	if clientSession.Suite() != suite || serverSession.Suite() != suite {
		t.Fatalf("unexpected suite: client=%s server=%s want=%s", clientSession.Suite(), serverSession.Suite(), suite)
	}

	return clientSession, serverSession
}

func TestHandshake(t *testing.T) {
	for _, suite := range []Suite{aesGCM, chaCha} {
		t.Run(suite.Name(), func(t *testing.T) {
			clientSession, serverSession := establishSession(t, suite)

			uplink := MakeAAD(ClientToServer, clientSession.Epoch(), 1001, 1)
			sealed, err := clientSession.Seal([]byte("hello"), uplink)
			if err != nil {
				t.Fatalf("seal failed: %v", err)
			}

			if len(sealed) != len("hello")+clientSession.Overhead() {
				t.Fatalf("unexpected sealed size: %d", len(sealed))
			}

			plaintext, err := serverSession.Open(sealed, uplink)
			if err != nil {
				t.Fatalf("open failed: %v", err)
			}

			if string(plaintext) != "hello" {
				t.Fatalf("unexpected plaintext: %s", plaintext)
			}

			downlink := MakeAAD(ServerToClient, serverSession.Epoch(), 1001, 1)
			sealed, err = serverSession.Seal([]byte("world"), downlink)
			if err != nil {
				t.Fatalf("seal failed: %v", err)
			}

			plaintext, err = clientSession.Open(sealed, downlink)
			if err != nil {
				t.Fatalf("open failed: %v", err)
			}

			if string(plaintext) != "world" {
				t.Fatalf("unexpected plaintext: %s", plaintext)
			}
		})
	}
}

func TestHandshakeRejectsUnknownSigner(t *testing.T) {
	signer, _ := newTestSignerPair()

	server := NewServer(signer, aesGCM)
	client := NewClient(&testSigner{key: []byte("another-key")}, aesGCM)

	hello, err := client.Hello()
	if err != nil {
		t.Fatalf("client hello failed: %v", err)
	}

	_, serverHello, err := server.Accept(hello)
	if err != nil {
		t.Fatalf("server accept failed: %v", err)
	}

	if _, _, err = client.Handle(serverHello); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expect the invalid signature error, got %v", err)
	}
}

func TestHandshakeRejectsNoCommonSuite(t *testing.T) {
	signer, verifier := newTestSignerPair()

	server := NewServer(signer, aesGCM)
	client := NewClient(verifier, chaCha)

	hello, err := client.Hello()
	if err != nil {
		t.Fatalf("client hello failed: %v", err)
	}

	if _, _, err = server.Accept(hello); err == nil {
		t.Fatal("expect an error when no suite is shared")
	}
}

func TestHandshakeDefaultSuites(t *testing.T) {
	_, verifier := newTestSignerPair()

	if _, err := NewClient(verifier).Hello(); err != nil {
		t.Fatalf("client hello failed: %v", err)
	}
}

func TestHandshakeRejectsInvalidSuites(t *testing.T) {
	signer, verifier := newTestSignerPair()

	if _, err := NewClient(verifier, nil).Hello(); err == nil {
		t.Fatal("expect an error for a nil suite")
	}

	suites := make([]Suite, 256)
	for i := range suites {
		suites[i] = aesGCM
	}

	if _, _, err := NewServer(signer, suites...).Accept(nil); err == nil {
		t.Fatal("expect an error for too many suites")
	}
}

func TestSessionRejectsTamperedPayload(t *testing.T) {
	clientSession, serverSession := establishSession(t, aesGCM)

	aad := MakeAAD(ClientToServer, clientSession.Epoch(), 1, 1)
	sealed, err := clientSession.Seal([]byte("payload"), aad)

	if err != nil {
		t.Fatalf("seal failed: %v", err)
	}

	sealed[len(sealed)-1] ^= 0xff

	if _, err = serverSession.Open(sealed, aad); !errors.Is(err, transport.ErrInvalidMessage) {
		t.Fatalf("expect the invalid message error, got %v", err)
	}
}

func TestSessionRejectsWrongAAD(t *testing.T) {
	clientSession, serverSession := establishSession(t, aesGCM)

	sealed, err := clientSession.Seal([]byte("payload"), MakeAAD(ClientToServer, clientSession.Epoch(), 1, 1))
	if err != nil {
		t.Fatalf("seal failed: %v", err)
	}

	if _, err = serverSession.Open(sealed, MakeAAD(ClientToServer, clientSession.Epoch(), 2, 1)); !errors.Is(err, transport.ErrInvalidMessage) {
		t.Fatalf("expect the invalid message error, got %v", err)
	}
}

func TestSessionRejectsReplay(t *testing.T) {
	clientSession, serverSession := establishSession(t, aesGCM)

	aad := MakeAAD(ClientToServer, clientSession.Epoch(), 1, 1)
	sealed, err := clientSession.Seal([]byte("payload"), aad)

	if err != nil {
		t.Fatalf("seal failed: %v", err)
	}

	if _, err = serverSession.Open(sealed, aad); err != nil {
		t.Fatalf("first open failed: %v", err)
	}

	if _, err = serverSession.Open(sealed, aad); !errors.Is(err, ErrReplayMessage) {
		t.Fatalf("expect the replay error, got %v", err)
	}
}

func TestSessionAcceptsOutOfOrder(t *testing.T) {
	clientSession, serverSession := establishSession(t, aesGCM)

	aad := MakeAAD(ClientToServer, clientSession.Epoch(), 1, 1)
	sealed := make([][]byte, 0, 70)

	for range 70 {
		data, err := clientSession.Seal([]byte("payload"), aad)
		if err != nil {
			t.Fatalf("seal failed: %v", err)
		}

		sealed = append(sealed, data)
	}

	for _, index := range []int{69, 68, 40, 10, 6} {
		if _, err := serverSession.Open(sealed[index], aad); err != nil {
			t.Fatalf("open message %d failed: %v", index, err)
		}
	}

	if _, err := serverSession.Open(sealed[68], aad); !errors.Is(err, ErrReplayMessage) {
		t.Fatalf("expect the replay error for a duplicate message, got %v", err)
	}

	for _, index := range []int{5, 0} {
		if _, err := serverSession.Open(sealed[index], aad); !errors.Is(err, ErrReplayMessage) {
			t.Fatalf("expect the replay error for the stale message %d, got %v", index, err)
		}
	}
}
