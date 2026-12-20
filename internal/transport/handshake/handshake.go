// Package handshake 沿用 Due 的安全会话协议及套件顺序。
// 来源为 Due core/security/handshake，许可见 tx/third_party/due/LICENSE。
package handshake

import (
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"math"
	"slices"

	"github.com/ngnl47/tx/internal/transport"
)

var (
	ErrReplayMessage = errors.New("replayed message")
	ErrKeyExhausted  = errors.New("session key exhausted")
)

const (
	transcriptLabel = "due-handshake-v1"
	keyMaterialSize = 32*4 + saltSize
)

// DefaultSuites 按原协议优先级返回套件。
func DefaultSuites() []Suite {
	return []Suite{aesGCM, chaCha}
}

func validSuites(suites []Suite) bool {
	if len(suites) > math.MaxUint8 {
		return false
	}

	for _, suite := range suites {
		if suite == nil {
			return false
		}
	}

	return true
}

type keyMaterial struct {
	c2sKey    []byte
	s2cKey    []byte
	c2sFinish []byte
	s2cFinish []byte
	salt      [saltSize]byte
}

// Client 每条连接单独维护一次握手，使用服务端公钥验证对端。
type Client struct {
	err      error
	verifier Signer
	random   []byte
	priv     *ecdh.PrivateKey
	hello    []byte
	state    uint8
	suites   []Suite
}

func NewClient(verifier Signer, suites ...Suite) *Client {
	if len(suites) == 0 {
		suites = DefaultSuites()
	}

	c := &Client{verifier: verifier, suites: slices.Clone(suites)}

	switch {
	case verifier == nil:
		c.err = errors.New("handshake: verifier must not be nil")
	case !validSuites(suites):
		c.err = errors.New("handshake: invalid aead suites")
	}

	return c
}

// Hello 生成客户端第一帧。
func (c *Client) Hello() ([]byte, error) {
	if c.err != nil {
		return nil, c.err
	}

	if c.state != 0 {
		return nil, errors.New("handshake: unexpected state")
	}

	priv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}

	random := make([]byte, randomSize)
	if _, err = rand.Read(random); err != nil {
		return nil, err
	}

	suites := make([]uint8, 0, len(c.suites))
	for _, suite := range c.suites {
		suites = append(suites, suite.ID())
	}

	c.priv = priv
	c.random = random
	c.hello = encodeClientHelloBody(random, priv.PublicKey().Bytes(), suites)
	c.state = 1

	return encodeFrame(frameClientHello, c.hello), nil
}

// Handle 验证服务端应答，成功后返回会话与须先发出的完成帧。
func (c *Client) Handle(frame []byte) (*Session, []byte, error) {
	if c.err != nil {
		return nil, nil, c.err
	}

	if c.state != 1 {
		return nil, nil, errors.New("handshake: unexpected state")
	}

	typ, body, err := decodeFrame(frame)
	if err != nil {
		return nil, nil, err
	}

	if typ != frameServerHello {
		return nil, nil, transport.ErrInvalidMessage
	}

	hello, err := decodeServerHello(body)
	if err != nil {
		return nil, nil, err
	}

	suite := c.findSuite(hello.suiteID)
	if suite == nil {
		return nil, nil, errors.New("handshake: unsupported aead suite")
	}

	signed := transcriptHash([]byte(transcriptLabel), c.hello, hello.prefix)

	ok, err := c.verifier.Verify(signed, hello.signature)
	if err != nil {
		return nil, nil, err
	}

	if !ok {
		return nil, nil, ErrInvalidSignature
	}

	transcript := transcriptHash(c.hello, hello.prefix, hello.signature)

	peer, err := ecdh.X25519().NewPublicKey(hello.publicKey)
	if err != nil {
		return nil, nil, ErrInvalidPublicKey
	}

	shared, err := c.priv.ECDH(peer)
	if err != nil {
		return nil, nil, err
	}

	salt := make([]byte, 0, randomSize*2)
	salt = append(salt, c.random...)
	salt = append(salt, hello.random...)

	material, err := deriveKeyMaterial(shared, salt, transcript)
	if err != nil {
		return nil, nil, err
	}

	if subtle.ConstantTimeCompare(finishMAC(material.s2cFinish, transcript), hello.mac) != 1 {
		return nil, nil, ErrInvalidSignature
	}

	session, err := newSession(suite, material, clientRole)
	if err != nil {
		return nil, nil, err
	}

	c.state = 2

	return session, encodeFrame(frameFinished, finishMAC(material.c2sFinish, transcript)), nil
}

func (c *Client) findSuite(id uint8) Suite {
	for _, suite := range c.suites {
		if suite.ID() == id {
			return suite
		}
	}

	return nil
}

// Server 可并发复用，握手中间状态留在对应连接上。
type Server struct {
	err    error
	signer Signer
	suites []Suite
}

func NewServer(signer Signer, suites ...Suite) *Server {
	if len(suites) == 0 {
		suites = DefaultSuites()
	}

	s := &Server{signer: signer, suites: slices.Clone(suites)}

	switch {
	case signer == nil:
		s.err = errors.New("handshake: signer must not be nil")
	case !validSuites(suites):
		s.err = errors.New("handshake: invalid aead suites")
	}

	return s
}

// Pending 只属于当前握手，不能跨连接复用。
type Pending struct {
	session    *Session
	transcript []byte
	c2sFinish  []byte
}

// Accept 校验首帧并返回待确认状态和服务端应答。
func (s *Server) Accept(frame []byte) (*Pending, []byte, error) {
	if s.err != nil {
		return nil, nil, s.err
	}

	typ, body, err := decodeFrame(frame)
	if err != nil {
		return nil, nil, err
	}

	if typ != frameClientHello {
		return nil, nil, transport.ErrInvalidMessage
	}

	hello, err := decodeClientHello(body)
	if err != nil {
		return nil, nil, err
	}

	suite := s.selectSuite(hello.suites)
	if suite == nil {
		return nil, nil, errors.New("handshake: no common aead suite")
	}

	priv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, err
	}

	random := make([]byte, randomSize)
	if _, err = rand.Read(random); err != nil {
		return nil, nil, err
	}

	publicKey := priv.PublicKey().Bytes()

	prefix := make([]byte, 0, serverHelloPrefixSize)
	prefix = append(prefix, suite.ID())
	prefix = append(prefix, random...)
	prefix = append(prefix, publicKey...)

	signature, err := s.signer.Sign(transcriptHash([]byte(transcriptLabel), body, prefix))
	if err != nil {
		return nil, nil, err
	}

	transcript := transcriptHash(body, prefix, signature)

	peer, err := ecdh.X25519().NewPublicKey(hello.publicKey)
	if err != nil {
		return nil, nil, ErrInvalidPublicKey
	}

	shared, err := priv.ECDH(peer)
	if err != nil {
		return nil, nil, err
	}

	salt := make([]byte, 0, randomSize*2)
	salt = append(salt, hello.random...)
	salt = append(salt, random...)

	material, err := deriveKeyMaterial(shared, salt, transcript)
	if err != nil {
		return nil, nil, err
	}

	session, err := newSession(suite, material, serverRole)
	if err != nil {
		return nil, nil, err
	}

	reply, err := encodeServerHelloBody(suite.ID(), random, publicKey, signature, finishMAC(material.s2cFinish, transcript))
	if err != nil {
		return nil, nil, err
	}

	return &Pending{
		session:    session,
		transcript: transcript,
		c2sFinish:  material.c2sFinish,
	}, encodeFrame(frameServerHello, reply), nil
}

// Confirm 验证同一连接的完成帧，成功后方可接收业务消息。
func (s *Server) Confirm(pending *Pending, frame []byte) (*Session, error) {
	if s.err != nil {
		return nil, s.err
	}

	if pending == nil || pending.session == nil {
		return nil, transport.ErrInvalidMessage
	}

	typ, body, err := decodeFrame(frame)
	if err != nil {
		return nil, err
	}

	if typ != frameFinished || len(body) != macSize {
		return nil, transport.ErrInvalidMessage
	}

	if subtle.ConstantTimeCompare(finishMAC(pending.c2sFinish, pending.transcript), body) != 1 {
		return nil, ErrInvalidSignature
	}

	return pending.session, nil
}

func (s *Server) selectSuite(offered []uint8) Suite {
	for _, suite := range s.suites {
		for _, id := range offered {
			if suite.ID() == id {
				return suite
			}
		}
	}

	return nil
}

func deriveKeyMaterial(shared, salt, transcript []byte) (*keyMaterial, error) {
	out, err := hkdf.Key(sha256.New, shared, salt, transcriptLabel+string(transcript), keyMaterialSize)
	if err != nil {
		return nil, err
	}

	material := &keyMaterial{
		c2sKey:    out[0:32],
		s2cKey:    out[32:64],
		c2sFinish: out[64:96],
		s2cFinish: out[96:128],
	}
	copy(material.salt[:], out[128:keyMaterialSize])

	return material, nil
}

func transcriptHash(parts ...[]byte) []byte {
	h := sha256.New()
	for _, part := range parts {
		_, _ = h.Write(part)
	}

	return h.Sum(nil)
}

func finishMAC(key, transcript []byte) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(transcript)

	return mac.Sum(nil)
}
