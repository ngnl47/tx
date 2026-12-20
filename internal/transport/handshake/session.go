package handshake

import (
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"math"
	"sync"
	"sync/atomic"

	"github.com/ngnl47/tx/internal/transport"
)

type Direction uint8

const (
	ClientToServer Direction = 0
	ServerToClient Direction = 1
)

const (
	envelopeHeaderSize = 9
	aadSize            = 11
	nonceSize          = 12
	saltSize           = 4
)

type role uint8

const (
	clientRole role = iota
	serverRole
)

// MakeAAD 按固定大端布局编码版本、方向、代次、路由和序号，独立于接入帧字节序。
func MakeAAD(direction Direction, epoch uint8, route, seq int32) []byte {
	aad := make([]byte, aadSize)
	writeAAD(aad, direction, epoch, route, seq)
	return aad
}

func writeAAD(aad []byte, direction Direction, epoch uint8, route, seq int32) {
	aad[0] = Version
	aad[1] = byte(direction)
	aad[2] = epoch
	binary.BigEndian.PutUint32(aad[3:7], uint32(route))
	binary.BigEndian.PutUint32(aad[7:11], uint32(seq))
}

// messageScratch 仅供一次操作使用，不能在并发收发间共享。
type messageScratch struct {
	nonce [nonceSize]byte
	aad   [aadSize]byte
}

var messageScratchPool = sync.Pool{New: func() any { return new(messageScratch) }}

// Session 持有单连接的收发密钥、计数和重放窗口。
type Session struct {
	suite   Suite
	send    cipher.AEAD
	recv    cipher.AEAD
	epoch   uint8
	salt    [saltSize]byte
	sendCtr atomic.Uint64
	recvWin replayWindow
}

func newSession(suite Suite, material *keyMaterial, r role) (*Session, error) {
	var sendKey, recvKey []byte

	if r == clientRole {
		sendKey, recvKey = material.c2sKey, material.s2cKey
	} else {
		sendKey, recvKey = material.s2cKey, material.c2sKey
	}

	send, err := suite.New(sendKey)
	if err != nil {
		return nil, err
	}

	recv, err := suite.New(recvKey)
	if err != nil {
		return nil, err
	}

	if send.NonceSize() != nonceSize || recv.NonceSize() != nonceSize {
		return nil, errors.New("handshake: unsupported nonce size")
	}

	return &Session{
		suite: suite,
		send:  send,
		recv:  recv,
		epoch: 1,
		salt:  material.salt,
	}, nil
}

func (s *Session) Suite() Suite {
	return s.suite
}

func (s *Session) Epoch() uint8 {
	return s.epoch
}

func (s *Session) Overhead() int {
	return envelopeHeaderSize + s.send.Overhead()
}

func (s *Session) Seal(plaintext, aad []byte) ([]byte, error) {
	scratch := messageScratchPool.Get().(*messageScratch)
	sealed, err := s.seal(nil, plaintext, aad, scratch.nonce[:])
	messageScratchPool.Put(scratch)
	return sealed, err
}

// SealMessage 将认证后的正文追加至 dst，方向、路由及序号参与认证。
func (s *Session) SealMessage(dst, plaintext []byte, direction Direction, route, seq int32) ([]byte, error) {
	scratch := messageScratchPool.Get().(*messageScratch)
	writeAAD(scratch.aad[:], direction, s.epoch, route, seq)
	sealed, err := s.seal(dst, plaintext, scratch.aad[:], scratch.nonce[:])
	messageScratchPool.Put(scratch)
	return sealed, err
}

func (s *Session) seal(dst, plaintext, aad, nonce []byte) ([]byte, error) {
	counter, err := s.nextCounter()
	if err != nil {
		return nil, err
	}

	copy(nonce[:saltSize], s.salt[:])
	binary.BigEndian.PutUint64(nonce[saltSize:], counter)

	start := len(dst)
	size := start + envelopeHeaderSize + len(plaintext) + s.send.Overhead()
	if cap(dst) < size {
		grown := make([]byte, start, size)
		copy(grown, dst)
		dst = grown
	}
	sealed := dst[:start+envelopeHeaderSize]
	sealed[start] = s.epoch
	binary.BigEndian.PutUint64(sealed[start+1:], counter)
	return s.send.Seal(sealed, nonce, plaintext, aad), nil
}

func (s *Session) Open(sealed, aad []byte) ([]byte, error) {
	scratch := messageScratchPool.Get().(*messageScratch)
	plaintext, err := s.open(nil, sealed, aad, scratch.nonce[:])
	messageScratchPool.Put(scratch)
	return plaintext, err
}

// OpenMessage 验证消息与包头并检查重放窗口。失败时不能交付正文。
func (s *Session) OpenMessage(dst, sealed []byte, direction Direction, route, seq int32) ([]byte, error) {
	scratch := messageScratchPool.Get().(*messageScratch)
	writeAAD(scratch.aad[:], direction, s.epoch, route, seq)
	plaintext, err := s.open(dst, sealed, scratch.aad[:], scratch.nonce[:])
	messageScratchPool.Put(scratch)
	return plaintext, err
}

func (s *Session) open(dst, sealed, aad, nonce []byte) ([]byte, error) {
	if len(sealed) < envelopeHeaderSize+s.recv.Overhead() {
		return nil, transport.ErrInvalidMessage
	}

	if sealed[0] != s.epoch {
		return nil, transport.ErrInvalidMessage
	}

	counter := binary.BigEndian.Uint64(sealed[1:envelopeHeaderSize])

	copy(nonce[:saltSize], s.salt[:])
	binary.BigEndian.PutUint64(nonce[saltSize:], counter)

	plaintext, err := s.recv.Open(dst, nonce, sealed[envelopeHeaderSize:], aad)
	if err != nil {
		return nil, transport.ErrInvalidMessage
	}

	if !s.recvWin.advance(counter) {
		return nil, ErrReplayMessage
	}

	return plaintext, nil
}

func (s *Session) nextCounter() (uint64, error) {
	for {
		current := s.sendCtr.Load()
		if current == math.MaxUint64 {
			return 0, ErrKeyExhausted
		}

		if s.sendCtr.CompareAndSwap(current, current+1) {
			return current, nil
		}
	}
}

type replayWindow struct {
	mu      sync.Mutex
	highest uint64
	bits    uint64
	inited  bool
}

// advance 仅在认证通过后推进重放窗口，允许窗口内乱序到达。
func (w *replayWindow) advance(counter uint64) bool {
	w.mu.Lock()

	if !w.inited {
		w.inited = true
		w.highest = counter
		w.bits = 1
		w.mu.Unlock()
		return true
	}

	if counter > w.highest {
		shift := counter - w.highest
		if shift >= 64 {
			w.bits = 0
		} else {
			w.bits <<= shift
		}

		w.bits |= 1
		w.highest = counter
		w.mu.Unlock()
		return true
	}

	diff := w.highest - counter
	if diff >= 64 || w.bits&(1<<diff) != 0 {
		w.mu.Unlock()
		return false
	}

	w.bits |= 1 << diff
	w.mu.Unlock()

	return true
}
