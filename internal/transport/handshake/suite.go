package handshake

import (
	"crypto/aes"
	"crypto/cipher"
	"errors"

	"golang.org/x/crypto/chacha20poly1305"
)

// Suite 保留握手帧中的算法编号。
type Suite interface {
	ID() uint8
	Name() string
	New([]byte) (cipher.AEAD, error)
}

type algorithm uint8

const (
	aesGCM algorithm = 1
	chaCha algorithm = 2
)

func (a algorithm) ID() uint8 { return uint8(a) }
func (a algorithm) Name() string {
	if a == chaCha {
		return "chacha20poly1305"
	}
	return "aes-gcm"
}

func (a algorithm) New(key []byte) (cipher.AEAD, error) {
	if a == chaCha {
		return chacha20poly1305.New(key)
	}
	if len(key) != 32 {
		return nil, errors.New("aes-gcm: invalid key size")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}
