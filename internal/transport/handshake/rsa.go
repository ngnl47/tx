package handshake

import (
	"bytes"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"errors"
)

var (
	ErrInvalidSignature = errors.New("invalid signature")
	ErrInvalidPublicKey = errors.New("invalid public key")
	errPrivateKey       = errors.New("invalid private key")
)

// Signer 只参与握手。沿用项目的 SHA256 和 RSA-PSS，未迁入通用加密插件。
type Signer interface {
	Sign([]byte) ([]byte, error)
	Verify([]byte, []byte) (bool, error)
}

type rsaSigner struct {
	private *rsa.PrivateKey
	public  *rsa.PublicKey
}

// PrivateKey 解析项目提供的单个 PEM 私钥，监听前报告配置错误。
func PrivateKey(data []byte) (Signer, error) {
	b, rest := pem.Decode(data)
	if b == nil || len(bytes.TrimSpace(rest)) != 0 {
		return nil, errPrivateKey
	}
	k, err := x509.ParsePKCS1PrivateKey(b.Bytes)
	if err != nil {
		v, err := x509.ParsePKCS8PrivateKey(b.Bytes)
		if err != nil {
			return nil, err
		}
		var ok bool
		if k, ok = v.(*rsa.PrivateKey); !ok {
			return nil, errPrivateKey
		}
	}
	return &rsaSigner{private: k, public: &k.PublicKey}, nil
}

// PublicKey 将客户端固定的 PEM 公钥解析为验签器。
func PublicKey(data []byte) (Signer, error) {
	b, rest := pem.Decode(data)
	if b == nil || len(bytes.TrimSpace(rest)) != 0 {
		return nil, ErrInvalidPublicKey
	}
	k, err := x509.ParsePKCS1PublicKey(b.Bytes)
	if err != nil {
		v, err := x509.ParsePKIXPublicKey(b.Bytes)
		if err != nil {
			return nil, err
		}
		var ok bool
		if k, ok = v.(*rsa.PublicKey); !ok {
			return nil, ErrInvalidPublicKey
		}
	}
	return &rsaSigner{public: k}, nil
}

func (s *rsaSigner) Sign(data []byte) ([]byte, error) {
	if s.private == nil {
		return nil, errPrivateKey
	}
	sum := sha256.Sum256(data)
	return rsa.SignPSS(rand.Reader, s.private, crypto.SHA256, sum[:], &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash})
}

func (s *rsaSigner) Verify(data, sig []byte) (bool, error) {
	sum := sha256.Sum256(data)
	err := rsa.VerifyPSS(s.public, crypto.SHA256, sum[:], sig, &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash})
	if err == rsa.ErrVerification {
		return false, nil
	}
	return err == nil, err
}
