package handshake

import (
	"encoding/binary"

	"github.com/ngnl47/tx/internal/transport"
)

const (
	Version uint8 = 1

	frameClientHello uint8 = 1
	frameServerHello uint8 = 2
	frameFinished    uint8 = 3

	randomSize      = 32
	publicKeySize   = 32
	macSize         = 32
	frameHeaderSize = 4

	clientHelloFixedSize  = randomSize + publicKeySize + 1
	serverHelloPrefixSize = 1 + randomSize + publicKeySize
)

type clientHello struct {
	random    []byte
	publicKey []byte
	suites    []uint8
	body      []byte
}

type serverHello struct {
	suiteID   uint8
	random    []byte
	publicKey []byte
	signature []byte
	mac       []byte
	prefix    []byte
}

func encodeFrame(typ uint8, body []byte) []byte {
	frame := make([]byte, frameHeaderSize+len(body))
	frame[0] = Version
	frame[1] = typ
	binary.BigEndian.PutUint16(frame[2:frameHeaderSize], uint16(len(body)))
	copy(frame[frameHeaderSize:], body)

	return frame
}

func decodeFrame(frame []byte) (uint8, []byte, error) {
	if len(frame) < frameHeaderSize {
		return 0, nil, transport.ErrInvalidMessage
	}

	if frame[0] != Version {
		return 0, nil, transport.ErrInvalidMessage
	}

	if int(binary.BigEndian.Uint16(frame[2:frameHeaderSize])) != len(frame)-frameHeaderSize {
		return 0, nil, transport.ErrInvalidMessage
	}

	return frame[1], frame[frameHeaderSize:], nil
}

func encodeClientHelloBody(random, publicKey []byte, suites []uint8) []byte {
	body := make([]byte, 0, clientHelloFixedSize+len(suites))
	body = append(body, random...)
	body = append(body, publicKey...)
	body = append(body, uint8(len(suites)))
	body = append(body, suites...)

	return body
}

func decodeClientHello(body []byte) (*clientHello, error) {
	if len(body) < clientHelloFixedSize {
		return nil, transport.ErrInvalidMessage
	}

	count := int(body[clientHelloFixedSize-1])
	if count == 0 || len(body) != clientHelloFixedSize+count {
		return nil, transport.ErrInvalidMessage
	}

	return &clientHello{
		random:    body[:randomSize],
		publicKey: body[randomSize : randomSize+publicKeySize],
		suites:    body[clientHelloFixedSize:],
		body:      body,
	}, nil
}

func encodeServerHelloBody(suiteID uint8, random, publicKey, signature, mac []byte) ([]byte, error) {
	if len(random) != randomSize || len(publicKey) != publicKeySize || len(mac) != macSize {
		return nil, transport.ErrInvalidMessage
	}

	body := make([]byte, 0, serverHelloPrefixSize+2+len(signature)+macSize)
	body = append(body, suiteID)
	body = append(body, random...)
	body = append(body, publicKey...)
	body = binary.BigEndian.AppendUint16(body, uint16(len(signature)))
	body = append(body, signature...)
	body = append(body, mac...)

	return body, nil
}

func decodeServerHello(body []byte) (*serverHello, error) {
	if len(body) < serverHelloPrefixSize+2+macSize {
		return nil, transport.ErrInvalidMessage
	}

	signatureSize := int(binary.BigEndian.Uint16(body[serverHelloPrefixSize : serverHelloPrefixSize+2]))
	if len(body) != serverHelloPrefixSize+2+signatureSize+macSize {
		return nil, transport.ErrInvalidMessage
	}

	signatureStart := serverHelloPrefixSize + 2

	return &serverHello{
		suiteID:   body[0],
		random:    body[1 : 1+randomSize],
		publicKey: body[1+randomSize : serverHelloPrefixSize],
		signature: body[signatureStart : signatureStart+signatureSize],
		mac:       body[signatureStart+signatureSize:],
		prefix:    body[:serverHelloPrefixSize],
	}, nil
}
