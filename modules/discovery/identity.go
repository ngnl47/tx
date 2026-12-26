package discovery

import (
	"errors"
	"strings"

	"github.com/google/uuid"
)

var (
	ErrInvalidRuntimeIdentity = errors.New("discovery: invalid runtime identity")
	ErrRuntimeClosed          = errors.New("discovery: runtime closed")
	ErrRuntimeIdentityLost    = errors.New("discovery: runtime identity lost")
)

// RuntimeIdentity 是进程本次运行期间持有的不可变身份，InstanceID 不用于解析业务信息。
type RuntimeIdentity struct {
	InstanceID string
}

func newRuntimeIdentity(appID string) (RuntimeIdentity, error) {
	id, err := NewInstanceID(appID)
	return RuntimeIdentity{InstanceID: id}, err
}

// NewInstanceID 为一次独立运行生成不透明标识。调用方只比较完整值。
func NewInstanceID(appID string) (string, error) {
	if appID == "" || appID != strings.TrimSpace(appID) {
		return "", ErrInvalidRuntimeIdentity
	}
	id, err := uuid.NewRandom()
	if err != nil {
		return "", err
	}
	return appID + "-" + id.String(), nil
}
