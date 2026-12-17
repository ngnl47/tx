// Package storagefailure 区分共享存储故障和需要按记录核查的错误。
package storagefailure

import (
	"errors"

	"github.com/ngnl47/tx/storage"
)

// ErrUnavailable 表示健康闸门拒绝准入。它与真实后端调用失败分开。
var ErrUnavailable = errors.New("storage runtime: storage unavailable")

// Shared 只认领纯准入拒绝或同一后端的调用错误。外层包装不能掩盖合并的坏记录。
func Shared(err error) bool {
	backend, _ := storage.BackendFromError(err)
	return only(err, backend)
}

func only(err error, backend storage.Backend) bool {
	switch e := err.(type) {
	case *storage.BackendError:
		return e != nil && e.Backend == backend
	case interface{ Unwrap() []error }:
		causes := e.Unwrap()
		for _, cause := range causes {
			if !only(cause, backend) {
				return false
			}
		}
		return len(causes) > 0
	case interface{ Unwrap() error }:
		return only(e.Unwrap(), backend)
	default:
		return backend == storage.BackendUnknown && err == ErrUnavailable
	}
}
