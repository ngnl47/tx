package oneway

import (
	"hash/maphash"
	"sync/atomic"
)

// routing 由目标持有，目录重复公布和单槽重连均沿用同一个种子。
type routing struct {
	seed maphash.Seed
	next atomic.Uint64
}

func newRouting() routing { return routing{seed: maphash.MakeSeed()} }

// slot 只对已校验的帧选路。稳定键不含请求序号和方法路由，所选槽满载时不绕行。
func (r *routing) slot(f Frame, count int) int {
	if count == 1 {
		return 0
	}
	var key uint64
	switch f.Cmd {
	case Uplink, Trigger:
		key = maphash.Comparable(r.seed, f.CID)
	case Tell:
		key = maphash.Comparable(r.seed, f.Target)
	case Push:
		key = maphash.Comparable(r.seed, struct {
			kind Session
			id   int64
		}{f.Kind, f.Target})
	default:
		// 组播、广播和频道发布共用本目标的轮转序号，不承诺跨批次顺序。
		key = r.next.Add(1) - 1
	}
	return int(key % uint64(count))
}
