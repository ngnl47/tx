package membership

// State 是成员登记和本地准入共用的服务状态。
type State byte

const (
	Shut State = 0
	Work State = 1
	Busy State = 2
	Hang State = 3
)

// String 沿用 Gate 和 Node 在服务发现中的状态名。
func (s State) String() string {
	switch s {
	case Work:
		return "work"
	case Busy:
		return "busy"
	case Hang:
		return "hang"
	default:
		return "shut"
	}
}
