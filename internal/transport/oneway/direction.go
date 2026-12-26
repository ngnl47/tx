package oneway

// Direction 由握手协商，连接存续期间不允许切换。
type Direction byte

const (
	GateToNode Direction = 1
	NodeToNode Direction = 2
	NodeToGate Direction = 3
)

func (d Direction) Valid() bool {
	return d == GateToNode || d == NodeToNode || d == NodeToGate
}

func (d Direction) String() string {
	switch d {
	case GateToNode:
		return "Gate → Node"
	case NodeToNode:
		return "Node → Node"
	case NodeToGate:
		return "Node → Gate"
	default:
		return "unknown"
	}
}
