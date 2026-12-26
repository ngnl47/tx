package oneway

import "fmt"

const (
	DefaultConnections = 4
	targetFrames       = 1024
	targetBytes        = 8 << 20
)

// Budget 是单个发送实例面向一个目标的静态额度。冷建连、队列和在途批次共用该槽额度。
type Budget struct {
	Slots         int
	FramesPerSlot int
	BytesPerSlot  int
}

// ValidateConnections 只检查实例配置的取值范围。零值使用默认连接数。
func ValidateConnections(n int) error {
	if n < 0 || n > 256 {
		return fmt.Errorf("oneway: connectionsPerTarget must be 0 (default) or 1..256, got %d", n)
	}
	return nil
}

// NewBudget 在建立连接前按实际发送方向检查整帧可达性。不能为容纳大帧临时换槽或扩容。
func NewBudget(connections, bodyBytes int, directions ...Direction) (Budget, error) {
	if err := ValidateConnections(connections); err != nil {
		return Budget{}, err
	}
	if len(directions) == 0 {
		return Budget{}, fmt.Errorf("oneway: no sending direction")
	}
	if connections == 0 {
		connections = DefaultConnections
	}
	b := Budget{Slots: connections, FramesPerSlot: targetFrames / connections, BytesPerSlot: targetBytes / connections}
	for _, dir := range directions {
		frameBytes, err := MaxFrameBytes(dir, bodyBytes)
		if err != nil {
			return Budget{}, err
		}
		if frameBytes > b.BytesPerSlot {
			return Budget{}, fmt.Errorf("oneway: %s, connectionsPerTarget=%d, bufferBytes=%d: maximum frame %d exceeds slot budget %d", dir, connections, bodyBytes, frameBytes, b.BytesPerSlot)
		}
	}
	return b, nil
}
