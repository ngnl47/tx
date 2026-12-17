package task

import (
	"fmt"
	"strconv"
	"strings"
)

// IdempotencyKey 根据记录定位和动作生成无歧义的任务标识。
func (t DelayTask) IdempotencyKey() string {
	parts := []string{t.Type, taskScalarIdentity(t.ID), taskScalarIdentity(t.ShardKey), t.Action}
	if t.KeySuffix != "" {
		parts = append(parts, t.KeySuffix)
	}
	key := make([]byte, 0, 32)
	for _, part := range parts {
		key = strconv.AppendInt(key, int64(len(part)), 10)
		key = append(key, ':')
		key = append(key, part...)
	}
	return string(key)
}

func taskScalarIdentity(value any) string {
	encoded, err := encodeTaskScalar(value)
	if err != nil {
		return fmt.Sprintf("%T:%v", value, value)
	}
	if encoded == nil {
		return "nil"
	}
	return string(encoded.Kind) + ":" + encoded.Value
}

// ParseIdempotencyKey 从按字节计长的任务标识恢复身份。DueAt 由存储后端单独提供。
func ParseIdempotencyKey(key string) (DelayTask, error) {
	var parts [5]string
	rest := key
	for i := range parts {
		if i == 4 && rest == "" {
			break // 只有非空 KeySuffix 才有第五段。
		}
		size, tail, ok := strings.Cut(rest, ":")
		n, err := strconv.Atoi(size)
		if !ok || err != nil || n <= 0 || n > len(tail) {
			return DelayTask{}, fmt.Errorf("%w: invalid key segment %d", ErrInvalidDelayTask, i)
		}
		parts[i], rest = tail[:n], tail[n:]
	}
	id, err := parseScalarIdentity(parts[1])
	if err != nil {
		return DelayTask{}, fmt.Errorf("%w: id: %v", ErrInvalidDelayTask, err)
	}
	shard, err := parseScalarIdentity(parts[2])
	if err != nil {
		return DelayTask{}, fmt.Errorf("%w: shard key: %v", ErrInvalidDelayTask, err)
	}
	item := DelayTask{Type: parts[0], ID: id, ShardKey: shard, Action: parts[3], KeySuffix: parts[4]}
	if err := ValidateDelayTask(item); err != nil {
		return DelayTask{}, err
	}
	// 结算时会按恢复后的身份重新定位。非规范整数或多余分段不能指向另一条记录。
	if item.IdempotencyKey() != key {
		return DelayTask{}, fmt.Errorf("%w: non-canonical task key", ErrInvalidDelayTask)
	}
	return item, nil
}

func parseScalarIdentity(part string) (any, error) {
	if part == "nil" {
		return nil, nil
	}
	kind, value, ok := strings.Cut(part, ":")
	if !ok {
		return nil, fmt.Errorf("missing scalar type")
	}
	return decodeTaskScalar(&taskScalarJSON{Kind: taskScalarKind(kind), Value: value})
}
