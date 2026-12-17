// Package redisslot 提供 Dirty Index 与 Save 共用的 Redis Cluster 槽位计算和标签反查。
package redisslot

import (
	"strconv"
	"strings"
	"sync"
)

// Count 是 Redis Cluster 固定的槽位总数。
const Count = 16384

// HashTag 提取第一对非空花括号中的内容，首对为空或不完整时使用整个键。
func HashTag(key string) string {
	start := strings.IndexByte(key, '{')
	if start < 0 {
		return key
	}
	end := strings.IndexByte(key[start+1:], '}')
	if end < 0 || end == 0 {
		return key
	}
	return key[start+1 : start+1+end]
}

// Of 按 Redis Cluster 规则取 CRC16/XMODEM 的低 14 位。
func Of(key string) int {
	tag := HashTag(key)
	var crc uint16
	for i := 0; i < len(tag); i++ {
		crc ^= uint16(tag[i]) << 8
		for range 8 {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return int(crc) % Count
}

// 每槽取首个命中的标签。枚举顺序和前缀属于 Dirty v1 与 Save 的持久化格式。
var tagsBySlot = sync.OnceValue(func() *[Count]string {
	tags := new([Count]string)
	for n, remaining := 0, Count; remaining > 0; n++ {
		tag := "s" + strconv.Itoa(n)
		slot := Of(tag)
		if tags[slot] == "" {
			tags[slot] = tag
			remaining--
		}
	}
	return tags
})

// Tag 返回映射到指定槽的稳定标签，不含花括号。
func Tag(slot int) string {
	return tagsBySlot()[slot]
}
