package redis

import "github.com/ngnl47/tx/internal/redisslot"

func dirtyIndex(namespace string, slot int) string {
	return namespace + ":dirty:v1:{" + redisslot.Tag(slot) + "}"
}
