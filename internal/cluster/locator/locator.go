// Package locator 管理 UID 的 Gate 和服务归属，沿用 Due locate/redis 的键空间与事件。
// 来源许可见 tx/third_party/due/LICENSE。
package locator

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/ngnl47/tx/log"
	"github.com/redis/go-redis/v9"
)

const (
	userGateKey     = "%s:locate:user:%d:gate"
	userNodeKey     = "%s:locate:user:%d:node"
	clusterEventKey = "%s:locate:db:%d:cluster:%s:event"
)

type Event struct {
	UID     int64     `json:"uid"`
	Type    EventType `json:"type"`
	InsID   string    `json:"insID"`
	InsKind string    `json:"insKind"`
	InsName string    `json:"insName"`
}

type EventType int

const (
	BindGate EventType = iota + 1
	BindNode
	UnbindGate
	UnbindNode
)

//go:embed bind_node_if_absent.lua
var bindSource string

var (
	bindFirst  = redis.NewScript(bindSource)
	unbindGate = redis.NewScript(unbindGateScript)
	unbindNode = redis.NewScript(unbindNodeScript)
)

// Locator 借用宿主的 Redis 客户端，拥有位置订阅、接收任务和按需路由缓存。
type Locator struct {
	client *redis.Client
	prefix string
	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	groups map[string]*group
	wg     sync.WaitGroup
	routes atomic.Pointer[nodeRoutes]
}

func New(parent context.Context, client *redis.Client, prefix string) *Locator {
	ctx, cancel := context.WithCancel(parent)
	return &Locator{client: client, prefix: prefix, ctx: ctx, cancel: cancel, groups: make(map[string]*group)}
}

func (l *Locator) LocateGate(ctx context.Context, uid int64) (string, error) {
	gid, err := l.client.Get(ctx, fmt.Sprintf(userGateKey, l.prefix, uid)).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	return gid, err
}

func (l *Locator) LocateNode(ctx context.Context, uid int64, name string) (string, error) {
	nid, err := l.client.HGet(ctx, fmt.Sprintf(userNodeKey, l.prefix, uid), name).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	return nid, err
}

func (l *Locator) LocateNodes(ctx context.Context, uid int64) (map[string]string, error) {
	return l.client.HGetAll(ctx, fmt.Sprintf(userNodeKey, l.prefix, uid)).Result()
}

func (l *Locator) BindGate(ctx context.Context, uid int64, gid string) error {
	if err := l.client.Set(ctx, fmt.Sprintf(userGateKey, l.prefix, uid), gid, redis.KeepTTL).Err(); err != nil {
		return err
	}
	l.broadcast(ctx, BindGate, uid, gid, "gate", "")
	return nil
}

// BindNode 保留原有显式覆盖语义。首次选择宿主使用 BindNodeIfAbsent。
func (l *Locator) BindNode(ctx context.Context, uid int64, name, nid string) error {
	if err := l.client.HSet(ctx, fmt.Sprintf(userNodeKey, l.prefix, uid), name, nid).Err(); err != nil {
		return err
	}
	l.changeNode(routeKey{uid, name}, routeChange{owner: nid}, true)
	l.broadcast(ctx, BindNode, uid, nid, "node", name)
	return nil
}

// BindNodeIfAbsent 只在未绑定时写入，返回 Redis 的实际获胜者。
// 写入失败可能代表结果未知。此处不判断成员存活或是否允许重新分配。
func (l *Locator) BindNodeIfAbsent(ctx context.Context, uid int64, name, nid string) (string, error) {
	owner, _, err := l.ClaimNode(ctx, uid, name, nid)
	return owner, err
}

// ClaimNode 复用首次绑定脚本。created 只证明收到应答的这次脚本新建了归属。
// 客户端重试时可能读到前一次写入的结果，不能据此推断此前有无关系。
func (l *Locator) ClaimNode(ctx context.Context, uid int64, name, nid string) (owner string, created bool, err error) {
	result, err := bindFirst.Run(ctx, l.client, []string{fmt.Sprintf(userNodeKey, l.prefix, uid)}, name, nid).StringSlice()
	if err != nil {
		return "", false, err
	}
	owner, created = result[0], result[1] == "1"
	l.changeNode(routeKey{uid, name}, routeChange{owner: owner}, false)
	if created {
		l.broadcast(ctx, BindNode, uid, nid, "node", name)
	}
	return owner, created, nil
}

func (l *Locator) UnbindGate(ctx context.Context, uid int64, gid string) error {
	result, err := unbindGate.Run(ctx, l.client, []string{fmt.Sprintf(userGateKey, l.prefix, uid)}, gid).StringSlice()
	if err != nil {
		return err
	}
	if result[0] == "OK" {
		l.broadcast(ctx, UnbindGate, uid, gid, "gate", "")
	}
	return nil
}

// UnbindNode 仅清理仍属于 nid 的记录，迟到清理不能覆盖后来绑定。
func (l *Locator) UnbindNode(ctx context.Context, uid int64, name, nid string) error {
	result, err := unbindNode.Run(ctx, l.client, []string{fmt.Sprintf(userNodeKey, l.prefix, uid)}, name, nid).StringSlice()
	if err != nil {
		return err
	}
	l.changeNode(routeKey{uid, name}, routeChange{removed: nid}, result[0] == "OK")
	if result[0] == "OK" {
		l.broadcast(ctx, UnbindNode, uid, nid, "node", name)
	}
	return nil
}

func (l *Locator) channel(kind string) string {
	return fmt.Sprintf(clusterEventKey, l.prefix, l.client.Options().DB, kind)
}

// 位置通知用于刷新本地视图。发布失败不能撤回已成功的权威写入。
func (l *Locator) broadcast(ctx context.Context, typ EventType, uid int64, id, kind, name string) {
	data, err := json.Marshal(Event{UID: uid, Type: typ, InsID: id, InsKind: kind, InsName: name})
	if err == nil {
		err = l.client.Publish(ctx, l.channel(kind), data).Err()
	}
	if err != nil {
		log.ErrorContext(ctx, "location event broadcast failed", "kind", kind, "err", err)
	}
}

// Close 先取消订阅并等待接收任务结束，宿主随后才能释放客户端。
func (l *Locator) Close() error {
	l.mu.Lock()
	l.cancel()
	l.mu.Unlock()
	l.wg.Wait()
	if r := l.routes.Load(); r != nil {
		r.entries.StopAllGoroutines()
	}
	return nil
}
