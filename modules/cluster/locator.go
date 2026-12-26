package cluster

import (
	"context"
	"errors"
	"sync"

	core "github.com/ngnl47/tx/internal/cluster"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/modules/actor/location"
	"github.com/redis/go-redis/v9"
)

type position = core.Position

// Locations 只借出权威位置操作和退出证明查询，不交付关闭权和证明写权限。
type Locations struct {
	position
	Locator
	exits *location.RedisExits
}

// Authority 将调用方显式取得的成员资格与权威位置组合，不从进程或通信组件补取目录。
func (l *Locations) Authority(directory location.Discovery) location.Authority {
	return location.Authority{Bindings: l.Locator, Discovery: directory, Exits: l}
}

// Confirmed 只读正常退出记录。成员缺席不能替代退出证明。
func (l *Locations) Confirmed(ctx context.Context, id string) (bool, error) {
	return l.exits.Confirmed(ctx, id)
}

// LocatorOwner 独占本实例的定位 Redis、路由缓存与订阅。单独使用不启动成员发现或通信。
type LocatorOwner struct {
	*Locations
	close func() error
}

// ValidateLocator 仅预检定位所需配置。
func (c Config) ValidateLocator() error {
	_, err := redis.ParseURL(c.RedisURL)
	return err
}

// OpenLocator 让服务和独立工具沿用同一定位、正常退出键空间。
func (c Config) OpenLocator(ctx context.Context) (*LocatorOwner, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	opts, err := redis.ParseURL(c.RedisURL)
	if err != nil {
		return nil, err
	}
	db := redis.NewClient(opts)
	native := locator.New(ctx, db, c.Namespace)
	return &LocatorOwner{
		Locations: &Locations{
			position: core.NewPosition(native),
			Locator:  struct{ Locator }{native},
			exits:    location.NewRedisExits(db, c.Namespace+"/normal-exits/"),
		},
		close: sync.OnceValue(func() error { return errors.Join(native.Close(), db.Close()) }),
	}, nil
}

// ConfirmExit 只供实体宿主在完成业务交接后写入，纯调用方不签发证明。
func (o *LocatorOwner) ConfirmExit(ctx context.Context, id string) error {
	return o.exits.Confirm(ctx, id)
}

// Close 先结束位置订阅，再释放 Redis。
func (o *LocatorOwner) Close() error { return o.close() }
