package drpc

import (
	"context"
	"net"
	"sync"
)

// Pool 由一个 Link 持有，按地址合并冷建连。关闭同时取消正在进行的握手。
type Pool struct {
	opts    ClientOptions
	ctx     context.Context
	cancel  context.CancelFunc
	mu      sync.Mutex
	clients map[string]*entry
	wg      sync.WaitGroup
	once    sync.Once
}

type entry struct {
	ready  chan struct{}
	client *Client
	err    error
}

func NewPool(opts ClientOptions) *Pool {
	ctx, cancel := context.WithCancel(context.Background())
	return &Pool{ctx: ctx, cancel: cancel, opts: opts, clients: make(map[string]*entry)}
}

// Get 返回借用的客户端。并发等待者可以独立取消等待。
func (p *Pool) Get(ctx context.Context, address string) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.mu.Lock()
	if p.ctx.Err() != nil {
		p.mu.Unlock()
		return nil, net.ErrClosed
	}
	e := p.clients[address]
	if e == nil {
		e = &entry{ready: make(chan struct{})}
		p.clients[address] = e
		p.wg.Go(func() {
			// 共享冷建连的所有位置和重试共用一次拨号预算，不继承首个调用者的期限。
			dial := p.ctx
			if p.opts.DialTimeout > 0 {
				var cancel context.CancelFunc
				dial, cancel = context.WithTimeout(dial, p.opts.DialTimeout)
				defer cancel()
			}
			e.client, e.err = Dial(dial, address, p.opts)
			if e.err != nil {
				p.mu.Lock()
				delete(p.clients, address)
				p.mu.Unlock()
			}
			close(e.ready)
		})
	}
	p.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.ctx.Done():
		return nil, net.ErrClosed
	case <-e.ready:
		if p.ctx.Err() != nil {
			return nil, net.ErrClosed
		}
		return e.client, e.err
	}
}

func (p *Pool) Close() error {
	p.once.Do(func() {
		p.mu.Lock()
		p.cancel()
		p.mu.Unlock()
		p.wg.Wait()
		for _, e := range p.clients {
			e.client.Close()
		}
		p.clients = nil
	})
	return nil
}
