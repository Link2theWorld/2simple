package main

import (
	"context"
	"sync"
	"time"

	"github.com/Link2theWorld/2simple/wire"
)

// helper 是分路时来帮忙的一条连接，几条隧道可以同时用；没人用了，过一会儿就关掉。
type helper struct {
	udp bool

	mu    sync.Mutex
	h3    *h3conn
	h2    *h2conn
	users int
	gen   int
}

const helperIdle = 30 * time.Second

func newHelpers() []*helper {
	return []*helper{{udp: true}, {udp: true}, {udp: true}, {}, {}}
}

// helpDown 是下载时最多几条连接来帮忙。上传时全部都用：苹果系统一丢包就把上传降得很慢，只能靠条数。
const helpDown = 4

func (p *helper) get(ctx context.Context, c *client) (opener, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.users++
	p.gen++
	if p.h3 != nil && p.h3.usable() {
		return p.h3, nil
	}
	if p.h2 != nil && p.h2.reserve() {
		return p.h2, nil
	}
	p.drop()
	if p.udp && c.route.open() {
		h, err := c.route.dial(ctx)
		if err == nil {
			p.h3 = h
			return h, nil
		}
	}
	h, err := c.dial(ctx)
	if err != nil {
		return nil, err
	}
	p.h2 = h
	h.reserve()
	return h, nil
}

// drop 要先锁 p.mu。
func (p *helper) drop() {
	if p.h3 != nil {
		p.h3.q.close()
	}
	if p.h2 != nil {
		p.h2.fail(errConnClosed)
	}
	p.h3, p.h2 = nil, nil
}

func (p *helper) put() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.users--
	p.gen++
	if gen := p.gen; p.users == 0 {
		time.AfterFunc(helperIdle, func() {
			p.mu.Lock()
			defer p.mu.Unlock()
			if p.gen == gen {
				p.drop()
			}
		})
	}
}

// help 开几条连接来帮忙搬 id 这条隧道的上行或者下行，直到搬完。
func (c *client) help(st *stripes, id [8]byte, up bool, done <-chan struct{}) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hs := c.helpers
	if !up {
		hs = hs[:helpDown]
	}
	var wg sync.WaitGroup
	for _, p := range hs {
		wg.Go(func() {
			defer p.put()
			octx, stop := context.WithTimeout(ctx, 15*time.Second)
			defer stop()
			h, err := p.get(octx, c)
			if err != nil {
				return
			}
			l, err := c.request(octx, h, wire.Hello{ID: id, Up: up}, nil, false)
			if err != nil {
				return
			}
			defer l.Close()
			st.carry(l.w, wire.NewReader(l), up)
		})
	}
	go func() {
		<-done
		cancel() // 搬完了，还没连上的就不用连了
	}()
	wg.Wait()
}
