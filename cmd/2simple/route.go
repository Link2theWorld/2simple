package main

import (
	"context"
	"crypto/rand"
	"errors"
	"log"
	"net/http"
	"sync"
	"time"

	"golang.org/x/net/http2/hpack"

	"github.com/Link2theWorld/2simple/wire"
)

// router 给每条隧道挑走 UDP 还是 TCP。平时走 TCP；线路丢包或者 TCP 连不上时走 UDP，
// UDP 连不上、没回音就马上换回 TCP，过一阵再试。
type router struct {
	dial func(context.Context) (*h3conn, error) // 空的话只用 TCP
	want func() bool                            // 现在该不该用 UDP

	mu      sync.Mutex
	conn    *h3conn
	dialing chan struct{}
	until   time.Time     // 在这之前不试 UDP
	wait    time.Duration // 下次不试多久
	strikes int           // 连着几次没回音
}

const (
	udpHead    = 300 * time.Millisecond // 还没连上时最多先等 UDP 这么久
	udpDial    = 5 * time.Second
	udpLate    = 1500 * time.Millisecond // TCP 已经不行了，再等 UDP 这么久
	udpRest    = 30 * time.Second
	udpRestMax = 10 * time.Minute
	udpStrikes = 2
	replyWait  = 600 * time.Millisecond // 除了来回时间，再给目标网站留多少时间
)

func (r *router) wanted() bool { return r.dial != nil && r.want() }

// get 返回能用的 UDP 连接，没有就返回空的，并在后台去连。
func (r *router) get(ctx context.Context) *h3conn {
	if !r.wanted() {
		return nil
	}
	r.mu.Lock()
	if c := r.conn; c != nil {
		if c.usable() {
			r.mu.Unlock()
			return c
		}
		r.conn = nil
		c.close() // 已经断了，把占着的放掉
	}
	if time.Now().Before(r.until) {
		r.mu.Unlock()
		return nil
	}
	done := r.dialing
	if done == nil {
		done = make(chan struct{})
		r.dialing = done
		go r.connect(done)
	}
	r.mu.Unlock()
	t := time.NewTimer(udpHead)
	defer t.Stop()
	select {
	case <-done:
	case <-t.C:
	case <-ctx.Done():
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.conn
}

// late 等正在拨的 UDP 连接。
func (r *router) late(ctx context.Context) *h3conn {
	ctx, stop := context.WithTimeout(ctx, udpLate)
	defer stop()
	return r.race(ctx, nil)
}

// race 等正在拨的 UDP 连接，tcp 先好了就不等了。
func (r *router) race(ctx context.Context, tcp <-chan struct{}) *h3conn {
	r.mu.Lock()
	done := r.dialing
	r.mu.Unlock()
	if done != nil {
		select {
		case <-done:
		case <-tcp:
		case <-ctx.Done():
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.conn
}

// open 表示现在可以用 UDP。
func (r *router) open() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.dial != nil && !time.Now().Before(r.until)
}

func (r *router) connect(done chan struct{}) {
	ctx, cancel := context.WithTimeout(context.Background(), udpDial)
	defer cancel()
	c, err := r.dial(ctx)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dialing = nil
	if err == nil {
		r.conn = c
	} else {
		r.rest()
		log.Printf("UDP 连不上，先用 TCP: %v", err)
	}
	close(done)
}

// rest 歇一阵再试 UDP，一次比一次久。要先锁 r.mu。
func (r *router) rest() {
	r.wait = min(max(2*r.wait, udpRest), udpRestMax)
	r.until = time.Now().Add(r.wait)
}

// report 记下一次 UDP 请求有没有回音。
func (r *router) report(c *h3conn, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ok {
		r.strikes, r.wait = 0, 0
		return
	}
	if r.strikes++; r.strikes < udpStrikes || r.conn != c {
		return
	}
	r.strikes = 0
	c.retire()
	r.conn = nil
	r.rest()
	log.Print("UDP 没有回音，先用 TCP")
}

// lane 是一条开好的请求，w 是它的上行。
type lane struct {
	tunnel
	w  *wire.Writer
	id [8]byte
}

type opened struct {
	l   *lane
	err error
	udp bool
}

// request 开一条请求，等到服务端说可以了才返回。early 是应用最先说的一段话，last 表示它说完了。
func (c *client) request(ctx context.Context, h opener, hello wire.Hello, early []byte, last bool) (*lane, error) {
	fields := append(c.headers[:len(c.headers):len(c.headers)], hpack.HeaderField{Name: "cookie", Value: "s=" + hello.String(), Sensitive: true})
	s, err := h.start(ctx, fields)
	if err != nil {
		return nil, errNotSent{err}
	}
	stop := context.AfterFunc(ctx, func() { s.Close() })
	l := &lane{s, wire.NewRequestWriter(s), hello.ID}
	if len(early) > 0 {
		_, err = l.w.Write(early)
	}
	if err == nil && last {
		err = l.w.CloseWrite()
	}
	var code int
	if err == nil {
		if code, err = s.waitStatus(); err == nil && code != http.StatusOK {
			err = errStatus(code)
		}
	}
	if !stop() && err == nil {
		err = ctx.Err()
	}
	if err != nil {
		s.Close()
		return nil, err
	}
	return l, nil
}

// opener 是能开新请求的连接。
type opener interface {
	start(ctx context.Context, fields []hpack.HeaderField) (tunnel, error)
}

func (h *h3conn) start(ctx context.Context, fields []hpack.HeaderField) (tunnel, error) {
	s, err := h.open(ctx, fields)
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (h *h2conn) start(_ context.Context, fields []hpack.HeaderField) (tunnel, error) {
	s, err := h.open(fields)
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (p *pool) start(ctx context.Context, fields []hpack.HeaderField) (tunnel, error) {
	h, err := p.get(ctx)
	if err != nil {
		return nil, err
	}
	return h.start(ctx, fields)
}

// tunnel 建一条隧道。
func (c *client) tunnel(ctx context.Context, hello wire.Hello, early []byte, last bool) (*lane, error) {
	h := c.route.get(ctx)
	if h == nil && c.route.wanted() {
		h = c.route.race(ctx, c.pool.warm())
	}
	if h == nil {
		l, err := c.request(ctx, &c.pool, hello, early, last)
		if errors.As(err, new(errNotSent)) { // TCP 连不上，也许 UDP 这时候连上了
			if h = c.route.get(ctx); h == nil {
				h = c.route.late(ctx)
			}
			if h != nil {
				return c.request(ctx, h, hello, early, last)
			}
		}
		return l, err
	}
	// 加密握手的开头发两遍也没关系，所以 UDP 太久没回音时可以用 TCP 再来一次；别的数据不行。
	twice := len(early) > 0 && early[0] == 0x16 && !last
	ch := make(chan opened, 2)
	uctx, stopUDP := context.WithCancel(ctx)
	tctx, stopTCP := context.WithCancel(ctx)
	defer stopUDP()
	defer stopTCP()
	go func() { l, err := c.request(uctx, h, hello, early, last); ch <- opened{l, err, true} }()
	t := time.NewTimer(2*h.rtt + replyWait)
	defer t.Stop()
	running, backed := 1, false
	backup := func() {
		if !backed {
			backed = true
			running++
			again := hello
			rand.Read(again.ID[:])
			go func() { l, err := c.request(tctx, &c.pool, again, early, last); ch <- opened{l, err, false} }()
		}
	}
	sent := time.Now()
	for {
		select {
		case <-t.C:
			if twice {
				backup()
			}
		case o := <-ch:
			running--
			var code errStatus
			if o.udp {
				if o.err == nil || errors.As(o.err, &code) {
					c.route.report(h, true)
				} else {
					if !h.usable() {
						c.route.report(h, false)
					}
					if twice || errors.As(o.err, new(errNotSent)) {
						backup()
					}
				}
			}
			if o.err == nil {
				if !o.udp && h.alive.Load() < sent.UnixNano() { // TCP 都回来了，UDP 还一点动静都没有
					c.route.report(h, false)
				}
				if running > 0 {
					go func() {
						if l := <-ch; l.err == nil {
							l.l.Close()
						}
					}()
				}
				return o.l, nil
			}
			if running == 0 {
				return nil, o.err
			}
		}
	}
}

// errNotSent 表示什么都没发出去，换条路重来没有副作用。
type errNotSent struct{ error }

type errStatus int

func (e errStatus) Error() string { return "状态 " + http.StatusText(int(e)) }
