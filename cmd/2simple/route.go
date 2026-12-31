package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"sync"
	"time"

	"golang.org/x/net/http2/hpack"

	"github.com/Link2theWorld/2simple/wire"
)

// router 给每条隧道挑走 UDP 还是 TCP。平时走 UDP；连不上、没回音就马上换 TCP，过一阵再试 UDP。
type router struct {
	dial func(context.Context) (*h3conn, error) // 空的话只用 TCP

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
	udpRest    = 30 * time.Second
	udpRestMax = 10 * time.Minute
	udpStrikes = 2
	replyWait  = 600 * time.Millisecond // 除了来回时间，再给目标网站留多少时间
)

// get 返回能用的 UDP 连接，没有就返回空的，并在后台去连。
func (r *router) get(ctx context.Context) *h3conn {
	if r.dial == nil {
		return nil
	}
	r.mu.Lock()
	if c := r.conn; c != nil {
		if c.usable() {
			r.mu.Unlock()
			return c
		}
		r.conn = nil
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
	c.bad.Store(true)
	r.conn = nil
	r.rest()
	log.Print("UDP 没有回音，先用 TCP")
}

type opened struct {
	s   tunnel
	err error
	udp bool
}

// tunnel 建一条隧道，等到服务端说可以了才返回。early 是应用最先说的一段话，last 表示它说完了。
// w 是已经写过 early 的上行。
func (c *client) tunnel(ctx context.Context, target string, early []byte, last bool) (tunnel, *wire.Writer, error) {
	hello, err := wire.Hello(target, nil)
	if err != nil {
		return nil, nil, err
	}
	fields := append(c.headers[:len(c.headers):len(c.headers)], hpack.HeaderField{Name: "cookie", Value: "s=" + hello, Sensitive: true})
	ws := map[tunnel]*wire.Writer{}
	var mu sync.Mutex
	try := func(ctx context.Context, h *h3conn) (tunnel, error) {
		var s tunnel
		if h != nil {
			hs, err := h.open(ctx, fields)
			if err != nil {
				return nil, err
			}
			s = hs
		} else {
			h, err := c.pool.get(ctx)
			if err != nil {
				return nil, err
			}
			hs, err := h.open(fields)
			if err != nil {
				return nil, err
			}
			s = hs
		}
		stop := context.AfterFunc(ctx, func() { s.Close() })
		w := wire.NewRequestWriter(s)
		if len(early) > 0 {
			_, err = w.Write(early)
		}
		if err == nil && last {
			err = w.CloseWrite()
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
		mu.Lock()
		ws[s] = w
		mu.Unlock()
		return s, nil
	}
	h := c.route.get(ctx)
	if h == nil {
		s, err := try(ctx, nil)
		return s, ws[s], err
	}
	// 加密握手的开头发两遍也没关系，所以 UDP 太久没回音时可以用 TCP 再来一次；别的数据不行。
	again := len(early) > 0 && early[0] == 0x16 && !last
	ch := make(chan opened, 2)
	uctx, stopUDP := context.WithCancel(ctx)
	tctx, stopTCP := context.WithCancel(ctx)
	defer stopUDP()
	defer stopTCP()
	go func() { s, err := try(uctx, h); ch <- opened{s, err, true} }()
	t := time.NewTimer(2*h.rtt + replyWait)
	defer t.Stop()
	running := 1
	backup := func() {
		if again {
			again = false
			running++
			go func() { s, err := try(tctx, nil); ch <- opened{s, err, false} }()
		}
	}
	sent := time.Now()
	for {
		select {
		case <-t.C:
			backup()
		case o := <-ch:
			running--
			var code errStatus
			if o.udp {
				if o.err == nil || errors.As(o.err, &code) {
					c.route.report(h, true)
				} else if !h.usable() {
					c.route.report(h, false)
					backup()
				}
			}
			if o.err == nil {
				if !o.udp && h.alive.Load() < sent.UnixNano() { // TCP 都回来了，UDP 还一点动静都没有
					c.route.report(h, false)
				}
				if running > 0 {
					go func() {
						if l := <-ch; l.err == nil {
							l.s.Close()
						}
					}()
				}
				mu.Lock()
				defer mu.Unlock()
				return o.s, ws[o.s], nil
			}
			if running == 0 {
				return nil, nil, o.err
			}
		}
	}
}

type errStatus int

func (e errStatus) Error() string { return "状态 " + http.StatusText(int(e)) }
