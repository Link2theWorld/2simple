package main

import (
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Link2theWorld/too-simple/wire"
)

// servConn 夹在标准库的 HTTP/2 和 TLS 之间，做三件事：
// 把过于频繁的窗口更新攒起来；找出客户端的“请回应”帧，按节奏表补填充；切成合适的记录。
type servConn struct {
	*tls.Conn
	ok atomic.Bool // 有请求通过了凭证检查，之前不理会“请回应”

	early []byte // 客户端最先发来的几个字节
	wide  widener

	// 读：只在旁边看，原样交给标准库，它会跳过不认识的帧
	skip  int
	rhead []byte
	rleft int
	ask   bool
	body  []byte

	mu     sync.Mutex
	head   []byte // 还没凑齐的帧头
	left   int    // 当前帧还剩多少正文要原样放行
	owed   map[uint32]uint32
	out    []byte
	hold   []byte      // 开头的设置帧和各个流的响应头，和后面的内容一起发
	timer  *time.Timer // 后面一直没内容，也不能攒太久
	small  bool
	lone   bool   // 这次写的只有一个响应头
	ack    []byte // 比窗口更新先到的设置确认，等它发完再发
	total  int
	budget int
	asks   [][2]byte
	recent int // 最近发了多少真数据
	boost  *booster
	since  time.Time
}

const (
	windowStep  = 1 << 20
	smallRecord = 1378      // 小记录的正文
	smallUntil  = 2 << 20   // 发够这么多就改用大记录
	padBudget   = 300 << 10 // 每条连接起步可以补多少填充，之后按真数据的一成增加
)

const holdFor = 5 * time.Millisecond

type connKey struct{}

func newServConn(c *tls.Conn) *servConn {
	return &servConn{Conn: c, wide: widener{raw: rawConn(c)}, boost: newBooster(c), skip: 24, owed: map[uint32]uint32{}, budget: padBudget}
}

// wait 等客户端先开口，之后才轮到我们发设置。
func (c *servConn) wait(d time.Duration) error {
	b := make([]byte, 512)
	c.SetReadDeadline(time.Now().Add(d))
	n, err := c.Conn.Read(b)
	c.SetReadDeadline(time.Time{})
	c.early = b[:n]
	return err
}

func (c *servConn) Read(p []byte) (int, error) {
	if len(c.early) > 0 {
		n := copy(p, c.early)
		c.early = c.early[n:]
		c.watch(p[:n])
		return n, nil
	}
	n, err := c.Conn.Read(p)
	c.wide.got(n)
	c.watch(p[:n])
	return n, err
}

func (c *servConn) watch(p []byte) {
	if c.skip > 0 {
		n := min(c.skip, len(p))
		c.skip -= n
		p = p[n:]
	}
	for len(p) > 0 {
		if c.rleft > 0 {
			n := min(c.rleft, len(p))
			if c.ask && len(c.body) < 2 {
				c.body = append(c.body, p[:min(n, 2-len(c.body))]...)
			}
			c.rleft -= n
			p = p[n:]
			if c.rleft == 0 && c.ask && len(c.body) == 2 {
				c.answer([2]byte(c.body))
			}
			continue
		}
		n := min(9-len(c.rhead), len(p))
		c.rhead = append(c.rhead, p[:n]...)
		p = p[n:]
		if len(c.rhead) == 9 {
			c.rleft = int(c.rhead[0])<<16 | int(c.rhead[1])<<8 | int(c.rhead[2])
			c.ask = c.rhead[3] == wire.FrameAsk
			c.body, c.rhead = c.body[:0], c.rhead[:0]
		}
	}
}

func (c *servConn) answer(a [2]byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.asks) < 4 {
		c.asks = append(c.asks, a)
	}
	if c.ok.Load() {
		go c.fill()
	}
}

// allow 在凭证检查通过后调用。
func (c *servConn) allow() {
	if !c.ok.Swap(true) {
		c.fill()
	}
}

func (c *servConn) fill() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fillLocked()
}

// fillLocked 只能在开场的设置帧之后、两个帧之间插入填充；不在的话留给下一次 Write 收尾时做。
func (c *servConn) fillLocked() {
	if c.total == 0 || c.left > 0 || len(c.head) > 0 || len(c.hold) > 0 || !c.ok.Load() {
		return
	}
	for _, a := range c.asks {
		if int(a[0]) >= len(wire.Rhythms) {
			continue
		}
		r := &wire.Rhythms[a[0]]
		if int(a[1]) >= len(r.Beats) {
			continue
		}
		c.small = r.Small
		b := &r.Beats[a[1]]
		if time.Since(c.since) < 60*time.Millisecond && c.recent >= b.Size {
			continue // 真数据正在大量地发，不用补
		}
		for _, z := range b.Down {
			if z < 26 || c.budget <= 0 && z > 400 {
				continue
			}
			c.budget -= z
			if _, err := c.Conn.Write(wire.AppendPad(nil, z-recordCost)); err != nil {
				break
			}
		}
	}
	c.asks = c.asks[:0]
}

// send 把攒好的内容切成记录发出去。
func (c *servConn) send(p []byte) error {
	if time.Since(c.since) > 100*time.Millisecond {
		c.since, c.recent = time.Now(), 0
	}
	c.recent += len(p)
	c.total += len(p)
	c.budget += len(p) / 10
	c.boost.note(len(p))
	for len(p) > 0 {
		n := len(p)
		if c.small && c.total < smallUntil {
			n = min(n, smallRecord)
		}
		if _, err := c.Conn.Write(p[:n]); err != nil {
			return err
		}
		p = p[n:]
	}
	return nil
}

func (c *servConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	total := len(p)
	c.out = c.out[:0]
	for len(p) > 0 {
		if c.left > 0 {
			n := min(c.left, len(p))
			c.out = append(c.out, p[:n]...)
			c.left -= n
			p = p[n:]
			continue
		}
		want := 9
		if len(c.head) >= 9 {
			want = 13
		}
		n := min(want-len(c.head), len(p))
		c.head = append(c.head, p[:n]...)
		p = p[n:]
		if len(c.head) < want {
			break
		}
		size := int(c.head[0])<<16 | int(c.head[1])<<8 | int(c.head[2])
		kind, flags, id := c.head[3], c.head[4], binary.BigEndian.Uint32(c.head[5:])&0x7fffffff
		const data, headers, reset, settings, window = 0, 1, 3, 4, 8
		switch {
		case kind == window && size == 4:
			if want == 9 {
				continue // 再凑 4 字节的增量
			}
			c.owed[id] += binary.BigEndian.Uint32(c.head[9:])
			if c.owed[id] >= windowStep {
				binary.BigEndian.PutUint32(c.head[9:], c.owed[id])
				c.release()
				c.out = append(c.out, c.head...)
				delete(c.owed, id)
				if c.ack != nil {
					if err := c.send(c.out); err != nil {
						return 0, err
					}
					c.out, c.ack = append(c.out[:0], c.ack...), nil
				}
			}
		case kind == settings && flags&1 == 0 && c.total == 0 && len(c.hold) == 0:
			// 标准库紧接着会发整条连接的窗口更新，合成一个记录
			if len(p) < size {
				c.out = append(c.out, c.head...)
				c.left = size
				break
			}
			c.hold = settingsFrame(p[:size])
			p = p[size:]
		case kind == settings && c.total == 0 && len(c.hold) > 0:
			c.ack = bytes.Clone(c.head)
		default:
			c.release() // 攒着的必须排在前面
			c.lone = kind == headers && flags&5 == 4 && len(p) == size && len(c.out) == 0 && c.total > 0
			if kind == reset || (kind == headers || kind == data) && flags&1 != 0 {
				delete(c.owed, id)
			}
			if kind == settings && len(c.out) > 0 { // 确认单独一个记录
				if err := c.send(c.out); err != nil {
					return 0, err
				}
				c.out = c.out[:0]
			}
			c.out = append(c.out, c.head...)
			c.left = size
		}
		c.head = c.head[:0]
	}
	if c.lone {
		c.lone = false
		c.hold = append(c.hold, c.out...)
		if c.timer == nil {
			c.timer = time.AfterFunc(holdFor, c.flushHeld)
		} else {
			c.timer.Reset(holdFor)
		}
	} else if len(c.out) > 0 {
		if err := c.send(c.out); err != nil {
			return 0, err
		}
	}
	if len(c.asks) > 0 {
		c.fillLocked()
	}
	return total, nil
}

func (c *servConn) flushHeld() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.hold) > 0 && c.left == 0 && len(c.head) == 0 {
		b := c.hold
		c.hold = nil
		c.send(b)
		c.fillLocked()
	}
}

// release 把攒着的设置帧放进待发的内容。
func (c *servConn) release() {
	c.out = append(c.out, c.hold...)
	c.hold = nil
}

// settingsFrame 只留下和默认值不同、客户端需要知道的几项。
func settingsFrame(p []byte) []byte {
	b := make([]byte, 9, 9+len(p))
	b[3] = 4
	for ; len(p) >= 6; p = p[6:] {
		switch binary.BigEndian.Uint16(p) {
		case 3, 4, 5: // 并发数、流窗口、帧大小
			b = append(b, p[:6]...)
		}
	}
	b[2] = byte(len(b) - 9)
	return b
}
