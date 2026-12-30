package main

import (
	"crypto/tls"
	"encoding/binary"
)

// lazyWindow 把标准库过于频繁的窗口更新攒起来，够多了才真正发出去，省掉大量小包。
// 标准库保证同一时刻只有一个地方在写。
type lazyWindow struct {
	*tls.Conn
	head []byte // 还没凑齐的帧头
	left int    // 当前帧还剩多少正文要原样放行
	owed map[uint32]uint32
	out  []byte
}

const windowStep = 1 << 20

func (c *lazyWindow) Write(p []byte) (int, error) {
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
		const headers, data, reset, window = 1, 0, 3, 8
		if kind == window && size == 4 {
			if want == 9 {
				continue // 再凑 4 字节的增量
			}
			if c.owed == nil {
				c.owed = map[uint32]uint32{}
			}
			c.owed[id] += binary.BigEndian.Uint32(c.head[9:])
			if c.owed[id] >= windowStep {
				binary.BigEndian.PutUint32(c.head[9:], c.owed[id])
				c.out = append(c.out, c.head...)
				delete(c.owed, id)
			}
		} else {
			if kind == reset || (kind == headers || kind == data) && flags&1 != 0 {
				delete(c.owed, id)
			}
			c.out = append(c.out, c.head...)
			c.left = size
		}
		c.head = c.head[:0]
	}
	if len(c.out) > 0 {
		if _, err := c.Conn.Write(c.out); err != nil {
			return 0, err
		}
	}
	return total, nil
}
