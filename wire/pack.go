package wire

import (
	_ "embed"
	"errors"
)

// 每个小连接的第一段数据通常是一次 TLS 握手，里面有几百字节是固定不变的。
// 两端都带一份字典，把这部分换成“引用字典的哪一段”。
//
//	0xxxxxxx         后面 x+1 个字节照抄
//	1xxxxxxx 位置(2)  从字典的这个位置抄 x+4 个字节
//
//go:embed hello.dict
var helloDict []byte

const (
	packMin  = 300
	packMax  = 4 << 10
	packFlag = 1 << 15 // 放在帧的数据长度里
)

var dictIndex = func() map[[4]byte][]uint16 {
	m := map[[4]byte][]uint16{}
	for i := 0; i+4 <= len(helloDict); i++ {
		k := [4]byte(helloDict[i:])
		m[k] = append(m[k], uint16(i))
	}
	return m
}()

func pack(p []byte) []byte {
	out := make([]byte, 0, len(p)+len(p)/128+1)
	lit := 0
	flush := func(end int) {
		for lit < end {
			n := min(end-lit, 128)
			out = append(append(out, byte(n-1)), p[lit:lit+n]...)
			lit += n
		}
	}
	for i := 0; i+4 <= len(p); {
		best, at := 0, 0
		for _, j := range dictIndex[[4]byte(p[i:])] {
			n := 4
			for n < 131 && i+n < len(p) && int(j)+n < len(helloDict) && p[i+n] == helloDict[int(j)+n] {
				n++
			}
			if n > best {
				best, at = n, int(j)
			}
		}
		if best < 5 {
			i++
			continue
		}
		flush(i)
		out = append(out, 0x80|byte(best-4), byte(at>>8), byte(at))
		i += best
		lit = i
	}
	flush(len(p))
	return out
}

func unpack(p []byte) ([]byte, error) {
	bad := errors.New("压缩的数据不对")
	var out []byte
	for len(p) > 0 {
		c := int(p[0])
		p = p[1:]
		if c < 0x80 {
			if len(p) < c+1 {
				return nil, bad
			}
			out = append(out, p[:c+1]...)
			p = p[c+1:]
		} else {
			if len(p) < 2 {
				return nil, bad
			}
			at, n := int(p[0])<<8|int(p[1]), c&0x7f+4
			if at+n > len(helloDict) {
				return nil, bad
			}
			out = append(out, helloDict[at:at+n]...)
			p = p[2:]
		}
		if len(out) > packMax {
			return nil, bad
		}
	}
	return out, nil
}
