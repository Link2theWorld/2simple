// Package wire implements the wire format of Too Simple, an experimental
// encrypted transport protocol that carries TCP connections over TLS and HTTP/2.
//
// Each tunnel is one HTTP/2 POST. The request body carries upstream data, the
// response body carries downstream data, and both are sequences of frames:
//
//	data length (2) | padding length (2) | data | padding
//
// A frame with data length 0 ends that direction cleanly. The destination
// address is encoded in a request header; see [Hello].
//
// 以下是普通话说明。
//
// wire 是 Too Simple 验证版的隧道数据格式。
//
// 一条隧道就是一个 HTTP/2 的 POST：请求正文是上行，响应正文是下行，两边都由帧组成。
//
//	帧：数据长度(2) 填充长度(2) 数据 填充
//	数据长度的最高位是 1，表示数据用字典压缩过，见 pack；只有上行的第一帧会这样。
//	数据长度为 0 的帧表示这个方向正常结束；没见到它就断了，算意外中断。
//
// 目标地址编码后放在请求头里，见 Hello；也可以把应用最早的一段数据一起放进去。
//
// 每个方向开头的几帧带随机长度的填充，之后填充长度都是 0。
package wire

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"math/rand/v2"
)

const (
	PaddedFrames = 8
	headerLen    = 4
	MaxData      = 16<<10 - headerLen // 一帧正好装进一个 HTTP/2 数据帧
	maxPad       = 1024
)

type Writer struct {
	w   io.Writer
	n   int
	up  bool // 上行：小帧的填充短一些
	buf []byte
}

func NewWriter(w io.Writer) *Writer { return &Writer{w: w} }

// NewRequestWriter 给上行用，和 NewWriter 只差填充的长短。
func NewRequestWriter(w io.Writer) *Writer { return &Writer{w: w, up: true} }

func (w *Writer) frame(d []byte) error {
	pad, flag := 0, 0
	if w.up && w.n == 0 && len(d) >= packMin && len(d) <= packMax {
		if c := pack(d); len(c) < len(d)*19/20 {
			d, flag = c, packFlag
		}
	}
	if w.n < PaddedFrames {
		w.n++
		switch {
		case w.up: // 上行的长短由节奏表管
			pad = rand.IntN(16)
		case len(d) < 512:
			pad = 128 + rand.IntN(maxPad-128)
		default:
			pad = rand.IntN(256)
		}
	}
	w.buf = binary.BigEndian.AppendUint16(w.buf[:0], uint16(len(d)|flag))
	w.buf = binary.BigEndian.AppendUint16(w.buf, uint16(pad))
	w.buf = append(w.buf, d...)
	w.buf = append(w.buf, make([]byte, pad)...)
	if l, ok := w.w.(lastWriter); ok && len(d) == 0 {
		return l.WriteLast(w.buf)
	}
	_, err := w.w.Write(w.buf)
	return err
}

func (w *Writer) Write(p []byte) (int, error) {
	total := 0
	for len(p) > 0 {
		d := p[:min(len(p), MaxData)]
		if err := w.frame(d); err != nil {
			return total, err
		}
		total += len(d)
		p = p[len(d):]
	}
	return total, nil
}

// CloseWrite 告诉对方这个方向正常结束。
func (w *Writer) CloseWrite() error { return w.frame(nil) }

// lastWriter 能把最后一段数据和“写完了”一起发出去，省一个小包。
type lastWriter interface{ WriteLast(p []byte) error }

type Reader struct {
	r    io.Reader
	data int
	pad  int
	end  bool
	buf  []byte // 解压出来、还没读走的
}

func NewReader(r io.Reader) *Reader { return &Reader{r: r} }

func (r *Reader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(r.buf) > 0 {
		n := copy(p, r.buf)
		r.buf = r.buf[n:]
		return n, nil
	}
	for r.data == 0 {
		if r.pad > 0 {
			n, err := io.CopyN(io.Discard, r.r, int64(r.pad))
			r.pad -= int(n)
			if err != nil {
				return 0, noEOF(err)
			}
		}
		if r.end {
			return 0, io.EOF
		}
		var h [headerLen]byte
		if _, err := io.ReadFull(r.r, h[:]); err != nil {
			return 0, noEOF(err)
		}
		r.data = int(binary.BigEndian.Uint16(h[0:]))
		r.pad = int(binary.BigEndian.Uint16(h[2:]))
		packed := r.data&packFlag != 0
		r.data &^= packFlag
		if r.data > MaxData || r.pad > maxPad || packed && (r.data == 0 || r.data > packMax) {
			return 0, errors.New("帧格式不对")
		}
		r.end = r.data == 0
		if packed {
			b := make([]byte, r.data)
			if _, err := io.ReadFull(r.r, b); err != nil {
				return 0, noEOF(err)
			}
			r.data = 0
			var err error
			if r.buf, err = unpack(b); err != nil {
				return 0, err
			}
			n := copy(p, r.buf)
			r.buf = r.buf[n:]
			return n, nil
		}
	}
	n, err := r.r.Read(p[:min(len(p), r.data)])
	r.data -= n
	if err == io.EOF && n > 0 {
		err = nil // 后面还该有结束帧，下次读再判断
	}
	return n, noEOF(err)
}

func noEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// MaxEarly 是请求头里最多带多少早到的数据，多出来的走正文。
const MaxEarly = 4 << 10

// Hello 编出放在请求头里的内容：地址长度(1) 主机:端口 数据长度(2) 最早的数据 填充。
func Hello(target string, early []byte) (string, error) {
	if len(target) == 0 || len(target) > 255 || len(early) > MaxEarly {
		return "", errors.New("长度不对")
	}
	b := append([]byte{byte(len(target))}, target...)
	b = binary.BigEndian.AppendUint16(b, uint16(len(early)))
	b = append(b, early...)
	b = append(b, make([]byte, rand.IntN(8))...)
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// ParseHello 是 Hello 的反过程。
func ParseHello(s string) (target string, early []byte, err error) {
	bad := errors.New("请求头格式不对")
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(b) < 1 || b[0] == 0 || len(b) < 1+int(b[0])+2 {
		return "", nil, bad
	}
	target, b = string(b[1:1+b[0]]), b[1+int(b[0]):]
	n := int(binary.BigEndian.Uint16(b))
	if len(b) < 2+n {
		return "", nil, bad
	}
	return target, b[2 : 2+n], nil
}
