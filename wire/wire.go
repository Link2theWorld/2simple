// Package wire implements the wire format of 2Simple, an experimental
// encrypted transport protocol that carries TCP connections over TLS and HTTP/2
// or HTTP/3.
//
// Each tunnel is one HTTP/2 or HTTP/3 POST. The request body carries upstream
// data, the response body carries downstream data, and both are sequences of
// frames:
//
//	data length (2) | padding length (2) | data | padding
//
// A frame with data length 0 ends that direction cleanly. The destination
// address is encoded in a request header; see [Hello]. A large transfer can be
// cut into numbered chunks and carried by several connections; see [Chunk].
//
// 以下是普通话说明。
//
// wire 是 2Simple 验证版的隧道数据格式。
//
// 一条隧道就是一个 HTTP/2 或 HTTP/3 的 POST：请求正文是上行，响应正文是下行，两边都由帧组成。
//
//	帧：数据长度(2) 填充长度(2) 数据 填充
//	数据长度的最高位是 1，表示数据用字典压缩过，见 pack；只有上行的第一帧会这样。
//	数据长度为 0 的帧表示这个方向正常结束；没见到它就断了，算意外中断。
//
// 目标地址编码后放在请求头里，见 Hello。大流量时数据可以切成小块由几条连接一起搬，见 Chunk。
//
// 每个方向开头的几帧带随机长度的填充，之后填充长度都是 0。
package wire

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"math/rand/v2"
	"sync"
)

const (
	PaddedFrames = 8
	headerLen    = 4
	MaxData      = 16<<10 - headerLen // 一帧正好装进一个 HTTP/2 数据帧
	maxPad       = 1024
)

// 分路帧：长度的次高位是 1，数据的开头是种类(1) 位置(8)。大流量时一条隧道的数据拆成块，
// 由几条连接一起搬，位置从改成分路的那一刻算起。
const (
	Start = 1 + iota // 从这里开始，这个方向的数据都用 Chunk 发
	Chunk            // 一块数据
	End              // 一共就这么多
	Ack              // 到这个位置之前都收齐了，数据是这一路上一共收到多少(8)
)

const (
	extFlag  = 1 << 14
	extHead  = 9
	MaxChunk = MaxData - extHead
)

// Writer 可以由几个协程同时使用。
type Writer struct {
	Flush  func() error // 不为空的话，每写一帧就调用一次
	mu     sync.Mutex
	keep   bool // 数据写完之后先不结束这个流，后面还要发 Ack
	closed bool
	w      io.Writer
	n      int
	up     bool // 上行：小帧的填充短一些
	buf    []byte
}

func NewWriter(w io.Writer) *Writer { return &Writer{w: w} }

// NewRequestWriter 给上行用，和 NewWriter 只差填充的长短。
func NewRequestWriter(w io.Writer) *Writer { return &Writer{w: w, up: true} }

func (w *Writer) frame(d []byte, last bool) error {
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
	return w.put(last)
}

func (w *Writer) put(last bool) error {
	if last {
		w.closed = true
		if l, ok := w.w.(lastWriter); ok {
			return l.WriteLast(w.buf)
		}
	}
	if _, err := w.w.Write(w.buf); err != nil || w.Flush == nil {
		return err
	}
	return w.Flush()
}

func (w *Writer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	total := 0
	for len(p) > 0 {
		d := p[:min(len(p), MaxData)]
		if err := w.frame(d, false); err != nil {
			return total, err
		}
		total += len(d)
		p = p[len(d):]
	}
	return total, nil
}

// CloseWrite 告诉对方这个方向正常结束。
func (w *Writer) CloseWrite() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.frame(nil, !w.keep)
}

// Keep 让 CloseWrite 只说数据写完了、不结束这个流；已经结束了就返回 false。
func (w *Writer) Keep() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.keep = !w.closed
	return w.keep
}

// Finish 结束这个流，已经结束了就什么都不做。
func (w *Writer) Finish() error {
	w.mu.Lock()
	done := w.closed
	w.mu.Unlock()
	if done {
		return nil
	}
	return w.Ext(Ack, 0, nil, true)
}

// Ext 发一个分路帧，last 表示发完就结束这个流。
func (w *Writer) Ext(kind byte, at uint64, d []byte, last bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return io.ErrClosedPipe
	}
	w.buf = binary.BigEndian.AppendUint16(w.buf[:0], uint16(extHead+len(d))|extFlag)
	w.buf = append(w.buf, 0, 0, kind)
	w.buf = binary.BigEndian.AppendUint64(w.buf, at)
	w.buf = append(w.buf, d...)
	return w.put(last)
}

// lastWriter 能把最后一段数据和“写完了”一起发出去，省一个小包。
type lastWriter interface{ WriteLast(p []byte) error }

type Reader struct {
	r    io.Reader
	data int
	pad  int
	end  bool
	buf  []byte // 解压出来、还没读走的

	OnExt func(kind byte, at uint64, d []byte) error // 收到分路帧时调用，d 归它所有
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
		packed, ext := r.data&packFlag != 0, r.data&extFlag != 0
		r.data &^= packFlag | extFlag
		if ext {
			b := make([]byte, r.data)
			if r.OnExt == nil || packed || r.pad > 0 || len(b) < extHead {
				return 0, errors.New("帧格式不对")
			}
			r.data = 0
			if _, err := io.ReadFull(r.r, b); err != nil {
				return 0, noEOF(err)
			}
			if err := r.OnExt(b[0], binary.BigEndian.Uint64(b[1:]), b[extHead:]); err != nil {
				return 0, err
			}
			continue
		}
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

// Rest 在数据正常结束之后继续收分路帧，直到这个流结束。
func (r *Reader) Rest() error {
	for {
		r.end = false
		if n, err := r.Read(make([]byte, 1)); n > 0 {
			return errors.New("结束之后还有数据")
		} else if err != io.EOF {
			return err
		}
	}
}

func noEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// MaxEarly 是客户端最多等着和请求一起发的数据。
const MaxEarly = 4 << 10

// Hello 是放在请求头里的内容。
type Hello struct {
	Target string  // 目标 主机:端口；空的话是给已有的隧道再加一路
	ID     [8]byte // 隧道的编号
	Up     bool    // 加的这一路搬上行还是下行
	Room   int     // 分路时客户端最多替没到齐的数据留多少兆字节
}

// String 编成：标志(1) 编号(8) 地址长度(1) 地址 填充。标志的最高位是上行，低七位是 Room。
func (h Hello) String() string {
	f := byte(h.Room & 0x7f)
	if h.Up {
		f |= 0x80
	}
	b := append([]byte{f}, h.ID[:]...)
	b = append(append(b, byte(len(h.Target))), h.Target...)
	b = append(b, make([]byte, rand.IntN(8))...)
	return base64.RawURLEncoding.EncodeToString(b)
}

// ParseHello 是 String 的反过程。
func ParseHello(s string) (h Hello, err error) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(b) < 10 || len(b) < 10+int(b[9]) {
		return h, errors.New("请求头格式不对")
	}
	h.Up, h.Room, h.ID = b[0]&0x80 != 0, int(b[0]&0x7f), [8]byte(b[1:])
	h.Target = string(b[10 : 10+int(b[9])])
	return h, nil
}
