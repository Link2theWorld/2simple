package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/qpack"
	"golang.org/x/net/http2/hpack"
)

// 这里是 UDP 上的 HTTP/3 客户端，只实现隧道用得到的部分。每条隧道是一个请求，各走各的流：
// 丢一个包只耽误它自己那条，不像 TCP 那样后面的全都要等。
//
// 底下的加密和收发由平台提供，见 quicConn：苹果上是系统自带的，其他平台是 Go 的库。

// quicConn 是一条已经握完手的 QUIC 连接。
type quicConn interface {
	open(ctx context.Context) (quicStream, error)
	openUni(ctx context.Context) (quicStream, error)
	gone() <-chan struct{}
	close()
}

type quicStream interface {
	io.ReadWriter
	WriteLast(p []byte) error // 发完 p 就结束上行
	cancel(down, up bool)     // 不要下行、不要上行；已经正常结束的方向不用取消
}

// tunnel 是一条隧道的上下行，TCP 和 UDP 两种连接都给出这个。
type tunnel interface {
	io.ReadWriteCloser
	WriteLast(p []byte) error
	waitStatus() (int, error)
}

const (
	h3Data     = 0
	h3Headers  = 1
	h3Settings = 4

	uniControl = 0
	uniEncoder = 2
	uniDecoder = 3
)

func appendVarint(b []byte, v uint64) []byte {
	switch {
	case v < 1<<6:
		return append(b, byte(v))
	case v < 1<<14:
		return append(b, byte(v>>8)|0x40, byte(v))
	case v < 1<<30:
		return append(b, byte(v>>24)|0x80, byte(v>>16), byte(v>>8), byte(v))
	}
	return append(b, byte(v>>56)|0xc0, byte(v>>48), byte(v>>40), byte(v>>32), byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

func readVarint(r io.ByteReader) (uint64, error) {
	b, err := r.ReadByte()
	if err != nil {
		return 0, err
	}
	v := uint64(b & 0x3f)
	for range 1<<(b>>6) - 1 {
		if b, err = r.ReadByte(); err != nil {
			return 0, io.ErrUnexpectedEOF
		}
		v = v<<8 | uint64(b)
	}
	return v, nil
}

type h3conn struct {
	q     quicConn
	rtt   time.Duration // 握手花的时间，差不多是一个来回
	alive atomic.Int64  // 最近一次收到数据的时间
	bad   atomic.Bool   // 不要再开新的流
	n     atomic.Int64  // 正开着几个流
	ctl   []quicStream  // 开场时开的控制流，连接关了才能放
}

// newH3 开好控制流。和真浏览器一样，三个单向流都开。
func newH3(ctx context.Context, q quicConn, rtt time.Duration) (*h3conn, error) {
	h := &h3conn{q: q, rtt: rtt}
	settings := appendVarint(nil, h3Settings)
	settings = append(settings, byte(len(h3Hello)))
	settings = append(settings, h3Hello...)
	for _, b := range [][]byte{append([]byte{uniControl}, settings...), {uniEncoder}, {uniDecoder}} {
		s, err := q.openUni(ctx)
		if err == nil {
			h.ctl = append(h.ctl, s)
			_, err = s.Write(b)
		}
		if err != nil {
			h.close()
			return nil, err
		}
	}
	h.alive.Store(time.Now().UnixNano())
	return h, nil
}

// h3Hello 是设置帧的内容：不用动态表。
var h3Hello = []byte{1, 0, 7, 0}

func (h *h3conn) close() {
	h.q.close()
	for _, s := range h.ctl {
		s.cancel(false, false)
	}
}

const udpQuiet = 5 * time.Second

// retire 不再用这条连接：手上的请求都完了就关掉；要是一直没有动静，就是断了，直接关，让应用早点重连。
func (h *h3conn) retire() {
	h.bad.Store(true)
	if h.n.Load() == 0 {
		h.close()
		return
	}
	seen := h.alive.Load()
	time.AfterFunc(udpQuiet, func() {
		if h.alive.Load() == seen {
			h.close()
		}
	})
}

func (h *h3conn) usable() bool {
	select {
	case <-h.q.gone():
		return false
	default:
		return !h.bad.Load()
	}
}

type h3stream struct {
	h    *h3conn
	q    quicStream
	r    *bufio.Reader
	left uint64 // 当前数据帧还剩多少

	mu   sync.Mutex
	head []byte // 还没发的请求头，和第一段数据一起走
	once sync.Once

	upEnd, downEnd atomic.Bool
}

func (h *h3conn) open(ctx context.Context, fields []hpack.HeaderField) (*h3stream, error) {
	q, err := h.q.open(ctx)
	if err != nil {
		return nil, err
	}
	var b bytes.Buffer
	e := qpack.NewEncoder(&b)
	for _, f := range fields {
		e.WriteField(qpack.HeaderField{Name: f.Name, Value: f.Value})
	}
	head := appendVarint([]byte{h3Headers}, uint64(b.Len()))
	h.n.Add(1)
	return &h3stream{h: h, q: q, r: bufio.NewReaderSize(q, 2<<10), head: append(head, b.Bytes()...)}, nil
}

func (s *h3stream) frame(p []byte) []byte {
	b := append(make([]byte, 0, len(s.head)+len(p)+5), s.head...)
	s.head = nil
	b = append(b, h3Data)
	b = appendVarint(b, uint64(len(p)))
	return append(b, p...)
}

func (s *h3stream) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.q.Write(s.frame(p)); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (s *h3stream) WriteLast(p []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.upEnd.Store(true)
	return s.q.WriteLast(s.frame(p))
}

// waitStatus 等响应头。请求头还没发的话先发出去。
func (s *h3stream) waitStatus() (int, error) {
	s.mu.Lock()
	head := s.head
	s.head = nil
	var err error
	if head != nil {
		_, err = s.q.Write(head)
	}
	s.mu.Unlock()
	if err != nil {
		return 0, err
	}
	for {
		kind, size, err := s.next()
		if err != nil {
			return 0, err
		}
		if kind != h3Headers {
			return 0, errors.New("响应不对")
		}
		if size > 64<<10 {
			return 0, errors.New("响应头太长")
		}
		b := make([]byte, size)
		if _, err := io.ReadFull(s.r, b); err != nil {
			return 0, err
		}
		next := qpack.NewDecoder().Decode(b)
		for {
			f, err := next()
			if err == io.EOF {
				break
			}
			if err != nil {
				return 0, err
			}
			if f.Name == ":status" {
				var code int
				if _, err := fmt.Sscan(f.Value, &code); err != nil {
					return 0, err
				}
				if code >= 200 {
					return code, nil
				}
			}
		}
	}
}

// next 读下一个帧头，跳过不认识的帧。
func (s *h3stream) next() (kind, size uint64, err error) {
	for {
		if kind, err = readVarint(s.r); err != nil {
			s.downEnd.Store(err == io.EOF)
			return
		}
		s.h.alive.Store(time.Now().UnixNano())
		if size, err = readVarint(s.r); err != nil {
			return
		}
		if kind == h3Data || kind == h3Headers {
			return
		}
		if _, err = io.CopyN(io.Discard, s.r, int64(size)); err != nil {
			return
		}
	}
}

func (s *h3stream) Read(p []byte) (int, error) {
	for s.left == 0 {
		kind, size, err := s.next()
		if err != nil {
			return 0, err
		}
		if kind == h3Headers { // 结尾的附加头，用不到
			if _, err := io.CopyN(io.Discard, s.r, int64(size)); err != nil {
				return 0, err
			}
			continue
		}
		s.left = size
	}
	n, err := s.r.Read(p[:min(uint64(len(p)), s.left)])
	s.left -= uint64(n)
	if n > 0 {
		s.h.alive.Store(time.Now().UnixNano())
	}
	if err == io.EOF && s.left > 0 {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func (s *h3stream) Close() error {
	s.once.Do(func() {
		s.q.cancel(!s.downEnd.Load(), !s.upEnd.Load())
		if s.h.n.Add(-1) == 0 && s.h.bad.Load() {
			s.h.close()
		}
	})
	return nil
}
