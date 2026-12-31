//go:build appletls && darwin

package main

/*
#include "quic_apple.h"
*/
import "C"

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime/cgo"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

// 系统自带的 QUIC，握手和系统的网页组件一致，所以默认就用。
const udpDefault = true

func (c *client) dialUDP(ctx context.Context) (*h3conn, error) {
	host, port, err := net.SplitHostPort(c.server)
	if err != nil {
		return nil, err
	}
	var pp *C.uint8_t
	if c.pin != "" {
		pin, err := hex.DecodeString(c.pin)
		if err != nil || len(pin) != 32 {
			return nil, errors.New("证书指纹格式不对")
		}
		pp = (*C.uint8_t)(C.CBytes(pin))
		defer C.free(unsafe.Pointer(pp))
	}
	a := &appleQUIC{state: make(chan error, 1), done: make(chan struct{}), final: make(chan struct{})}
	a.h = cgo.NewHandle(a)
	ch, cp, cn := C.CString(host), C.CString(port), C.CString(c.name)
	defer C.free(unsafe.Pointer(ch))
	defer C.free(unsafe.Pointer(cp))
	defer C.free(unsafe.Pointer(cn))
	start := time.Now()
	a.p = C.tq_open(ch, cp, cn, pp, C.uintptr_t(a.h))
	select {
	case err = <-a.state:
	case <-ctx.Done():
		err = ctx.Err()
	}
	if err != nil {
		a.close()
		return nil, err
	}
	rtt := time.Since(start)
	return newH3(ctx, a, rtt)
}

type appleQUIC struct {
	p     *C.tq_conn
	h     cgo.Handle
	state chan error    // 握手结果，只有一个
	done  chan struct{} // 连接不能用了
	final chan struct{} // 系统不会再有回调了
	once  sync.Once
	stop  sync.Once

	mu     sync.Mutex // 管 closed；开流和关连接不能同时进行
	closed bool
}

//export tqState
func tqState(h C.uintptr_t, state, code C.int) {
	a := cgo.Handle(h).Value().(*appleQUIC)
	var err error
	switch state {
	case 1:
		err = fmt.Errorf("连接失败，系统错误 %d", int(code))
	case 3:
		err = net.ErrClosed
	}
	select {
	case a.state <- err:
	default:
	}
	if err != nil {
		a.once.Do(func() { close(a.done) })
	}
	if state == 3 {
		close(a.final)
	}
}

func (a *appleQUIC) gone() <-chan struct{} { return a.done }

func (a *appleQUIC) close() {
	a.stop.Do(func() {
		a.once.Do(func() { close(a.done) })
		a.mu.Lock()
		a.closed = true
		a.mu.Unlock()
		C.tq_close(a.p)
		go func() {
			<-a.final
			C.tq_free(a.p)
			a.h.Delete()
		}()
	})
}

func (a *appleQUIC) open(ctx context.Context) (quicStream, error)    { return a.stream(0) }
func (a *appleQUIC) openUni(ctx context.Context) (quicStream, error) { return a.stream(1) }

func (a *appleQUIC) stream(uni C.int) (quicStream, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil, net.ErrClosed
	}
	s := &appleStream{read: make(chan struct{}, 1), sent: make(chan struct{}, sendAhead), broken: make(chan struct{}), final: make(chan struct{})}
	s.h = cgo.NewHandle(s)
	if s.p = C.tq_stream_open(a.p, uni, C.uintptr_t(s.h)); s.p == nil {
		s.h.Delete()
		return nil, net.ErrClosed
	}
	return s, nil
}

type appleStream struct {
	p      *C.tq_stream
	h      cgo.Handle
	read   chan struct{}
	sent   chan struct{}
	broken chan struct{}
	final  chan struct{}
	once   sync.Once
	stop   sync.Once
	freed  atomic.Bool

	wmu     sync.Mutex
	rmu     sync.Mutex
	n, off  int // 刚收到的那段有多长、用到哪了
	end     int // 1 是正常结束，2 是出错
	pending bool
}

func (s *appleStream) fail() { s.once.Do(func() { close(s.broken) }) }

//export tqStreamGone
func tqStreamGone(h C.uintptr_t, final C.int) {
	s := cgo.Handle(h).Value().(*appleStream)
	s.fail()
	if final != 0 {
		close(s.final)
	}
}

//export tqRead
func tqRead(h C.uintptr_t, n, end C.int) {
	s := cgo.Handle(h).Value().(*appleStream)
	s.n, s.off, s.end = int(n), 0, int(end)
	s.read <- struct{}{}
}

//export tqSent
func tqSent(h C.uintptr_t, code C.int) {
	s := cgo.Handle(h).Value().(*appleStream)
	if code != 0 {
		s.fail()
	}
	<-s.sent
}

func (s *appleStream) Read(p []byte) (int, error) {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	if s.freed.Load() {
		return 0, net.ErrClosed
	}
	if s.off == s.n {
		switch s.end {
		case 1:
			return 0, io.EOF
		case 2:
			return 0, net.ErrClosed
		}
		if !s.pending {
			s.pending = true
			C.tq_receive(s.p, 64<<10)
		}
		select {
		case <-s.read:
		case <-s.final:
			return 0, net.ErrClosed
		}
		s.pending = false
		if s.n == 0 {
			if s.end == 1 {
				return 0, io.EOF
			}
			return 0, net.ErrClosed
		}
	}
	n := min(len(p), s.n-s.off)
	if n == 0 {
		return 0, nil
	}
	C.tq_take(s.p, unsafe.Pointer(&p[0]), C.size_t(s.off), C.size_t(n))
	if s.off += n; s.off == s.n {
		C.tq_done(s.p)
	}
	return n, nil
}

func (s *appleStream) write(p []byte, last C.int) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	select {
	case <-s.broken:
		return net.ErrClosed
	default:
	}
	select {
	case <-s.broken:
		return net.ErrClosed
	case s.sent <- struct{}{}:
	}
	if s.freed.Load() {
		return net.ErrClosed
	}
	C.tq_send(s.p, unsafe.Pointer(&p[0]), C.size_t(len(p)), last)
	return nil
}

func (s *appleStream) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := s.write(p, 0); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (s *appleStream) WriteLast(p []byte) error { return s.write(p, 1) }

// cancel 收掉这个流；等系统确认不会再回调之后才释放内存。
func (s *appleStream) cancel(down, up bool) {
	s.stop.Do(func() {
		hard := C.int(0)
		if down || up {
			hard = 1
			s.fail()
		}
		C.tq_cancel(s.p, hard)
		go func() {
			<-s.final
			s.rmu.Lock()
			s.wmu.Lock()
			s.freed.Store(true)
			C.tq_stream_free(s.p)
			s.wmu.Unlock()
			s.rmu.Unlock()
			s.h.Delete()
		}()
	})
}
