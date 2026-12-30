//go:build appletls && darwin

package main

/*
#cgo CFLAGS: -fblocks -Wall
#cgo LDFLAGS: -framework Network -framework Security -framework CoreFoundation
#include "tls_apple.h"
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
	"runtime/debug"
	"sync"
	"time"
	"unsafe"
)

const userAgent = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/27.0 Safari/605.1.15"

// appleConn 是系统 Network.framework 的一条 TLS 连接，握手由系统完成。
type appleConn struct {
	p      *C.ts_conn
	h      cgo.Handle
	state  chan error    // 握手结果，只有一个
	gone   chan struct{} // 系统说这条连接彻底结束了
	read   chan int
	reads  int // 读到的结尾：0 正常，其他是错误码
	sent   chan struct{}
	broken chan struct{}
	once   sync.Once
	closed sync.Once
	rmu    sync.Mutex
	left   []byte
	err    error

	lmu       sync.Mutex // 管下面几个
	bad, dead bool
	asked     time.Time
}

const (
	sendAhead = 8 // 最多有几个记录交给了系统、还没发进网络
	readSize  = 64 << 10
)

// 手机上内存紧，回收得勤一点。
func init() { debug.SetGCPercent(40) }

// connExtra 是一条连接上所有流一共最多多给多少窗口；手机上给网络扩展的内存很少，所以给得少。
const connExtra = 5 << 20

// secure 连上服务端并完成 TLS 握手。这里看不到连接的中间步骤，所以整个过程超过一秒才另开一条。
func (c *client) secure(ctx context.Context) (net.Conn, error) {
	return race(ctx, time.Second, c.secureOnce)
}

func (c *client) secureOnce(ctx context.Context) (net.Conn, error) {
	host, port, err := net.SplitHostPort(c.server)
	if err != nil {
		return nil, err
	}
	var pin []byte
	if c.pin != "" {
		if pin, err = hex.DecodeString(c.pin); err != nil || len(pin) != 32 {
			return nil, errors.New("证书指纹格式不对")
		}
	}
	a := &appleConn{state: make(chan error, 1), gone: make(chan struct{}), read: make(chan int, 1),
		sent: make(chan struct{}, sendAhead), broken: make(chan struct{})}
	a.h = cgo.NewHandle(a)
	ch, cp, cn := C.CString(host), C.CString(port), C.CString(c.name)
	defer C.free(unsafe.Pointer(ch))
	defer C.free(unsafe.Pointer(cp))
	defer C.free(unsafe.Pointer(cn))
	var pp *C.uint8_t
	if pin != nil {
		pp = (*C.uint8_t)(C.CBytes(pin))
		defer C.free(unsafe.Pointer(pp))
	}
	a.p = C.ts_open(ch, cp, cn, pp, C.size_t(readSize), C.uintptr_t(a.h))
	select {
	case err = <-a.state:
	case <-ctx.Done():
		err = ctx.Err()
	}
	if err != nil {
		a.Close()
		return nil, err
	}
	return a, nil
}

//export tsState
func tsState(h C.uintptr_t, state, code C.int) {
	a := cgo.Handle(h).Value().(*appleConn)
	switch state {
	case 0: // 握手完成
		a.report(nil)
	case 1:
		a.report(fmt.Errorf("连接失败，系统错误 %d", int(code)))
	case 2:
		a.report(fmt.Errorf("服务端没用 HTTP/2"))
	case 3: // 之后不会再有任何回调
		a.report(net.ErrClosed)
		close(a.gone)
	}
}

func (a *appleConn) report(err error) {
	select {
	case a.state <- err:
	default:
	}
	if err != nil {
		a.once.Do(func() { close(a.broken) })
	}
}

//export tsRead
func tsRead(h C.uintptr_t, n, code C.int) {
	a := cgo.Handle(h).Value().(*appleConn)
	a.reads = int(code)
	a.read <- int(n)
}

//export tsSent
func tsSent(h C.uintptr_t, code C.int) {
	a := cgo.Handle(h).Value().(*appleConn)
	if code != 0 {
		a.once.Do(func() { close(a.broken) })
	}
	<-a.sent
}

func (a *appleConn) Read(p []byte) (int, error) {
	a.rmu.Lock()
	defer a.rmu.Unlock()
	if len(a.left) == 0 {
		if a.err != nil {
			return 0, a.err
		}
		select {
		case <-a.broken:
			return 0, net.ErrClosed
		default:
		}
		C.ts_receive(a.p)
		var n int
		select {
		case n = <-a.read:
		case <-a.gone:
			return 0, net.ErrClosed
		}
		if a.reads > 0 {
			a.err = fmt.Errorf("读取失败，系统错误 %d", a.reads)
		} else if a.reads < 0 {
			a.err = io.EOF
		}
		a.left = unsafe.Slice((*byte)(unsafe.Pointer(C.ts_buffer(a.p))), readSize)[:n]
		if n == 0 {
			if a.err == nil {
				a.err = io.EOF
			}
			return 0, a.err
		}
	}
	n := copy(p, a.left)
	a.left = a.left[n:]
	return n, nil
}

// Write 每次调用正好发出一个 TLS 记录（不超过 16 KB 的话）。
func (a *appleConn) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	select {
	case <-a.broken:
		return 0, net.ErrClosed
	case a.sent <- struct{}{}:
	}
	C.ts_send(a.p, unsafe.Pointer(&p[0]), C.size_t(len(p)))
	return len(p), nil
}

// Close 立刻断开；等系统确认不会再回调之后才释放内存。
func (a *appleConn) Close() error {
	a.closed.Do(func() {
		a.once.Do(func() { close(a.broken) })
		C.ts_cancel(a.p)
		go func() {
			<-a.gone
			a.rmu.Lock() // 等正在进行的读取退出
			a.left, a.err = nil, net.ErrClosed
			a.rmu.Unlock()
			a.lmu.Lock()
			a.dead = true
			a.lmu.Unlock()
			C.ts_free(a.p)
			a.h.Delete()
		}()
	})
	return nil
}

// lossy 看这条连接有没有明显的丢包，最多每 200 毫秒问一次系统。
func (a *appleConn) lossy() bool {
	a.lmu.Lock()
	defer a.lmu.Unlock()
	if a.bad || a.dead || time.Since(a.asked) < 200*time.Millisecond {
		return a.bad
	}
	a.asked = time.Now()
	a.bad = C.ts_lossy(a.p) != 0
	return a.bad
}

func (a *appleConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (a *appleConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (a *appleConn) SetDeadline(time.Time) error      { return errors.ErrUnsupported }
func (a *appleConn) SetReadDeadline(time.Time) error  { return errors.ErrUnsupported }
func (a *appleConn) SetWriteDeadline(time.Time) error { return errors.ErrUnsupported }
