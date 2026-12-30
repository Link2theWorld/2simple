package main

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// tune 让这个连接用 BBR：丢包时不急着降速。lowat 让待发数据少堆在内核里。
func tune(cc string, lowat int) func(string, string, syscall.RawConn) error {
	return func(_, _ string, c syscall.RawConn) error {
		return c.Control(func(fd uintptr) {
			if cc != "" {
				_ = unix.SetsockoptString(int(fd), unix.IPPROTO_TCP, unix.TCP_CONGESTION, cc)
			}
			if lowat > 0 {
				_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT, lowat<<10)
			}
		})
	}
}
