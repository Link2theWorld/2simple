package main

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// lossy 看这条连接有没有明显的丢包：我们这边重发过不少，或者收到的数据常常有缺口。
func lossy(raw syscall.RawConn) (bad bool) {
	raw.Control(func(fd uintptr) {
		if t, err := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO); err == nil {
			bad = tooMany(uint64(t.Rcv_ooopack), uint64(t.Data_segs_in)) || tooMany(uint64(t.Total_retrans), uint64(t.Data_segs_out))
		}
	})
	return
}
