package main

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// losses 返回收到的数据里有缺口的和全部的、我们重发的和全部的包数。
func losses(raw syscall.RawConn) (gaps, in, again, out uint64) {
	raw.Control(func(fd uintptr) {
		if t, err := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO); err == nil {
			gaps, in, again, out = uint64(t.Rcv_ooopack), uint64(t.Data_segs_in), uint64(t.Total_retrans), uint64(t.Data_segs_out)
		}
	})
	return
}
