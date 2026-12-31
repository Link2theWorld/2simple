package main

import (
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

func readLink(raw syscall.RawConn) (l link, ok bool) {
	raw.Control(func(fd uintptr) {
		name, err := unix.GetsockoptString(int(fd), unix.IPPROTO_TCP, unix.TCP_CONGESTION)
		if err != nil || name != "bbr" {
			return
		}
		b, err := unix.GetsockoptTCPCCBBRInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_CC_INFO)
		if err != nil {
			return
		}
		t, err := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
		if err != nil {
			return
		}
		ok = true
		l = link{
			startup: b.Pacing_gain > 400, // 平时最多 1.25 倍，以 256 为一倍
			rate:    float64(uint64(b.Bw_hi)<<32 | uint64(b.Bw_lo)),
			rtt:     time.Duration(b.Min_rtt) * time.Microsecond,
			window:  float64(t.Snd_cwnd) * float64(t.Snd_mss),
			lost:    int(t.Lost),
			backlog: t.Notsent_bytes > 0,
			queued:  t.Rtt > t.Min_rtt+t.Min_rtt/4+5000,
		}
	})
	return
}

// widen 放大接收缓冲。直接设缓冲大小会关掉系统的自动调节，借“至少攒多少才叫醒”这个选项放大则不会，
// 放大之后马上改回来。
func widen(raw syscall.RawConn) {
	raw.Control(func(fd uintptr) {
		if unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVLOWAT, widenTo) == nil {
			unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVLOWAT, 1)
		}
	})
}

// canBoost 看能不能把拥塞控制换走再换回 BBR；换不回来就不要动。
var canBoost = sync.OnceValue(func() bool {
	b, _ := os.ReadFile("/proc/sys/net/ipv4/tcp_allowed_congestion_control")
	return os.Geteuid() == 0 || slices.Contains(strings.Fields(string(b)), "bbr")
})

// restart 换成别的拥塞控制再换回来，BBR 就会从快速提速重新开始，已有的窗口保留。
func restart(raw syscall.RawConn) (ok bool) {
	raw.Control(func(fd uintptr) {
		if unix.SetsockoptString(int(fd), unix.IPPROTO_TCP, unix.TCP_CONGESTION, "reno") == nil {
			ok = unix.SetsockoptString(int(fd), unix.IPPROTO_TCP, unix.TCP_CONGESTION, "bbr") == nil
		}
	})
	return
}
