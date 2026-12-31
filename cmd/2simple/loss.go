package main

import "net"

// tooMany 超过百分之二就算多；数量太少时不下结论。
func tooMany(bad, all uint64) bool { return bad >= 2 && bad*50 > all }

// lossyConn 看这条连接有没有明显的丢包：我们这边重发过不少，或者收到的数据常常有缺口。
func lossyConn(c net.Conn) bool {
	if l, ok := c.(interface{ lossy() bool }); ok {
		return l.lossy()
	}
	raw := rawConn(c)
	if raw == nil {
		return false
	}
	gaps, in, again, out := losses(raw)
	return tooMany(gaps, in) || tooMany(again, out)
}

// leaky 看我们发出去的有没有丢，千分之四就算，用来决定要不要让别的连接帮忙。
func leaky(c net.Conn) bool {
	raw := rawConn(c)
	if raw == nil {
		return false
	}
	_, _, again, out := losses(raw)
	return again >= 3 && again*250 > out
}
