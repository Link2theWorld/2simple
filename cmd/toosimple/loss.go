package main

import "net"

// tooMany 超过百分之二就算多；数量太少时不下结论。
func tooMany(bad, all uint64) bool { return bad >= 2 && bad*50 > all }

func lossyConn(c net.Conn) bool {
	if l, ok := c.(interface{ lossy() bool }); ok {
		return l.lossy()
	}
	raw := rawConn(c)
	return raw != nil && lossy(raw)
}
