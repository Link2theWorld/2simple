package main

import (
	"syscall"

	"golang.org/x/sys/unix"
)

func setCC(cc string) func(string, string, syscall.RawConn) error {
	if cc == "" {
		return nil
	}
	return func(_, _ string, c syscall.RawConn) error {
		var err error
		if e := c.Control(func(fd uintptr) {
			err = unix.SetsockoptString(int(fd), unix.IPPROTO_TCP, unix.TCP_CONGESTION, cc)
		}); e != nil {
			return e
		}
		return err
	}
}
