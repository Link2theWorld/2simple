//go:build !linux && !darwin

package main

import "syscall"

func losses(syscall.RawConn) (gaps, in, again, out uint64) { return }
