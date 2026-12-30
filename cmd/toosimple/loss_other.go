//go:build !linux && !darwin

package main

import "syscall"

func lossy(syscall.RawConn) bool { return false }
