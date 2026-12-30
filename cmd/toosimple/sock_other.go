//go:build !linux

package main

import "syscall"

func tune(string, int) func(string, string, syscall.RawConn) error { return nil }
