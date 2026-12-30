//go:build !linux

package main

import "syscall"

func setCC(string) func(string, string, syscall.RawConn) error { return nil }
