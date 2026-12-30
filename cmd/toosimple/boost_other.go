//go:build !linux

package main

import "syscall"

func widen(syscall.RawConn) {}

func canBoost() bool { return false }

func readLink(syscall.RawConn) (link, bool) { return link{}, false }

func restart(syscall.RawConn) bool { return false }
