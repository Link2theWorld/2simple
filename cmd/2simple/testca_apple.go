//go:build testca && appletls && darwin

package main

// #cgo CFLAGS: -DTS_TEST_CA
import "C"
