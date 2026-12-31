package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

// 平时不碰 UDP；线路丢包或者 TCP 最近没拨通时才去连。
func TestRouterWant(t *testing.T) {
	dials := 0
	p := &pool{}
	r := &router{want: p.bad, dial: func(context.Context) (*h3conn, error) { dials++; return nil, errors.New("不通") }}
	if r.get(t.Context()) != nil || dials != 0 {
		t.Error("线路好的时候去连了 UDP")
	}
	p.failed = time.Now()
	r.get(t.Context())
	if dials != 1 {
		t.Error("TCP 没拨通时应该去连 UDP")
	}
	p.failed, p.lossy, r.until = time.Time{}, time.Now(), time.Time{}
	r.get(t.Context())
	if dials != 2 {
		t.Error("线路丢包时应该去连 UDP")
	}
	p.lossy = time.Now().Add(-2 * lossyFor)
	if p.bad() {
		t.Error("丢包过去很久了还算数")
	}
}
