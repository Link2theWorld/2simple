// Command 2simple is the server and client of 2Simple, an experimental
// encrypted transport protocol that carries TCP connections over TLS and HTTP/2
// or HTTP/3.
//
//	2simple server -listen :8445 -name DOMAIN -cert FILE -key FILE  start the server
//	2simple client -server DOMAIN:8445                              open a local SOCKS5 port
//
// The server needs a certificate for its domain from a publicly trusted CA.
// Self-signed certificates are rejected on both sides.
//
// The shared password is read from the TS_PASSWORD environment variable.
// This is a prototype without a security audit. Do not use it in production.
//
// 2simple 是 2Simple 协议的验证版，只用来测试，不要当正式线路用。
package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os"
	"sync"
	"time"
)

const (
	tunnelPath = "/api/v1/sync"
	// 目标先关、应用还没关时，最多再等这么久。
	halfCloseWait = time.Minute
	headerWait    = 200 * time.Millisecond // 响应头最多等第一段数据多久
	gatherWait    = 4 * time.Millisecond
)

func token(password string) string {
	m := hmac.New(sha256.New, []byte(password))
	m.Write([]byte("2simple/0"))
	return hex.EncodeToString(m.Sum(nil))
}

func password() string {
	p := os.Getenv("TS_PASSWORD")
	if len(p) < 16 {
		log.Fatal("请用环境变量 TS_PASSWORD 给出至少 16 个字符的密码")
	}
	return p
}

var bufs = sync.Pool{New: func() any { b := make([]byte, 32<<10); return &b }}

func pump(dst io.Writer, src io.Reader, flush func() error) (int64, error) {
	bp := bufs.Get().(*[]byte)
	defer bufs.Put(bp)
	var total int64
	for {
		n, err := src.Read(*bp)
		if n > 0 {
			if _, werr := dst.Write((*bp)[:n]); werr != nil {
				return total, werr
			}
			total += int64(n)
			if flush != nil {
				if ferr := flush(); ferr != nil {
					return total, ferr
				}
			}
		}
		if err == io.EOF {
			return total, nil
		}
		if err != nil {
			return total, err
		}
	}
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "用法: 2simple server|client [参数]")
		os.Exit(2)
	}
	if a := os.Getenv("TS_PPROF"); a != "" {
		go func() { log.Print(http.ListenAndServe(a, nil)) }()
	}
	switch os.Args[1] {
	case "server":
		runServer(os.Args[2:])
	case "client":
		runClient(os.Args[2:])
	default:
		log.Fatal("不认识的命令: ", os.Args[1])
	}
}
