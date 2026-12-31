package main

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/net/http2"

	"github.com/Link2theWorld/2simple/wire"
)

const page = `<!doctype html><html lang="en"><meta charset="utf-8"><title>Notes</title>
<style>body{font:17px/1.6 Georgia,serif;max-width:40em;margin:4em auto;padding:0 1em}</style>
<h1>Notes</h1><p>Short notes on gardening, bread and slow weekends.</p></html>`

type server struct {
	token   string
	dialer  *net.Dialer
	allowed map[string]bool
	alt     string // 告诉浏览器同一个端口也能走 UDP

	mu      sync.Mutex
	tunnels map[[8]byte]*stripes // 正开着的隧道，加路的时候按编号找
}

// lossKey 对应的值能说出这条连接丢不丢包。
type lossKey struct{}

// 不让客户端借隧道去连服务器自己的内部端口。
func (s *server) check(_, addr string, _ syscall.RawConn) error {
	if s.allowed[addr] || s.allowed["*"] {
		return nil
	}
	ap, err := netip.ParseAddrPort(addr)
	if err != nil {
		return err
	}
	ip := ap.Addr().Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || netip.MustParsePrefix("100.64.0.0/10").Contains(ip) {
		return errors.New("不允许连内部地址")
	}
	return nil
}

func (s *server) isTunnel(r *http.Request) bool {
	got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	return r.ProtoMajor >= 2 && r.Method == http.MethodPost && r.URL.Path == tunnelPath &&
		subtle.ConstantTimeCompare([]byte(got), []byte(s.token)) == 1
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
	h.Set("Content-Security-Policy", "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "strict-origin-when-cross-origin")
	if s.alt != "" {
		h.Set("Alt-Svc", s.alt)
	}
	h.Set("Vary", "Accept-Encoding, Origin")
	if s.isTunnel(r) {
		if c, ok := r.Context().Value(connKey{}).(*servConn); ok {
			c.allow()
		}
		s.tunnel(w, r)
		return
	}
	// 没有凭证的请求一律按普通网页处理。
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprint(w, page)
}

// gather 读到的一段比较长时，多等一小会儿，把紧跟着的也凑进来，少发零碎的记录。
type gather struct{ net.Conn }

func (g gather) Read(p []byte) (int, error) {
	p = p[:min(len(p), wire.MaxData)]
	n, err := g.Conn.Read(p)
	if err != nil || n < 1200 || n == len(p) {
		return n, err
	}
	g.SetReadDeadline(time.Now().Add(gatherWait))
	defer g.SetReadDeadline(time.Time{})
	for n < len(p) {
		m, err := g.Conn.Read(p[n:])
		n += m
		if err != nil {
			break // 真出错的话下次读还会再报
		}
	}
	return n, nil
}

func (s *server) tunnel(w http.ResponseWriter, r *http.Request) {
	ck, err := r.Cookie("s")
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	h, err := wire.ParseHello(ck.Value)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if h.Target == "" {
		s.lane(w, r, h)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	c, err := s.dialer.DialContext(ctx, "tcp", h.Target)
	cancel()
	if err != nil {
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}
	st := &stripes{room: min(h.Room, room)}
	stop := context.AfterFunc(r.Context(), func() { // 客户端走了，各路可能都停在等回报上，要叫醒它们
		c.Close()
		st.stop()
	})
	defer stop()

	rc := http.NewResponseController(w)
	if h.Room > 0 {
		s.mu.Lock()
		s.tunnels[h.ID] = st
		s.mu.Unlock()
	}
	defer func() {
		s.mu.Lock()
		if s.tunnels[h.ID] == st {
			delete(s.tunnels, h.ID)
		}
		s.mu.Unlock()
		c.Close()
		st.stop()
		rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
		st.wg.Wait() // 返回之后就不能再写了
	}()

	down := accept(w, rc)
	upDone := make(chan struct{})
	go func() {
		defer close(upDone)
		if st.collect(wire.NewReader(r.Body), c, func(in *receiver) {
			if down.Keep() {
				st.wg.Go(func() { in.acks(&st.main, down) })
			}
		}) != nil {
			c.Close()
			return
		}
		c.(*net.TCPConn).CloseWrite()
	}()
	// 等一小会儿，让响应头和第一段数据一起走；对方一直不说话就先把响应头发出去。
	first := make([]byte, 4<<10)
	c.SetReadDeadline(time.Now().Add(headerWait))
	n, err := c.Read(first)
	c.SetReadDeadline(time.Time{})
	if n > 0 {
		_, werr := down.Write(first[:n])
		if werr != nil {
			return
		}
	} else if rc.Flush() != nil {
		return
	}
	if err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		if on := healthOf(r.Context()); on.lossy != nil && h.Room > 0 {
			err = st.forward(down, gather{c}, on, nil)
		} else {
			_, err = pump(down, gather{c}, nil)
		}
	}
	if err != nil && err != io.EOF {
		panic(http.ErrAbortHandler)
	}
	if down.CloseWrite() != nil {
		return
	}
	// 等客户端也收完尾再结束这个请求，否则它会收到一个重置。
	select {
	case <-upDone:
		rc.SetReadDeadline(time.Now().Add(5 * time.Second))
		if st.rest != nil {
			<-st.rest
		} else {
			io.Copy(io.Discard, r.Body)
		}
	case <-time.After(halfCloseWait):
	}
}

// healthOf 说出这个请求所在的连接怎么样。
func healthOf(ctx context.Context) health {
	if f, ok := ctx.Value(lossKey{}).(func() bool); ok {
		return health{lossy: f, least: slowAtLeast}
	}
	if c, ok := ctx.Value(connKey{}).(*servConn); ok {
		return health{lossy: func() bool { return leaky(c.Conn) }, enough: tcpEnough, least: slowAtLeast}
	}
	return health{}
}

// accept 写好响应头，返回写下行用的。
func accept(w http.ResponseWriter, rc *http.ResponseController) *wire.Writer {
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	down := wire.NewWriter(w)
	down.Flush = rc.Flush
	return down
}

// lane 给已有的隧道多加一路。
func (s *server) lane(w http.ResponseWriter, r *http.Request, h wire.Hello) {
	s.mu.Lock()
	st := s.tunnels[h.ID]
	s.mu.Unlock()
	if st != nil && h.Up {
		st.receiver()
	} else if st != nil {
		if out, _ := st.get(); out == nil {
			st = nil
		}
	}
	if st == nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	rc := http.NewResponseController(w)
	down := accept(w, rc)
	if rc.Flush() == nil {
		st.carry(down, wire.NewReader(r.Body), !h.Up)
	}
}

func runServer(args []string) {
	f := flag.NewFlagSet("server", flag.ExitOnError)
	listen := f.String("listen", ":8445", "监听地址")
	name := f.String("name", "", "网站域名")
	cert := f.String("cert", "fullchain.pem", "给这个域名签发的证书，续期后会自动换上")
	key := f.String("key", "privkey.pem", "证书的私钥")
	cc := f.String("cc", "bbr", "拥塞控制")
	lowat := f.Int("lowat", 256, "系统里最多堆多少 KB 待发数据，0 是不限")
	udp := f.Bool("udp", true, "同一个端口也收 UDP")
	allow := f.String("allow", "", "测试用：额外放行的内部地址，逗号分隔，* 是全部")
	f.Parse(args)

	s := &server{token: token(password()), allowed: map[string]bool{}, tunnels: map[[8]byte]*stripes{}}
	for a := range strings.SplitSeq(*allow, ",") {
		s.allowed[a] = a != ""
	}
	s.dialer = &net.Dialer{Control: s.check, KeepAlive: 30 * time.Second}
	host, err := domain(*name, "")
	if err != nil {
		log.Fatal(err)
	}
	pair := &certs{cert: *cert, key: *key, name: host}
	if err := pair.load(); err != nil {
		log.Fatal(err)
	}
	lc := net.ListenConfig{Control: tune(*cc, *lowat)}
	lc.SetMultipathTCP(false) // 开着的话，tune 里的发送缓冲上限传不到新连接上
	ln, err := lc.Listen(context.Background(), "tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	srv := &http.Server{
		Handler:           s,
		TLSConfig:         &tls.Config{GetCertificate: pair.get, MinVersion: tls.VersionTLS12, NextProtos: []string{"h2", "http/1.1"}, DynamicRecordSizingDisabled: true},
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       5 * time.Minute,
	}
	h2 := &http2.Server{MaxConcurrentStreams: 250, MaxUploadBufferPerConnection: 16 << 20, MaxUploadBufferPerStream: 8 << 20, IdleTimeout: srv.IdleTimeout,
		WriteByteTimeout: time.Minute} // 客户端断了网，一个字节都发不出去，不用等系统十几分钟后才放弃
	srv.TLSNextProto = map[string]func(*http.Server, *tls.Conn, http.Handler){
		"h2": func(hs *http.Server, c *tls.Conn, h http.Handler) {
			sc := newServConn(c)
			if sc.wait(hs.IdleTimeout) != nil {
				return
			}
			h2.ServeConn(sc, &http2.ServeConnOpts{BaseConfig: hs, Handler: h, Context: context.WithValue(context.Background(), connKey{}, sc)})
		},
	}
	if *udp {
		if err := s.serveUDP(ln.Addr(), pair, srv.IdleTimeout); err != nil {
			log.Print("UDP 端口用不了，只收 TCP: ", err)
		}
	}
	log.Printf("服务端已启动 %s", ln.Addr())
	log.Fatal(srv.ServeTLS(ln, "", ""))
}
