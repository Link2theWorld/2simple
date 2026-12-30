// Too Simple 苹果客户端验证版：握手和 HTTP/2 全交给系统的 URLSession。
// 用法：ts-apple 本地端口 https://主机:端口 证书指纹   密码走环境变量 TS_PASSWORD
import CryptoKit
import Foundation

let args = CommandLine.arguments
let base = URL(string: args[2])!
let pin = args[3]
let pass = ProcessInfo.processInfo.environment["TS_PASSWORD"]!
let token = HMAC<SHA256>.authenticationCode(for: Data("too-simple/0".utf8), using: SymmetricKey(data: Data(pass.utf8)))
    .map { String(format: "%02x", $0) }.joined()
let q = DispatchQueue(label: "ts", autoreleaseFrequency: .workItem)
let paddedFrames = 8, maxData = 16380, maxEarly = 4096
let origin = base.absoluteString

// 请求头里先带多少数据：长短随机，和普通网页请求差不多。
func requestSize() -> Int {
    switch Int.random(in: 0..<20) {
    case 0..<12: return Int.random(in: 45..<115)
    case 12..<17: return Int.random(in: 110..<380)
    default: return Int.random(in: 380..<710)
    }
}

// 最朴素的本地连接：非阻塞套接字，读写都在 q 上。
final class Sock {
    private var fd: Int32
    private let rs: DispatchSourceRead, ws: DispatchSourceWrite
    private var rOn = false, wOn = false
    private var want: (Int, Int, (Data, Bool, Bool) -> Void)?
    private var inbuf = Data(), out: [(Data, (Bool) -> Void)] = [], off = 0, fin = false

    init(_ fd: Int32) {
        self.fd = fd
        var one: Int32 = 1
        setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, 4)
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, 4)
        _ = fcntl(fd, F_SETFL, O_NONBLOCK)
        rs = DispatchSource.makeReadSource(fileDescriptor: fd, queue: q)
        ws = DispatchSource.makeWriteSource(fileDescriptor: fd, queue: q)
        var left = 2
        let done = { left -= 1; if left == 0 { Darwin.close(fd) } }
        rs.setCancelHandler(handler: done); ws.setCancelHandler(handler: done)
        rs.setEventHandler { [weak self] in self?.readable() }
        ws.setEventHandler { [weak self] in self?.writable() }
    }

    // f(数据, 对方已关闭写方向, 出错)
    func receive(_ lo: Int, _ hi: Int, _ f: @escaping (Data, Bool, Bool) -> Void) {
        guard fd >= 0 else { return }
        want = (lo, hi, f)
        if !rOn { rOn = true; rs.resume() }
    }

    // 不等了。返回 false 表示本来就没在等。
    func stopReceiving() -> Bool {
        guard fd >= 0, want != nil else { return false }
        want = nil
        if rOn { rOn = false; rs.suspend() }
        return true
    }

    private func readable() {
        guard let (lo, hi, f) = want else { return }
        let room = hi - inbuf.count
        var b = Data(count: room)
        let n = b.withUnsafeMutableBytes { read(fd, $0.baseAddress!, room) }
        if n < 0, errno == EAGAIN || errno == EINTR { return }
        if n > 0 { inbuf.append(b.prefix(n)) }
        guard n <= 0 || inbuf.count >= lo else { return }
        want = nil; rOn = false; rs.suspend()
        let d = inbuf; inbuf = Data()
        f(d, n == 0, n < 0)
    }

    func send(_ d: Data, _ done: @escaping (Bool) -> Void = { _ in }) {
        guard fd >= 0 else { return }
        out.append((d, done)); writable()
    }

    func finish() { fin = true; writable() }

    private func writable() {
        while fd >= 0, let (d, done) = out.first {
            let n = d.withUnsafeBytes { write(fd, $0.baseAddress! + off, d.count - off) }
            if n < 0, errno == EAGAIN || errno == EINTR { if !wOn { wOn = true; ws.resume() }; return }
            if n < 0 { out = []; done(false); return }
            off += n
            if off == d.count { off = 0; out.removeFirst(); done(true) }
        }
        if wOn { wOn = false; ws.suspend() }
        if fd >= 0, fin { shutdown(fd, SHUT_WR) }
    }

    // 两个方向都收完尾，或者出错要立刻断开（reset）。
    func close(reset: Bool) {
        guard fd >= 0 else { return }
        if reset { var l = linger(l_onoff: 1, l_linger: 0); setsockopt(fd, SOL_SOCKET, SO_LINGER, &l, socklen_t(MemoryLayout<linger>.size)) }
        fd = -1; want = nil; out = []
        rs.cancel(); ws.cancel()
        if !rOn { rs.resume() }
        if !wOn { ws.resume() }
    }
}

final class Tunnel: NSObject, StreamDelegate {
    let c: Sock
    var task: URLSessionUploadTask!
    var input: InputStream?, output: OutputStream!
    var upQueue = Data(), upFrames = 0, upEOF = false, reading = false
    var downBuf = Data(), downEOF = false, padLeft = 0, dataLeft = 0
    var pending = 0, suspended = false, dead = false, finSent = false, taken = false

    init(_ c: Sock) { self.c = c }

    // 空数据编成一个结束帧。
    func frame(_ d: Data) -> Data {
        var out = Data(), rest = d[...]
        out.reserveCapacity(d.count + 4 * (d.count / maxData + 1))
        repeat {
            let p = rest.prefix(maxData); rest = rest.dropFirst(p.count)
            var pad = 0
            if upFrames < paddedFrames { upFrames += 1; pad = Int.random(in: 0..<(p.count < 512 ? 120 : 256)) }
            out.append(contentsOf: [UInt8(p.count >> 8), UInt8(p.count & 255), UInt8(pad >> 8), UInt8(pad & 255)])
            out.append(p)
            if pad > 0 { out.append(Data(count: pad)) }
        } while !rest.isEmpty
        return out
    }

    func open(_ target: String, early: Data, ended: Bool) {
        var i: InputStream?, o: OutputStream?
        Stream.getBoundStreams(withBufferSize: 128 << 10, inputStream: &i, outputStream: &o)
        input = i; output = o
        output.delegate = self
        output.open()
        CFWriteStreamSetDispatchQueue(output as CFWriteStream, q)
        var r = URLRequest(url: base.appendingPathComponent("api/v1/sync"))
        r.httpMethod = "POST"; r.timeoutInterval = 86400
        r.setValue("Bearer " + token, forHTTPHeaderField: "Authorization")
        r.setValue("application/octet-stream", forHTTPHeaderField: "Content-Type")
        r.setValue("*/*", forHTTPHeaderField: "Accept")
        r.setValue(origin, forHTTPHeaderField: "Origin")
        r.setValue(origin + "/", forHTTPHeaderField: "Referer")
        r.setValue("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/26.0 Safari/605.1.15", forHTTPHeaderField: "User-Agent")
        // 地址长度(1) 主机:端口 数据长度(2) 最早的数据 填充
        let first = early.prefix(requestSize()), rest = early.dropFirst(first.count)
        var hello = Data([UInt8(target.utf8.count)]) + Data(target.utf8) + Data([UInt8(first.count >> 8), UInt8(first.count & 255)]) + first
        hello.append(Data(count: Int.random(in: 0..<60)))
        let text = hello.base64EncodedString().replacingOccurrences(of: "+", with: "-").replacingOccurrences(of: "/", with: "_").replacingOccurrences(of: "=", with: "")
        r.setValue("s=" + text, forHTTPHeaderField: "Cookie")
        task = session.uploadTask(withStreamedRequest: r)
        tunnels[task.taskIdentifier] = self
        if !rest.isEmpty { upQueue = frame(Data(rest)) }
        if ended { upEOF = true; upQueue.append(frame(Data())) }
        task.resume()
        readLocal()
    }

    func readLocal() {
        guard !reading, !upEOF, !dead, upQueue.count < 256 << 10 else { return }
        reading = true
        c.receive(1, 32 << 10) { d, fin, bad in
            self.reading = false
            if !d.isEmpty { self.upQueue.append(self.frame(d)) }
            if bad { self.close(); return }
            if fin { self.upEOF = true; self.upQueue.append(self.frame(Data())) }
            self.flushUp(); self.readLocal()
        }
    }

    func flushUp() {
        guard taken, !dead, let o = output else { return }
        while o.hasSpaceAvailable, !upQueue.isEmpty {
            let n = upQueue.withUnsafeBytes { o.write($0.bindMemory(to: UInt8.self).baseAddress!, maxLength: $0.count) }
            if n <= 0 { break }
            upQueue = n == upQueue.count ? Data() : Data(upQueue.dropFirst(n))
        }
        if upEOF, upQueue.isEmpty { o.close(); output = nil }
    }

    func stream(_ s: Stream, handle e: Stream.Event) {
        if e == .hasSpaceAvailable { flushUp(); readLocal() }
    }

    func got(_ d: Data) {
        guard !dead else { return }
        var out = Data()
        downBuf.append(d)
        var rest = downBuf[...]
        while !rest.isEmpty {
            if dataLeft > 0 { let p = rest.prefix(dataLeft); out.append(p); dataLeft -= p.count; rest = rest.dropFirst(p.count); continue }
            if padLeft > 0 { let n = min(padLeft, rest.count); padLeft -= n; rest = rest.dropFirst(n); continue }
            guard !downEOF, rest.count >= 4 else { break }
            let b = [UInt8](rest.prefix(4))
            dataLeft = Int(b[0]) << 8 | Int(b[1]); padLeft = Int(b[2]) << 8 | Int(b[3])
            rest = rest.dropFirst(4)
            guard dataLeft <= maxData, padLeft <= 1024 else { close(); return }
            if dataLeft == 0 { downEOF = true }
        }
        downBuf = rest.isEmpty ? Data() : Data(rest)
        defer { if downEOF, !finSent { finSent = true; c.finish() } }
        guard !out.isEmpty else { return }
        pending += out.count
        c.send(out) { ok in
            self.pending -= out.count
            if self.dead { return }
            if !ok { self.close() } else if self.suspended, self.pending < 256 << 10 { self.suspended = false; self.task.resume() }
        }
        // 应用读得慢时先停收，别把数据都堆在内存里。
        if pending > 1 << 20, !suspended { suspended = true; task.suspend() }
    }

    func finished(_ err: Error?) {
        if dead { return }
        if err != nil || !downEOF { FileHandle.standardError.write(Data("中断: \(err.map { ($0 as NSError).code } ?? 0)\n".utf8)); close(); return }
        dead = true
        output?.close(); output = nil
        c.close(reset: false)
    }

    func close() {
        if dead { return }
        dead = true
        if suspended { task?.resume() }
        task?.cancel(); output?.close(); output = nil; c.close(reset: true)
    }
}

var tunnels: [Int: Tunnel] = [:]

final class D: NSObject, URLSessionDataDelegate {
    func urlSession(_ s: URLSession, didReceive ch: URLAuthenticationChallenge, completionHandler done: @escaping (URLSession.AuthChallengeDisposition, URLCredential?) -> Void) {
        guard let t = ch.protectionSpace.serverTrust, let leaf = (SecTrustCopyCertificateChain(t) as? [SecCertificate])?.first else { return done(.cancelAuthenticationChallenge, nil) }
        let h = SHA256.hash(data: SecCertificateCopyData(leaf) as Data).map { String(format: "%02x", $0) }.joined()
        h == pin ? done(.useCredential, URLCredential(trust: t)) : done(.cancelAuthenticationChallenge, nil)
    }
    func urlSession(_ s: URLSession, task: URLSessionTask, needNewBodyStream done: @escaping (InputStream?) -> Void) {
        let t = tunnels[task.taskIdentifier]; done(t?.input); t?.input = nil
        // 系统接手之后才开始写。
        q.async { t?.taken = true; t?.flushUp() }
    }
    func urlSession(_ s: URLSession, dataTask t: URLSessionDataTask, didReceive r: URLResponse, completionHandler done: @escaping (URLSession.ResponseDisposition) -> Void) {
        done((r as? HTTPURLResponse)?.statusCode == 200 ? .allow : .cancel)
    }
    func urlSession(_ s: URLSession, dataTask t: URLSessionDataTask, didReceive d: Data) { tunnels[t.taskIdentifier]?.got(d) }
    func urlSession(_ s: URLSession, task t: URLSessionTask, didCompleteWithError e: Error?) {
        tunnels.removeValue(forKey: t.taskIdentifier)?.finished(e)
    }
}

let cfg = URLSessionConfiguration.ephemeral
cfg.connectionProxyDictionary = [:]
cfg.urlCache = nil; cfg.httpShouldSetCookies = false
cfg.timeoutIntervalForRequest = 86400
let oq = OperationQueue(); oq.underlyingQueue = q; oq.maxConcurrentOperationCount = 1
let session = URLSession(configuration: cfg, delegate: D(), delegateQueue: oq)

func need(_ c: Sock, _ n: Int, _ f: @escaping ([UInt8]) -> Void) {
    c.receive(n, n) { d, _, _ in d.count == n ? f([UInt8](d)) : c.close(reset: true) }
}

func accept(_ c: Sock) {
    need(c, 2) { h in need(c, Int(h[1])) { _ in
        c.send(Data([5, 0]))
        need(c, 4) { r in
            let go = { (host: String) in need(c, 2) { p in
                c.send(Data([5, 0, 0, 1, 0, 0, 0, 0, 0, 0]))
                let target = "\(host):\(Int(p[0]) << 8 | Int(p[1]))"
                guard target.utf8.count < 256 else { return c.close(reset: true) }
                // 等一小会儿，把应用的第一段数据放进同一个请求头，省一个来回。
                var opened = false
                c.receive(1, maxEarly) { d, fin, bad in
                    opened = true
                    bad ? c.close(reset: true) : Tunnel(c).open(target, early: d, ended: fin)
                }
                q.asyncAfter(deadline: .now() + .milliseconds(10)) {
                    if !opened, c.stopReceiving() { Tunnel(c).open(target, early: Data(), ended: false) }
                }
            } }
            switch r[3] {
            case 1: need(c, 4) { go($0.map(String.init).joined(separator: ".")) }
            case 3: need(c, 1) { l in need(c, Int(l[0])) { go(String(decoding: $0, as: UTF8.self)) } }
            default: c.close(reset: true)
            }
        }
    } }
}

let ls = socket(AF_INET, SOCK_STREAM, 0)
var on: Int32 = 1
setsockopt(ls, SOL_SOCKET, SO_REUSEADDR, &on, 4)
var sa = sockaddr_in()
sa.sin_family = sa_family_t(AF_INET); sa.sin_port = UInt16(args[1])!.bigEndian; sa.sin_addr.s_addr = inet_addr("127.0.0.1")
let ok = withUnsafePointer(to: &sa) { $0.withMemoryRebound(to: sockaddr.self, capacity: 1) { bind(ls, $0, socklen_t(MemoryLayout<sockaddr_in>.size)) } }
guard ok == 0, listen(ls, 256) == 0 else { fatalError("监听失败") }
_ = fcntl(ls, F_SETFL, O_NONBLOCK)
let las = DispatchSource.makeReadSource(fileDescriptor: ls, queue: q)
las.setEventHandler { while true { let fd = accept(ls, nil, nil); if fd < 0 { break }; accept(Sock(fd)) } }
las.resume()
dispatchMain()
