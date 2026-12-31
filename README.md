# 2Simple: an encrypted transport protocol over TLS and HTTP/2

**English** | [普通话](README_zh.md)

[Website](https://link2theworld.github.io/2simple/) | [Go package reference](https://pkg.go.dev/github.com/Link2theWorld/2simple/wire)

2Simple is an experimental, open-source **encrypted transport protocol** written in Go. It carries TCP connections through an encrypted tunnel: each connection is one ordinary HTTP/2 request, with the request body going up, the response body coming down, and TLS encrypting everything in between. The client opens a local SOCKS5 port, so existing applications can use the tunnel without changes.

> **Status: prototype.** The wire format can change at any time and the code has not had a security audit. Do not use it in production.

## Features

- **Standard encryption.** TLS 1.2 or later, normally TLS 1.3. No home-made ciphers.
- **Strict certificate checks.** Only certificates issued to your domain by a publicly trusted CA are accepted. With a self-signed, expired or mismatched certificate the server refuses to start and the client refuses to connect.
- **Multiplexing.** Many TCP streams share a few HTTP/2 connections.
- **Holds up on lossy links.** Restarts BBR when it underestimates the link, keeps large flow-control windows, and carries one large transfer over several TCP and UDP (HTTP/3) connections at once.
- **Small.** One Go binary is both server and client. On Apple devices the client can use the system TLS stack (`Network.framework`) instead.

## How it works

```mermaid
flowchart LR
  A[Application] -->|SOCKS5| B[2Simple client]
  B -->|HTTP/2 over TLS| C[2Simple server]
  C -->|TCP| D[Destination]
```

1. The application connects to the local SOCKS5 port.
2. The client sends an authenticated HTTP/2 `POST` to the server and puts the destination address in a request header.
3. The server connects to the destination and relays data in both directions until each side closes.

## Encryption and authentication

| Part | What it uses |
|---|---|
| Encryption and integrity | TLS, between client and server |
| Server identity | Certificate issued to the domain by a publicly trusted CA |
| Client identity | A token derived from a shared password with HMAC-SHA256, sent inside TLS and compared in constant time |

Encryption covers the path between the client and the server. Traffic from the server to the destination is only encrypted if the application encrypts it, for example with HTTPS. The password is not stretched, so use a long random one.

## Quick start

You need Go 1.27. The Apple client also needs Xcode.

```bash
git clone https://github.com/Link2theWorld/2simple.git
cd 2simple
go build -o bin/ ./cmd/...
```

Or install only the `2simple` command, and run it as `2simple` instead of `bin/2simple`:

```bash
go install github.com/Link2theWorld/2simple/cmd/2simple@latest
```

Point a domain at the server and get a certificate for it from a publicly trusted CA such as Let's Encrypt. Self-signed certificates are not supported.

Start the server with a password of at least 16 characters. Renewed certificate files are picked up without a restart:

```bash
TS_PASSWORD='your-long-random-password' bin/2simple server -listen :8445 -name your.domain -cert fullchain.pem -key privkey.pem
```

On the client machine, start the client. It opens a SOCKS5 port at `127.0.0.1:1090`:

```bash
TS_PASSWORD='your-long-random-password' bin/2simple client -server your.domain:8445
```

If `-server` is an IP address, also pass `-name your.domain`, the domain in the certificate.

Check that it works:

```bash
curl --proxy socks5h://127.0.0.1:1090 https://example.com
```

To use the system TLS stack on a Mac, build the client with a tag. Usage stays the same:

```bash
go build -tags appletls -o bin/ts-apple ./cmd/2simple
```

## Protocol format

The client sends an authenticated `POST`. The destination is encoded in a request header:

```
flags (1) | tunnel ID (8) | address length (1) | host:port | padding
```

Both bodies are sequences of frames:

```
data length (2) | padding length (2) | data | padding
```

- A frame with data length 0 ends that direction cleanly. A connection that closes without one was cut off.
- The first 8 frames in each direction carry padding of random length. Later frames carry none.
- If the first upstream frame is a TLS handshake, it is compressed with a dictionary both sides have (`wire/hello.dict`), and the top bit of the data length is set.

### Several connections for one transfer

When a large transfer is slowed down by packet loss, its data is cut into numbered chunks that several connections carry together. The receiver puts them back in order and reports, on each connection, how much has arrived there. The sender uses this to give fast connections more work, and sends a chunk again on another connection if it is late. Extra connections close after 30 idle seconds.

These frames set the second-highest bit of the data length, and their data starts with a type (1) and a position (8):

| Type | Meaning |
|---|---|
| 1 | From here on, this direction uses chunks |
| 2 | A chunk of data |
| 3 | Total length |
| 4 | Everything before this position has arrived, followed by the bytes received on this connection (8) |

### Send schedule

Small writes are sent in beats that follow a shared table, `wire/rhythm.bin`. A beat lists the segments to send upstream and the segments to return. The next beat starts when a response arrives or after about 50 ms. Bulk transfers skip the table and are sent directly.

This adds two HTTP/2 frame types. Peers that do not know them ignore them, as the HTTP/2 specification requires:

| Type | Content |
|---|---|
| `0xfa` | Padding, all zeros |
| `0xfb` | Asks the peer to answer with a given beat: table number (1), beat number (1) |

The server only acts on `0xfb` after the credentials check out. Padding per connection is limited to 300 KB plus one tenth of the real downstream data.

The cost: opening many small connections at once takes tens to 300 milliseconds longer, and web browsing uses about a third more traffic. Large downloads are barely affected.

### Connections

The client normally keeps two connections ready; `-conns` sets the limit. After ten to twenty requests a connection takes no new ones, and its replacement is prepared in advance. Idle connections send no heartbeats.

The server listens on the same port number for TCP (HTTP/2) and UDP (HTTP/3). Allow both on that port. The client uses TCP by default and turns to UDP when it sees packet loss or cannot connect over TCP. If UDP does not answer, it goes back to TCP. `-udp` changes this: `auto`, `always` or `off`. The Apple client defaults to `auto`; the others default to `off` because their UDP client is only meant for testing.

## Performance on lossy networks

- **BBR restart** (sender on Linux with `bbr` listed in `net.ipv4.tcp_available_congestion_control`): BBR speeds up quickly only once, at the start of a connection, and packet loss at that moment makes it underestimate the link. When throughput is still creeping up, 2Simple restarts that phase. It backs off when round-trip time clearly rises.
- **Larger receive buffer** (receiver on Linux): grown once enough data has arrived, so a gap does not stall the sender.
- **Large HTTP/2 windows**: a late window update does not stop the other side.
- **Several connections**: after detecting loss, the client spreads requests over up to three connections and stops waiting for a response between beats. Large transfers are shared by up to five or six TCP and UDP connections.
- **UDP congestion control** (server): tells random loss from a full link, and treats all UDP connections of one client as a group so that they do not compete with each other.
- **Second attempt**: if a connection is not up within a quarter of a second, the client starts another and uses whichever succeeds first. The Apple client waits one second.

Upload speed depends on the client's operating system. Apple systems and Windows have no BBR here. Sharing an upload between connections helps, but uploads still slow down much more than downloads under packet loss.

## Limitations

- Only TCP applications can use the tunnel. UDP is used between the client and the server, not for application traffic.
- The local SOCKS5 port has no password. Keep it on the local machine.
- No traffic statistics, multiple users or configuration files.
- The server refuses to connect to internal addresses by default. Requests without valid credentials get an ordinary web page.
- Tested on Linux and macOS. It also compiles for Windows but has not been tested there.

## FAQ

**Is 2Simple a new encryption algorithm?**
No. It is a transport protocol. Encryption comes from TLS; 2Simple defines how connections are carried, framed and scheduled inside it.

**How is it different from a plain TLS tunnel?**
A plain TLS tunnel usually opens one TLS connection per TCP connection. 2Simple multiplexes them over HTTP/2, so most new connections skip the TCP and TLS handshakes.

**Which applications can use it?**
Any application that supports a SOCKS5 proxy and uses TCP.

**Can I rely on it for sensitive data?**
Not yet. It is a prototype without a security audit.

## Repository layout

| Path | Content |
|---|---|
| `wire/` | Frame format, handshake dictionary, send schedule and unit tests |
| `cmd/2simple/` | Server and client |
| `cmd/tsbench/`, `test/` | Benchmark tool and test scripts |

## License

[Apache-2.0](LICENSE)
