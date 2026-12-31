# 2Simple: an encrypted transport protocol over TLS and HTTP/2

**English** | [普通话](README_zh.md)

[Website](https://link2theworld.github.io/2simple/) | [Go package reference](https://pkg.go.dev/github.com/Link2theWorld/2simple/wire)

2Simple is an experimental, open-source **encrypted transport protocol** written in Go. It carries TCP connections through an encrypted tunnel and opens a local SOCKS5 port, so existing applications can use it without changes.

> **Status: prototype.** The wire format can change at any time and the code has not had a security audit. Do not use it in production.

## Features

- **Standard encryption.** TLS, with no home-made ciphers.
- **Strict certificate checks.** Only certificates issued to your domain by a publicly trusted CA are accepted. Self-signed certificates are rejected.
- **Holds up on lossy links.** Several connections carry one large transfer together, so one stalled connection does not hold up the rest.
- **A second path.** Traffic normally uses TCP. When the link is poor or TCP cannot connect, the Apple client switches to UDP by itself.
- **Small.** One program is both server and client, and it builds to a single file.

## Quick start

You need Go 1.27. On a Mac you also need Xcode.

**1. Build** on both the server and the client machine:

```bash
git clone https://github.com/Link2theWorld/2simple.git
cd 2simple
go build -o bin/ ./cmd/2simple
```

If the client is a Mac, replace the last line with this one, which uses the encryption and UDP support built into macOS:

```bash
go build -tags appletls -o bin/ ./cmd/2simple
```

**2. Get a certificate.** Point a domain at the server and get a certificate for it, for example from Let's Encrypt.

**3. Start the server.** Choose a password of at least 16 characters and use the same one on both sides. Allow both TCP and UDP on this port:

```bash
TS_PASSWORD='your-long-random-password' bin/2simple server -listen :8445 -name your.domain -cert fullchain.pem -key privkey.pem
```

**4. Start the client.** It opens a SOCKS5 port at `127.0.0.1:1090`:

```bash
TS_PASSWORD='your-long-random-password' bin/2simple client -server your.domain:8445
```

**5. Check that it works:**

```bash
curl --proxy socks5h://127.0.0.1:1090 https://example.com
```

<details>
<summary><b>Common options</b></summary>

| Option | Side | What it does |
|---|---|---|
| `-listen` | both | Address to listen on. The client default is `127.0.0.1:1090` |
| `-name` | both | The domain in the certificate. The client only needs it when `-server` is an IP address |
| `-udp` | client | `auto`: use UDP when the link loses packets or TCP cannot connect. `always`: prefer UDP. `off`: never use it. The default is `auto` in the Mac build above and `off` in other builds, where UDP is only meant for testing |
| `-udp=false` | server | Do not accept UDP |
| `-conns` | client | How many connections to keep open at most in normal conditions, 2 by default |

The server picks up renewed certificate files without a restart. To install only this command, you can also run `go install github.com/Link2theWorld/2simple/cmd/2simple@latest`.

</details>

## Limitations

- Only TCP applications can use the tunnel. It does not forward UDP traffic from applications.
- It is a command-line program. There is no phone app, and no traffic statistics, multiple users or configuration files.
- The local SOCKS5 port has no password. Keep it on the local machine.
- Tested on Linux and macOS. It also compiles for Windows but has not been tested there.

## More

<details>
<summary><b>How it works</b></summary>

```mermaid
flowchart LR
  A[Application] -->|SOCKS5| B[2Simple client]
  B -->|HTTP/2 over TLS| C[2Simple server]
  C -->|TCP| D[Destination]
```

1. The application connects to the local SOCKS5 port.
2. The client sends an authenticated HTTP/2 `POST` to the server, with the destination address in a request header. Many connections share a few encrypted ones, so most of them skip the handshakes.
3. The server connects to the destination and relays data in both directions: the request body goes up, the response body comes down.

Over UDP it uses HTTP/3. Everything else stays the same.

</details>

<details>
<summary><b>Encryption and authentication</b></summary>

| Part | What it uses |
|---|---|
| Encryption and integrity | TLS 1.2 or later, normally TLS 1.3 |
| Server identity | A certificate issued to the domain by a publicly trusted CA. With a self-signed, expired or mismatched certificate the server refuses to start and the client refuses to connect |
| Client identity | A token derived from a shared password with HMAC-SHA256, sent inside TLS and compared in constant time |

Encryption covers the path between the client and the server. Traffic from the server to the destination is only encrypted if the application encrypts it, for example with HTTPS. The password is not stretched, so use a long random one.

The server refuses to connect to internal addresses by default. Requests without valid credentials get an ordinary web page.

</details>

<details>
<summary><b>Performance on lossy networks</b></summary>

- **Several connections for one transfer.** When packet loss slows down a large transfer, up to five or six TCP and UDP connections carry it together. Fast connections carry more, and a late piece is sent again on another connection.
- **BBR restart** (sender on Linux with BBR available). BBR speeds up quickly only once, at the start of a connection, and packet loss at that moment makes it underestimate the link. 2Simple notices this and restarts that phase. It backs off when round-trip time clearly rises.
- **UDP congestion control** (server). It tells random loss from a full link, and treats all UDP connections of one client as a group so that they do not compete with each other.
- **Room to receive.** Receive buffers and HTTP/2 windows are large, so one gap does not stop the sender.
- **Second attempt.** If a connection takes too long to open, the client starts another and uses whichever succeeds first.
- **Letting go.** If UDP does not answer, the client goes back to TCP. If a client loses its network, the server frees the memory after about a minute.

Upload speed depends on the client's operating system. Apple systems and Windows have no BBR, so uploads slow down much more than downloads under packet loss.

</details>

<details>
<summary><b>Protocol format</b></summary>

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

**Several connections for one transfer**

The data is cut into numbered chunks. The receiver puts them back in order and reports, on each connection, how much has arrived there. Extra connections close after 30 idle seconds. These frames set the second-highest bit of the data length, and their data starts with a type (1) and a position (8):

| Type | Meaning |
|---|---|
| 1 | From here on, this direction uses chunks |
| 2 | A chunk of data |
| 3 | Total length |
| 4 | Everything before this position has arrived, followed by the bytes received on this connection (8) |

**Send schedule** (TCP only)

Small writes are sent in beats that follow a shared table, `wire/rhythm.bin`. A beat lists the segments to send upstream and the segments to return. The next beat starts when a response arrives or after about 50 ms. Bulk transfers skip the table and are sent directly. This adds two HTTP/2 frame types. Peers that do not know them ignore them, as the HTTP/2 specification requires:

| Type | Content |
|---|---|
| `0xfa` | Padding, all zeros |
| `0xfb` | Asks the peer to answer with a given beat: table number (1), beat number (1) |

The server only acts on `0xfb` after the credentials check out. Padding per connection is limited to 300 KB plus one tenth of the real downstream data. The cost: opening many small connections at once takes a little longer, up to about half a second, and web browsing uses about a third more traffic. Large downloads are barely affected.

**Connections**

The client normally keeps two connections ready. After ten to twenty requests a connection takes no new ones, and its replacement is prepared in advance. Idle connections send no heartbeats.

</details>

<details>
<summary><b>FAQ</b></summary>

**Is 2Simple a new encryption algorithm?**
No. Encryption comes from TLS. 2Simple defines how connections are carried, framed and scheduled inside it.

**How is it different from a plain TLS tunnel?**
A plain TLS tunnel usually opens one TLS connection per TCP connection. 2Simple puts many of them into a few, so most new connections skip the handshakes.

**Can I rely on it for sensitive data?**
Not yet. It is a prototype without a security audit.

</details>

<details>
<summary><b>Repository layout</b></summary>

| Path | Content |
|---|---|
| `wire/` | Frame format, handshake dictionary, send schedule and unit tests |
| `cmd/2simple/` | Server and client |
| `cmd/tsbench/`, `test/` | Benchmark tool and test scripts |

</details>

## License

[Apache-2.0](LICENSE)
