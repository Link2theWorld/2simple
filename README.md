# Too Simple

一个实验中的加密传输协议。每条连接就是一个普通的 HTTP/2 请求：请求正文是上行，响应正文是下行，外面由 TLS 加密。

**现在只是验证版，格式随时会变，没有经过安全审计，不要用在正式环境。**

## 有什么

| 目录 | 内容 |
|---|---|
| `wire/` | 帧格式和单元测试 |
| `cmd/toosimple/` | 服务端和客户端（Go） |
| `apple/` | 苹果系统客户端（Swift，用系统自带的 `URLSession`） |
| `cmd/tsbench/`、`test/` | 测试工具和脚本 |

## 试一下

需要 Go 1.27；苹果客户端另外需要 Xcode。

```bash
go build -o bin/ ./cmd/...
```

在服务端的机器上生成测试用的自签证书，记下打印出来的指纹，再启动。密码自己定，至少 16 个字符：

```bash
bin/toosimple cert
```

```bash
TS_PASSWORD='换成你的密码' bin/toosimple server -listen :8445
```

在客户端的机器上启动，本地会开一个 SOCKS5 入口 `127.0.0.1:1090`：

```bash
TS_PASSWORD='换成你的密码' bin/toosimple client -server 主机:8445 -pin 证书指纹
```

苹果客户端：

```bash
swiftc -O -swift-version 5 apple/main.swift -o bin/ts-apple
```

```bash
TS_PASSWORD='换成你的密码' bin/ts-apple 1090 https://localhost:8445 证书指纹
```

## 格式

客户端发一个带凭证的 `POST`，两个方向的正文都由帧组成：

```
数据长度(2) 填充长度(2) 数据 填充
```

- 数据长度为 0 的帧表示这个方向正常结束。没见到它就断开，算意外中断。
- 上行第一帧的数据是：地址长度(1)、`主机:端口`、最早的一段数据。
- 每个方向的前 8 帧带随机长度的填充，之后不再填充。

服务端默认拒绝连接内部地址。没有凭证的请求一律按普通网页处理。

## 还没做

- 只支持 TCP，不支持 UDP。
- 本地入口没有密码，只应监听本机。
- 没有流量统计、多用户和配置文件。

## 许可

[GPL-3.0](LICENSE)
