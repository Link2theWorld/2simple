#!/usr/bin/env python3
"""Writes index.html, zh/index.html and sitemap.xml from the texts below."""
import html, json, pathlib, sys

BASE = "https://link2theworld.github.io/2simple/"
REPO = "https://github.com/Link2theWorld/2simple"
PKG = "https://pkg.go.dev/github.com/Link2theWorld/2simple"
CMD = "go install github.com/Link2theWorld/2simple/cmd/2simple@latest"

EN = dict(
    lang="en", path="", root="", readme=REPO + "#quick-start",
    title="2Simple: encrypted transport protocol over TLS and HTTP/2",
    desc="2Simple is an open-source, experimental encrypted transport protocol written in Go. It carries TCP connections over TLS and HTTP/2, with a local SOCKS5 port.",
    other=("zh/", "zh-Hans", "普通话"),
    h1="2Simple is an encrypted transport protocol",
    lede="It carries TCP connections over TLS and HTTP/2. Below is one complete frame. Type something and watch it change.",
    input="Your data", label="Frame bytes:", one="1 byte", many="{n} bytes",
    parts=["Data length", "Padding length", "Data", "Padding"],
    full="Each piece of your data travels in a frame like this one, and TLS encrypts the whole frame. The first 8 frames in each direction carry a random amount of padding, and later frames carry none.",
    empty="A frame with no data ends that direction cleanly. If the connection closes without one, it was cut off.",
    install="Install",
    install_p="You need Go 1.27. The same command runs the server and the client.",
    copy="Copy", done="Copied",
    install_q='The <a href="{readme}">quick start</a> shows how to set up the certificate, start both sides and check the connection.',
    status="<strong>2Simple is a prototype.</strong> The format can still change and nobody has audited its security. Do not use it in production.",
    how="How it works",
    how_p="An application connects to a SOCKS5 port on your own machine. The client turns each connection into one HTTP/2 request: the request body goes up, the response body comes down. Many connections share a few TLS sessions, so most of them skip the handshakes.",
    path_=["Application", "SOCKS5", "Client", "HTTP/2 inside TLS", "Server", "TCP", "Destination"],
    enc="What is encrypted",
    enc_p="Everything between the client and the server. From the server to the destination, traffic is only encrypted if the application does it, for example with HTTPS.",
    rows=[("Encryption", "TLS 1.2 or later, normally TLS 1.3. 2Simple does not invent its own cipher."),
          ("Checking the server", "A certificate issued to your domain by a publicly trusted CA. Self-signed certificates are rejected."),
          ("Checking the client", "A token derived from a shared password with HMAC-SHA256, sent inside TLS.")],
    loss="When the network drops packets",
    loss_p=["BBR speeds up quickly only once, at the start of a connection. If packets are lost at that moment, it settles on a speed that is far too low. On Linux, 2Simple notices this and restarts the fast phase.",
            "Several connections also carry one large transfer together. Fast connections carry more, and late pieces are sent again on another one, so one gap does not hold up everything else.",
            "Traffic normally uses TCP. When the link is poor or TCP cannot connect, the Apple client switches to UDP by itself, and goes back to TCP if UDP does not answer."],
    faq="Questions",
    qa=[("Is it a new encryption algorithm?", "No. Encryption comes from TLS. 2Simple defines how connections are carried and framed inside it."),
        ("How is it different from a plain TLS tunnel?", "A plain TLS tunnel usually opens one TLS connection for every TCP connection. 2Simple puts many of them into a few HTTP/2 connections."),
        ("Which applications can use it?", "Any application that supports SOCKS5 and uses TCP. UDP applications are not supported."),
        ("Which systems does it run on?", "Linux and macOS. It also compiles for Windows, but has not been tested there. There is no phone app.")],
    links=[("Source code", REPO), ("Go package reference", PKG), ("Apache-2.0 license", REPO + "/blob/main/LICENSE")],
)
ZH = dict(
    lang="zh-Hans", path="zh/", root="../", readme=REPO + "/blob/main/README_zh.md#试一下",
    title="2Simple：基于 TLS 和 HTTP/2 的加密传输协议",
    desc="2Simple 是一个实验中的开源加密传输协议，用 Go 写成，把 TCP 连接放进 TLS 和 HTTP/2 里传输，在本机提供 SOCKS5 入口。",
    other=("../", "en", "English"),
    h1='2Simple <span class="keep">是一个</span><span class="keep">加密传输协议</span>',
    lede='<span class="sentence">它把 TCP 连接放进 TLS 和 HTTP/2 里传输。</span><span class="sentence">下面就是完整的<span class="keep">一帧</span>，打几个字，看它怎么变。</span>',
    input="你的数据", label="这一帧的字节：", one="1 字节", many="{n} 字节",
    parts=["数据长度", "填充长度", "数据", "填充"],
    full="每一段数据都装在这样的一帧里传，外面再由 TLS 整个加密。每个方向的前 8 帧带随机长度的填充，之后不再填充。",
    empty="没有数据的帧表示这个方向正常结束。没见到它连接就断了，算意外中断。",
    install="安装",
    install_p="需要 Go 1.27。服务端和客户端是同一个命令。",
    copy="复制", done="已复制",
    install_q='怎么准备证书、启动两端、检查通不通，看<a href="{readme}">上手步骤</a>。',
    status="<strong>现在只是验证版。</strong>格式还会变，也没有经过安全审计，不要用在正式环境。",
    how="怎么工作",
    how_p="软件连到本机的 SOCKS5 入口，客户端把每条连接变成一个 HTTP/2 请求：请求正文是上行，响应正文是下行。很多连接共用少数几条 TLS 连接，所以大多数不用再握手。",
    path_=["软件", "SOCKS5", "客户端", "TLS 里的 HTTP/2", "服务端", "TCP", "目标"],
    enc="加密了哪一段",
    enc_p="客户端到服务端之间全部加密。服务端到目标那一段，要靠软件自己加密，比如 HTTPS。",
    rows=[("加密", "TLS 1.2 以上，一般是 TLS 1.3，不自创加密算法。"),
          ("确认服务端", "受信任的机构给网站域名签发的证书，不认自签的。"),
          ("确认客户端", "用 HMAC-SHA256 从共同的密码算出令牌，在 TLS 里发送。")],
    loss="线路丢包时",
    loss_p=["BBR 只在连接开头快速提速一次，那时碰上丢包，速度就会定得太低。在 Linux 上，2Simple 发现这种情况会让它重新提速。",
            "一个大文件还会由几条连接一起搬：快的多搬，迟到的那块换一条再发，一处缺口不会拖住全部。",
            "平时走 TCP。线路不好或者连不上时，苹果客户端自动改走 UDP；UDP 没有回应就换回 TCP。"],
    faq="常见问题",
    qa=[("这是新的加密算法吗？", "不是。加密由 TLS 完成，2Simple 规定的是连接在里面怎么装、怎么分帧。"),
        ("和普通的 TLS 隧道有什么不同？", "普通的 TLS 隧道通常每条 TCP 连接都单独开一条 TLS 连接，2Simple 把很多条放进少数几条 HTTP/2 连接里。"),
        ("哪些软件能用？", "支持 SOCKS5、走 TCP 的软件都能用。走 UDP 的软件不支持。"),
        ("能在哪些系统上运行？", "Linux 和 macOS。Windows 能编译，还没测过。没有手机应用。")],
    links=[("源代码", REPO), ("Go 包文档", PKG), ("Apache-2.0 许可", REPO + "/blob/main/LICENSE")],
)

def page(t):
    e = html.escape
    r, url = t["root"], BASE + t["path"]
    ld = [{"@context": "https://schema.org", "@type": "SoftwareSourceCode", "name": "2Simple", "description": t["desc"],
           "url": url, "codeRepository": REPO, "programmingLanguage": "Go", "license": "https://www.apache.org/licenses/LICENSE-2.0",
           "inLanguage": t["lang"], "keywords": "encryption, encrypted transport protocol, encrypted tunnel, TLS, HTTP/2, HTTP/3, QUIC, SOCKS5"}]
    cells = lambda *b: "".join(f"<b>{x}</b>" for x in b)
    n = lambda k: t["one"] if k == 1 else t["many"].replace("{n}", str(k))
    demo = [("len", ["00", "05"]), ("padlen", ["00", "03"]), ("data", ["68", "65", "6c", "6c", "6f"]), ("pad", ["00"] * 3)]
    parts = "\n".join(f'      <div class="part {c}"><div class="cells">{cells(*b)}</div><p>{e(l)}<span>{n(len(b))}</span></p></div>'
                      for (c, b), l in zip(demo, t["parts"]))
    path = "\n".join(f'    <li class="{"hop tls" if i == 3 else "hop" if i % 2 else "stop"}">' + (f"<span>{e(x)}</span>" if i % 2 else e(x)) + "</li>"
                     for i, x in enumerate(t["path_"]))
    return f'''<!doctype html>
<html lang="{t["lang"]}">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{e(t["title"])}</title>
<meta name="description" content="{e(t["desc"])}">
<link rel="canonical" href="{url}">
<link rel="alternate" hreflang="en" href="{BASE}">
<link rel="alternate" hreflang="zh-Hans" href="{BASE}zh/">
<link rel="alternate" hreflang="x-default" href="{BASE}">
<link rel="icon" href="{r}favicon.svg" type="image/svg+xml">
<link rel="stylesheet" href="{r}style.css">
<meta property="og:type" content="website">
<meta property="og:site_name" content="2Simple">
<meta property="og:title" content="{e(t["title"])}">
<meta property="og:description" content="{e(t["desc"])}">
<meta property="og:url" content="{url}">
<meta property="og:image" content="{BASE}share.png">
<meta property="og:image:width" content="1200">
<meta property="og:image:height" content="630">
<meta name="twitter:card" content="summary_large_image">
<script type="application/ld+json">{json.dumps(ld[0], ensure_ascii=False)}</script>
</head>
<body>
<header class="wrap top">
  <a class="name" href="./">2Simple</a>
  <nav><a href="{REPO}">GitHub</a><a href="{t["other"][0]}" hreflang="{t["other"][1]}" lang="{t["other"][1]}">{t["other"][2]}</a></nav>
</header>
<main class="wrap">
  <h1>{t["h1"]}</h1>
  <p class="lede">{t["lede"]}</p>
  <div class="frame">
    <label for="text">{e(t["input"])}</label>
    <input id="text" value="hello" maxlength="16" autocomplete="off" autocapitalize="off" spellcheck="false">
    <div class="bar" id="bar" role="img" aria-label="{e(t["label"])} 00 05 00 03 68 65 6c 6c 6f 00 00 00" data-label="{e(t["label"])}" data-one="{t["one"]}" data-many="{t["many"]}">
{parts}
    </div>
    <p class="note" id="note" data-full="{e(t["full"])}" data-empty="{e(t["empty"])}">{e(t["full"])}</p>
  </div>

  <section>
  <h2>{e(t["install"])}</h2>
  <p>{e(t["install_p"])}</p>
  <div class="cmd"><code id="command" tabindex="0">{CMD}</code><button id="copy" type="button" data-copy="{t["copy"]}" data-done="{t["done"]}" hidden>{t["copy"]}</button></div>
  <p>{t["install_q"].format(readme=t["readme"])}</p>
  <p>{t["status"]}</p>
  </section>

  <section>
  <h2>{e(t["how"])}</h2>
  <p>{e(t["how_p"])}</p>
  <ol class="path">
{path}
  </ol>
  </section>

  <section>
  <h2>{e(t["enc"])}</h2>
  <p>{e(t["enc_p"])}</p>
  <dl>
{chr(10).join(f"    <dt>{e(a)}</dt><dd>{e(b)}</dd>" for a, b in t["rows"])}
  </dl>
  </section>

  <section>
  <h2>{e(t["loss"])}</h2>
{chr(10).join(f"  <p>{e(x)}</p>" for x in t["loss_p"])}
  </section>

  <section class="qa">
  <h2>{e(t["faq"])}</h2>
{chr(10).join(f"  <h3>{e(q)}</h3>{chr(10)}  <p>{e(a)}</p>" for q, a in t["qa"])}
  </section>
</main>
<footer class="wrap"><p>{"".join(f'<a href="{u}">{e(a)}</a>' for a, u in t["links"])}</p></footer>
<script src="{r}frame.js"></script>
</body>
</html>
'''

here = pathlib.Path(__file__).resolve().parent
date = sys.argv[1]
for t in (EN, ZH):
    (here / t["path"] / "index.html").write_text(page(t), encoding="utf-8")
alt = "".join(f'<xhtml:link rel="alternate" hreflang="{l}" href="{BASE}{p}"/>' for l, p in (("en", ""), ("zh-Hans", "zh/"), ("x-default", "")))
(here / "sitemap.xml").write_text('<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" xmlns:xhtml="http://www.w3.org/1999/xhtml">\n'
    + "".join(f"<url><loc>{BASE}{p}</loc><lastmod>{date}</lastmod>{alt}</url>\n" for p in ("", "zh/")) + "</urlset>\n", encoding="utf-8")
