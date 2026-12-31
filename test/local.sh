#!/usr/bin/env bash
# 在一台电脑上跑通：传输内容核对、半关闭、未授权请求、内部地址拦截。
# 用带 testca 标签编译的程序跑（2simple-test-*、ts-apple-test），它们才认测试用的证书。
# 用法：test/local.sh go|apple [tcp|udp]，不写就用默认的走法
set -u
kind=${1:-go}; here=$(cd "$(dirname "$0")/.." && pwd); B=${BIN:-$here/bin}
S=$(uname -s | tr A-Z a-z)-$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
if [ "$kind" = go ]; then o=0; else o=10; fi
case ${2:-} in tcp) way=-udp=off; o=$((o+1));; udp) way=-udp=always; o=$((o+2));; *) way=;; esac
srv=$((8445+o)); sink=$((5201+o)); sock=$((1090+o))
W=$(mktemp -d); cd "$W"; umask 077
export TS_PASSWORD=$(openssl rand -hex 16); bash "$here/test/cert.sh"; export TS_TEST_CA=$PWD/ca.der; N="-name test.example.com"
"$B/tsbench-$S" serve 127.0.0.1:$sink & p1=$!
"$B/2simple-test-$S" server $N -listen 127.0.0.1:$srv -allow 127.0.0.1:$sink 2>srv.log & p2=$!
if [ "$kind" = go ]; then C="$B/2simple-test-$S"; else C="$B/ts-apple-test"; fi
"$C" client $way -server 127.0.0.1:$srv $N -listen 127.0.0.1:$sock 2>cli.log & p3=$!
trap 'kill $p1 $p2 $p3 2>/dev/null; wait 2>/dev/null; rm -rf "$W"' EXIT
sleep 1
t() { m=$1; shift; timeout 25 "$B/tsbench-$S" $m -socks 127.0.0.1:$sock -target 127.0.0.1:$sink "$@" 2>&1 | tail -4; }
mem() { if [ "$(uname -s)" = Darwin ]; then /usr/bin/footprint -p "$1" 2>/dev/null | sed -nE 's/.*Footprint: ([0-9.]+ [KMG]B).*/\1/p' | head -1; else awk '/^VmRSS/{printf "%.1f MB",$2/1024}' /proc/$1/status; fi; }
rss() { echo "占用（$1）：服务端 $(mem $p2)，客户端 $(mem $p3)"; }
rss 刚启动
t down -mb 200 -p 3; rss 下载后; t up -mb 200 -p 3; rss 上传后; t echo -n 200; t many -mb 0.05 -p 30 -t 4s
rss 测完
c() { curl -sk --noproxy '*' --max-time 5 "$@"; }
c -o /dev/null -w '首页 %{http_code}，HTTP/%{http_version}\n' https://127.0.0.1:$srv/
a=$(c -X POST -i https://127.0.0.1:$srv/api/v1/sync -d x | grep -viE '^(date|x-request-id):'); b=$(c -X POST -i https://127.0.0.1:$srv/nope -d x | grep -viE '^(date|x-request-id):')
if [ -n "$a" ] && [ "$a" = "$b" ]; then echo "未授权：隧道地址和不存在的网页回应一样"; else echo "未授权：回应不一样！"; fi
bad=0; for x in 127.0.0.1:$srv localhost:22 192.168.1.1:80 169.254.169.254:80 100.100.100.200:80; do
  r=$(curl -s --max-time 3 --noproxy '' -x socks5h://127.0.0.1:$sock "http://$x/" -o /dev/null -w '%{http_code}'); [ "$r" = 000 ] || bad=1; done
[ $bad = 0 ] && echo "内部地址：五个都连不上（正确）" || echo "内部地址：有能连上的！"
# 证书要严格核对：域名对不上、或者不是受信任的机构签的，都不能连
strict() { "$1" client $way -name "$2" -server 127.0.0.1:$srv -listen 127.0.0.1:$((sock+1000)) >/dev/null 2>strict.log & p=$!; sleep 0.5
  r=$(curl -s --noproxy '' --max-time 4 -x socks5h://127.0.0.1:$((sock+1000)) http://127.0.0.1:$sink/ -o /dev/null -w '%{http_code}'); kill $p; wait $p 2>/dev/null
  if [ "$r" = 000 ] && grep -q 隧道没建成 strict.log; then echo "$3：没连上（正确）"; else echo "$3：居然连上了！"; fi; }
strict "$C" other.example.com 证书域名不对; strict "${C/-test/}" test.example.com 正式编译的程序遇到测试证书
timeout 5 "$B/2simple-$S" server $N -listen 127.0.0.1:$((srv+1000)) 2>formal.log; grep -q 证书不能用 formal.log && echo "正式编译的服务端遇到测试证书：不启动（正确）" || echo "正式编译的服务端居然启动了！"
sed -E 's/^[0-9/]+ [0-9:.]+ //' cli.log srv.log | sort | uniq -c | sort -rn | head -5
