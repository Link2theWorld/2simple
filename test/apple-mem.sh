#!/usr/bin/env bash
# 量苹果系统版客户端的内存：短连接很多、下载、对方不读。
cd "$(mktemp -d)" || exit; B=$OLDPWD/bin; umask 077
export TS_PASSWORD=$(openssl rand -hex 16); bash $B/../test/cert.sh; export TS_TEST_CA=$PWD/ca.der; N="-name test.example.com"
$B/tsbench-darwin-arm64 serve 127.0.0.1:5221 & p1=$!
$B/2simple-test-darwin-arm64 server $N -listen 127.0.0.1:8465 -allow 127.0.0.1:5221 2>/dev/null & p2=$!
$B/ts-apple-test client -server 127.0.0.1:8465 $N -listen 127.0.0.1:1110 2>err & p3=$!
trap 'kill $p1 $p2 $p3; wait 2>/dev/null; rm -rf "$PWD"' EXIT; sleep 0.7
fp() { /usr/bin/footprint -p $1 2>/dev/null | sed -nE 's/.*Footprint: ([0-9.]+ [KMG]B).*/\1/p' | head -1; }
t() { m=$1; shift; "$B/tsbench-darwin-arm64" $m -socks 127.0.0.1:1110 -target 127.0.0.1:5221 "$@" 2>&1 | tail -2; }
echo "刚启动 $(fp $p3)"
t many -mb 0.05 -p 20 -gap 200ms -t 8s; echo "日常强度（每秒约百次）后 $(fp $p3)"
for i in 1 2; do t many -mb 0.05 -p 10 -t 2s; echo "短连接第$i轮后 $(fp $p3)"; done
t down -mb 300 -p 3; echo "下载后 $(fp $p3)"; t up -mb 300 -p 3; echo "上传后 $(fp $p3)"
t slow -t 4s & sleep 3; echo "对方不读：客户端 $(fp $p3)，服务端 $(fp $p2)"; wait $!
cat err | sort | uniq -c | head -5
