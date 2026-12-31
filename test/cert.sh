#!/usr/bin/env bash
# 在当前文件夹建一个只给测试用的机构，并给 test.example.com 签发证书。
# 只有带 testca 标签编译的程序才认它，正式编译的不认。
set -e; umask 077; N=${1:-test.example.com}
printf '[req]\ndistinguished_name=d\n[d]\n[ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign\n[leaf]\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:%s\n' "$N" > c.cnf
k() { openssl ecparam -name prime256v1 -genkey -noout -out "$1" 2>/dev/null; }
k ca.key; k privkey.pem
openssl req -sha256 -new -x509 -key ca.key -out ca.pem -subj "/CN=test ca" -days 14 -config c.cnf -extensions ca 2>/dev/null
openssl req -sha256 -new -key privkey.pem -out leaf.csr -subj "/CN=$N" -config c.cnf 2>/dev/null
openssl x509 -sha256 -req -in leaf.csr -CA ca.pem -CAkey ca.key -set_serial 0x$(openssl rand -hex 8) -out fullchain.pem -days 14 -extfile c.cnf -extensions leaf 2>/dev/null
openssl x509 -in ca.pem -outform der -out ca.der
