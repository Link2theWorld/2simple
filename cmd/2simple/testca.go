//go:build testca

package main

import (
	"crypto/x509"
	"log"
	"os"
)

// 只给 test 目录里的脚本用：信任的机构换成 TS_TEST_CA 指定的那一个，域名和日期照样核对。
// 正式编译不带 testca 这个标签，程序里就没有这段。
func init() {
	der, err := os.ReadFile(os.Getenv("TS_TEST_CA"))
	if err != nil {
		return
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		log.Fatal(err)
	}
	roots = x509.NewCertPool()
	roots.AddCert(ca)
}
