package main

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"os"
	"runtime"
)

func main() {
	runtime.LockOSThread()
	roots := x509.NewCertPool()
	pem, err := os.ReadFile(os.Args[2])
	if err != nil || !roots.AppendCertsFromPEM(pem) {
		panic("fixture certificate")
	}
	conn, err := tls.Dial("tcp", os.Args[1], &tls.Config{RootCAs: roots, ServerName: "localhost"})
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	if _, err = fmt.Fprint(conn, "GET / HTTP/1.0\r\n\r\n"); err != nil {
		panic(err)
	}
	if _, err = io.Copy(os.Stdout, conn); err != nil {
		panic(err)
	}
}
