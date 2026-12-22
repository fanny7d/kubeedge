// The unprivileged canary has no shell, Kubernetes credential or host access.
package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"time"
)

func main() {
	uid := os.Getenv("POD_UID")
	if uid == "" {
		os.Exit(2)
	}
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "relay-8080":
			if len(os.Args) != 2 {
				os.Exit(2)
			}
			// No user-selected host, network, port, command or shell.
			conn, err := net.DialTimeout("tcp4", "127.0.0.1:8080", 2*time.Second)
			if err != nil {
				os.Exit(1)
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
			go func() {
				_, _ = io.Copy(conn, os.Stdin)
				_ = conn.(*net.TCPConn).CloseWrite()
			}()
			if _, err := io.Copy(os.Stdout, conn); err != nil {
				os.Exit(1)
			}
		case "check":
			fmt.Println("exec-ok", uid)
			fmt.Fprintln(os.Stderr, "stderr-ok")
		case "exit7":
			os.Exit(7)
		default:
			os.Exit(2)
		}
		return
	}
	fmt.Println("gateway-probe ready", uid)
	go func() {
		for range time.Tick(10 * time.Second) {
			fmt.Println("gateway-probe tick", uid)
		}
	}()
	s := http.Server{Addr: "127.0.0.1:8080", ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprintln(w, "forward-ok", uid)
	})}
	if s.ListenAndServe() != nil {
		os.Exit(1)
	}
}
