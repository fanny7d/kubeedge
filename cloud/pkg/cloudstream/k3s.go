//go:build k3s

/*
Copyright 2026 The KubeEdge Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cloudstream

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rancher/remotedialer"
	"k8s.io/klog/v2"
)

// A K3s server in agent egress mode never reaches the host's DNAT rules.
// Terminate that hop inside CloudCore, not in a second daemon on the device.
// Requests then use the same CloudStream routes and EdgeStream session as
// other clusters. The adapter never opens a socket on a host interface.
type pipeListener struct {
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
}

func (l *pipeListener) Addr() net.Addr { return &net.UnixAddr{Name: "cloudstream", Net: "pipe"} }
func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error { l.once.Do(func() { close(l.done) }); return nil }
func (l *pipeListener) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	client, server := net.Pipe()
	select {
	case l.conns <- server:
		return client, nil
	case <-l.done:
	case <-ctx.Done():
	}
	client.Close()
	server.Close()
	return nil, net.ErrClosed
}

func startK3s(s *StreamServer) {
	dir := os.Getenv("KUBEEDGE_K3S_CREDENTIALS")
	if dir == "" {
		return
	}
	if err := s.startK3sAdapter(dir); err != nil {
		klog.Errorf("K3s CloudStream adapter disabled: %v", err)
	}
}

func (s *StreamServer) startK3sAdapter(dir string) error {
	endpoint, err := url.Parse(os.Getenv("KUBEEDGE_K3S_SUPERVISOR"))
	if err != nil || endpoint.Scheme != "wss" || endpoint.Host == "" || endpoint.User != nil || endpoint.Path != "/v1-k3s/connect" {
		return errors.New("invalid K3s supervisor URL")
	}
	if s.forwardAuth.clients == nil || s.forwardAuth.clientName == "" {
		return errors.New("missing API server client identity")
	}
	load := func(name string) (tls.Certificate, error) {
		return tls.LoadX509KeyPair(filepath.Join(dir, name+".crt"), filepath.Join(dir, name+".key"))
	}
	serving, err := load("serving")
	if err != nil {
		return err
	}
	node, err := load("node")
	if err != nil {
		return err
	}
	identity, err := x509.ParseCertificate(node.Certificate[0])
	if err != nil || !strings.HasPrefix(identity.Subject.CommonName, "system:node:") {
		return errors.New("invalid K3s node certificate")
	}
	ca, err := os.ReadFile(filepath.Join(dir, "server-ca.crt"))
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return errors.New("invalid K3s server CA")
	}
	listener := &pipeListener{conns: make(chan net.Conn), done: make(chan struct{})}
	server := &http.Server{
		ReadHeaderTimeout: 10 * time.Second,
		TLSConfig:         &tls.Config{Certificates: []tls.Certificate{serving}, ClientCAs: s.forwardAuth.clients, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.TLS.PeerCertificates[0].Subject.CommonName != s.forwardAuth.clientName {
				http.Error(w, "Forbidden", 403)
				return
			}
			s.container.ServeHTTP(w, r)
		}),
	}
	go func() {
		if err := server.ServeTLS(listener, "", ""); err != nil {
			klog.Errorf("K3s stream listener: %v", err)
		}
	}()
	ws := &websocket.Dialer{HandshakeTimeout: 10 * time.Second, TLSClientConfig: &tls.Config{RootCAs: roots, Certificates: []tls.Certificate{node}, MinVersion: tls.VersionTLS12}}
	addr := fmt.Sprintf("127.0.0.1:%d", s.tunnel.tunnelPort)
	allow := func(network, address string) bool { return network == "tcp" && address == addr }
	go func() {
		for {
			err := remotedialer.ConnectToProxyWithDialer(context.Background(), endpoint.String(), nil, allow, ws, listener.dial, func(context.Context, *remotedialer.Session) error {
				klog.Infof("K3s egress connected for %s on %s", identity.Subject.CommonName, addr)
				return nil
			})
			klog.Warningf("K3s egress disconnected: %v", err)
			select {
			case <-listener.done:
				return
			case <-time.After(5 * time.Second):
			}
		}
	}()
	return nil
}
