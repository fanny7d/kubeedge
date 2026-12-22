// Copyright 2026 The KubeEdge Authors.
// SPDX-License-Identifier: Apache-2.0

package edgestream

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"github.com/kubeedge/kubeedge/pkg/stream"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/klog/v2"
	"net"
	"net/http"
	"net/url"
	"os"
)

// An optional independent tunnel for a single test workload. It neither
// replaces the configured EdgeStream connection nor changes the Hub.
type debugBinding struct {
	Server, CAFile, Node, Namespace, Pod, UID, Container string
}

func (e *edgestream) runCanary(ctx context.Context, path string, cert tls.Certificate) {
	var b debugBinding
	raw, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(raw, &b) != nil || b.Node != e.hostnameOverride || b.Node == "" ||
		len(validation.IsDNS1123Subdomain(b.Pod)) != 0 || len(validation.IsDNS1123Label(b.Container)) != 0 ||
		len(validation.IsDNS1123Label(b.Namespace)) != 0 || len(validation.IsDNS1123Label(b.UID)) != 0 {
		klog.Error("Invalid isolated stream binding")
		return
	}
	host, port, err := net.SplitHostPort(b.Server)
	if err != nil || port != "443" || len(validation.IsDNS1123Subdomain(host)) != 0 {
		klog.Error("Invalid isolated stream address")
		return
	}
	roots := x509.NewCertPool()
	pem, err := os.ReadFile(b.CAFile)
	if err != nil || !roots.AppendCertsFromPEM(pem) {
		klog.Error("Invalid isolated stream CA")
		return
	}
	clone := *e
	clone.binding = &b
	clone.maintain(ctx, url.URL{Scheme: "wss", Host: b.Server, Path: "/v1/kubeedge/connect"}, &tls.Config{
		ServerName: host, RootCAs: roots, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12,
	})
}

func (b *debugBinding) allow(con stream.EdgedConnection) bool {
	root := "/" + b.Namespace + "/" + b.Pod
	valid := func(u url.URL) bool {
		return u.Scheme == "http" && u.Host == "127.0.0.1:10350" && u.RawPath == "" && u.User == nil && u.Opaque == ""
	}
	switch c := con.(type) {
	case *stream.EdgedLogsConnection:
		return valid(c.URL) && c.URL.Path == "/containerLogs"+root+"/"+b.Container && c.ReportStatus &&
			len(c.Header.Values(stream.PodUIDHeader)) == 1 && c.Header.Get(stream.PodUIDHeader) == b.UID
	case *stream.EdgedExecConnection:
		args := c.URL.Query()["command"]
		return valid(c.URL) && c.URL.Path == "/exec"+root+"/"+b.UID+"/"+b.Container && c.Method == http.MethodPost &&
			len(args) == 2 && args[0] == "/app" && (args[1] == "check" || args[1] == "exit7")
	case *stream.EdgedPortForwardConnection:
		return c.Method == http.MethodPost && c.Path == "/portForward"+root+"/"+b.UID && c.RawQuery == "" && c.Valid()
	}
	return false
}
