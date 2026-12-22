// Copyright 2026 The KubeEdge Authors.
// SPDX-License-Identifier: Apache-2.0

package cloudstream

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	v1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"

	"github.com/kubeedge/kubeedge/pkg/stream"
)

// Isolated CloudCore only serves the selected workload. It never joins
// leader election, updates Node.status, or allocates a shared tunnel port.
type isolatedScope struct {
	node, ns, pod, uid, container, image string
	fingerprint, client                  string
}

func scopeFromEnv() (*isolatedScope, error) {
	b := &isolatedScope{
		node:        os.Getenv("TARGET_NODE"),
		ns:          os.Getenv("TARGET_NAMESPACE"),
		pod:         os.Getenv("TARGET_POD"),
		uid:         os.Getenv("TARGET_UID"),
		container:   os.Getenv("TARGET_CONTAINER"),
		image:       os.Getenv("TARGET_IMAGE"),
		fingerprint: os.Getenv("NODE_CERT_SHA256"),
		client:      os.Getenv("GATEWAY_CLIENT_CN"),
	}
	fp, err := hex.DecodeString(b.fingerprint)
	if err != nil || len(fp) != sha256.Size || b.client == "" || !strings.Contains(b.image, "@sha256:") ||
		len(validation.IsDNS1123Subdomain(b.node)) != 0 || len(validation.IsDNS1123Subdomain(b.pod)) != 0 ||
		len(validation.IsDNS1123Label(b.uid)) != 0 || len(validation.IsDNS1123Label(b.ns)) != 0 || len(validation.IsDNS1123Label(b.container)) != 0 {
		return nil, errors.New("invalid isolated stream scope")
	}
	return b, nil
}

func (b *isolatedScope) verifyNode(cs tls.ConnectionState) error {
	if len(cs.VerifiedChains) > 0 && len(cs.PeerCertificates) > 0 {
		cert := cs.PeerCertificates[0]
		id := sha256.Sum256(cert.Raw)
		if cert.Subject.CommonName == "system:node:"+b.node && slices.Contains(cert.Subject.Organization, "system:nodes") && hex.EncodeToString(id[:]) == b.fingerprint {
			return nil
		}
	}
	return errors.New("unexpected node certificate")
}

func (b *isolatedScope) verifiedTunnel(r *http.Request) bool {
	return r.TLS != nil && b.verifyNode(*r.TLS) == nil &&
		len(r.Header.Values(stream.SessionKeyHostNameOverride)) == 1 && r.Header.Get(stream.SessionKeyHostNameOverride) == b.node &&
		r.Header.Get(stream.SessionKeyLogUID) == "1" && r.Header.Get(stream.SessionKeyHTTPStatus) == "1" && r.Header.Get(stream.SessionKeyPortForward) == "1"
}

func (b *isolatedScope) validate(r *http.Request) int {
	if r.Header.Get(peerHeader) != "" || r.URL.RawPath != "" || r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
		return 400
	}
	root := "/" + b.ns + "/" + b.pod
	switch r.URL.Path {
	case "/containerLogs" + root + "/" + b.container:
		if r.Method != "GET" || r.Header.Get("Upgrade") != "" {
			return 405
		}
		if len(r.Header.Values(stream.PodUIDHeader)) != 1 || r.Header.Get(stream.PodUIDHeader) != b.uid {
			return 409
		}
	case "/exec" + root + "/" + b.uid + "/" + b.container, "/portForward" + root + "/" + b.uid:
		if r.Method != "POST" || !strings.EqualFold(r.Header.Get("Upgrade"), "SPDY/3.1") {
			return 400
		}
		if strings.HasPrefix(r.URL.Path, "/exec/") {
			cmd := r.URL.Query()["command"]
			if len(cmd) != 2 || cmd[0] != "/app" || (cmd[1] != "check" && cmd[1] != "exit7") {
				return 403
			}
		} else if r.URL.RawQuery != "" {
			return 400
		}
	default:
		return 403
	}
	return 200
}

func (b *isolatedScope) matches(p *core.Pod) bool {
	return p.Namespace == b.ns && p.Name == b.pod && string(p.UID) == b.uid && p.Spec.NodeName == b.node && p.DeletionTimestamp == nil &&
		!p.Spec.HostNetwork && !p.Spec.HostPID && !p.Spec.HostIPC && len(p.Spec.Containers) == 1 && p.Spec.Containers[0].Name == b.container && p.Spec.Containers[0].Image == b.image
}

func (s *StreamServer) isolatedHandler(b *isolatedScope) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.forwardAuth.authorized(r, false) {
			http.Error(w, "gateway certificate required", 403)
			return
		}
		if code := b.validate(r); code != 200 {
			http.Error(w, http.StatusText(code), code)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		p, err := s.tunnel.kubeClient.Pods(b.ns).Get(ctx, b.pod, meta.GetOptions{})
		cancel()
		if err != nil {
			http.Error(w, "pod lookup failed", 503)
			return
		}
		if !b.matches(p) {
			http.Error(w, "stale pod binding", 409)
			return
		}
		sess, ok := s.tunnel.getSession(b.node)
		if !ok || (s.tunnel.probe != nil && !sess.gatewayVerified) {
			http.Error(w, "isolated tunnel unavailable", 503)
			return
		}
		// Rebuild hop headers. Never forward external identity or peer routing hints.
		if r.Method == http.MethodGet {
			r.Header = make(http.Header)
			r.Header.Set(stream.PodUIDHeader, b.uid)
		} else {
			r.Header = stream.PortForwardHeaders(r.Header)
		}
		klog.Infof("Verified gateway %s operation=%s node=%s podUID=%s", b.client, strings.Split(r.URL.Path, "/")[1], b.node, b.uid)
		s.container.ServeHTTP(w, withGatewaySession(r, sess))
	})
}

func isolatedTLS(name string) (*tls.Config, error) {
	roots := x509.NewCertPool()
	base := "/etc/isolated/" + name
	ca, err := os.ReadFile(base + "-ca.crt")
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("invalid %s client CA", name)
	}
	cert, err := tls.LoadX509KeyPair(base+".crt", base+".key")
	if err != nil {
		return nil, err
	}
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots, SessionTicketsDisabled: true}, nil
}

// RunIsolated serves only the pinned CloudStream routes with separate node
// and gateway trust roots. Its service account only needs get on the bound Pod.
func RunIsolated(ctx context.Context) error {
	b, err := scopeFromEnv()
	if err != nil {
		return err
	}
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return err
	}
	api, err := v1.NewForConfig(cfg)
	if err != nil {
		return err
	}
	edgeTLS, err := isolatedTLS("edge")
	if err != nil {
		return err
	}
	edgeTLS.VerifyConnection = b.verifyNode
	gatewayTLS, err := isolatedTLS("gateway")
	if err != nil {
		return err
	}
	gatewayTLS.VerifyConnection = func(cs tls.ConnectionState) error {
		if len(cs.VerifiedChains) == 0 || len(cs.PeerCertificates) == 0 || cs.PeerCertificates[0].Subject.CommonName != b.client {
			return errors.New("unexpected gateway certificate")
		}
		return nil
	}
	t := newTunnelServerWithClient(0, api, 0, 0)
	t.isolated = b
	t.installDefaultHandler()
	s := newStreamServer(t)
	s.forwardAuth = portForwardAuth{clients: gatewayTLS.ClientCAs, clientName: b.client}
	s.installDebugHandler()
	gateway := &http.Server{Addr: ":10003", Handler: s.isolatedHandler(b), TLSConfig: gatewayTLS, ReadHeaderTimeout: 8 * time.Second, IdleTimeout: 60 * time.Second}
	edge := &http.Server{Addr: ":10004", Handler: t.container, TLSConfig: edgeTLS, ReadHeaderTimeout: 8 * time.Second, IdleTimeout: 30 * time.Second}
	health := &http.Server{Addr: ":8081", ReadHeaderTimeout: 5 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			w.WriteHeader(405)
			return
		}
		switch r.URL.Path {
		case "/readyz":
			w.WriteHeader(200)
		case "/connected":
			if _, ok := t.getSession(b.node); !ok {
				w.WriteHeader(503)
				return
			}
			w.WriteHeader(200)
		default:
			w.WriteHeader(404)
		}
	})}
	errs := make(chan error, 3)
	go func() { errs <- gateway.ListenAndServeTLS("", "") }()
	go func() { errs <- edge.ListenAndServeTLS("", "") }()
	go func() { errs <- health.ListenAndServe() }()
	klog.Infof("CloudCore isolated CloudStream node=%s podUID=%s", b.node, b.uid)
	select {
	case err = <-errs:
	case <-ctx.Done():
	}
	_ = health.Close()
	_ = edge.Close()
	if sess, ok := t.getSession(b.node); ok {
		sess.Close()
	}
	_ = gateway.Close()
	return err
}
