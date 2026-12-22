// Copyright 2026 The KubeEdge Authors.
// SPDX-License-Identifier: Apache-2.0

package cloudstream

import (
	"context"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/kubeedge/kubeedge/pkg/stream"
)

// Bind a request to the actual TLS-authenticated tunnel, even if a new
// session with the same node name arrives during the second Pod lookup.
type gatewaySessionKey struct{}

func (s *StreamServer) requestSession(req *http.Request, node string) (*Session, bool) {
	sess, ok := s.tunnel.getSession(node)
	if expected, bound := req.Context().Value(gatewaySessionKey{}).(*Session); bound && sess != expected {
		return nil, false
	}
	return sess, ok
}

func withGatewaySession(r *http.Request, sess *Session) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), gatewaySessionKey{}, sess))
}

func (s *StreamServer) sharedHandler(roots *x509.CertPool, path string) (http.Handler, error) {
	b := s.tunnel.probe
	if b == nil {
		return s.container, nil
	}
	pem, err := os.ReadFile(path)
	ca := x509.NewCertPool()
	if err != nil || !ca.AppendCertsFromPEM(pem) || !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("invalid dedicated gateway CA")
	}
	s.forwardAuth = portForwardAuth{clients: ca, clientName: b.client}
	return s.gatewayRoutes(b, s.isolatedHandler(b), s.container), nil
}

// Never turn a failed gateway request into an unauthenticated legacy one.
// Reserve the probe across all handlers. Leave existing metrics and other
// workloads on their original paths. No generic port-forward grant.
func (s *StreamServer) gatewayRoutes(b *isolatedScope, gateway, legacy http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(r.URL.Path, "/")
		probe := len(parts) >= 4 && parts[2] == b.ns && parts[3] == b.pod
		dedicated := r.TLS != nil && len(r.TLS.PeerCertificates) > 0 && r.TLS.PeerCertificates[0].Subject.CommonName == b.client
		if probe || dedicated || len(r.Header.Values(stream.PodUIDHeader)) > 0 || strings.HasPrefix(r.URL.Path, "/portForward/") {
			gateway.ServeHTTP(w, r)
			return
		}
		legacy.ServeHTTP(w, r)
	})
}
