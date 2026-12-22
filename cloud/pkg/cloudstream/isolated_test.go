// Copyright 2026 The KubeEdge Authors.
// SPDX-License-Identifier: Apache-2.0
package cloudstream

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kubeedge/kubeedge/pkg/stream"
	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestIsolatedRequests(t *testing.T) {
	b := &isolatedScope{ns: "ns", node: "node", pod: "probe", uid: "id", container: "probe", image: "image"}
	log := httptest.NewRequest("GET", "/containerLogs/ns/probe/probe", nil)
	require.Equal(t, 409, b.validate(log))
	log.Header.Set(stream.PodUIDHeader, "id")
	require.Equal(t, 200, b.validate(log))
	log.Header.Add(stream.PodUIDHeader, "other")
	require.Equal(t, 409, b.validate(log))
	for _, c := range []struct {
		path string
		code int
	}{
		{"/portForward/ns/probe/id", 200}, {"/portForward/ns/probe/wrong", 403}, {"/portForward/ns/probe", 403},
		{"/exec/ns/probe/id/probe?command=/app&command=check", 200},
		{"/exec/ns/probe/id/probe?command=/app&command=relay-8080", 403},
		{"/metrics", 403}, {"/attach/ns/probe/id/probe", 403},
	} {
		r := httptest.NewRequest("POST", c.path, nil)
		r.Header.Set("Upgrade", "SPDY/3.1")
		require.Equal(t, c.code, b.validate(r))
		r.Header.Set(peerHeader, "1")
		require.Equal(t, 400, b.validate(r))
	}
	p := &core.Pod{ObjectMeta: meta.ObjectMeta{Namespace: "ns", Name: "probe", UID: "id"}, Spec: core.PodSpec{NodeName: "node", Containers: []core.Container{{Name: "probe", Image: "image"}}}}
	require.True(t, b.matches(p))
	p.UID = "changed"
	require.False(t, b.matches(p))
	s := testReplica(testTunnelPort)
	r := forwardRequest(t, s)
	for _, path := range []string{"/containerLogs/ns/probe/probe", "/exec/ns/probe/id/probe", "/portForward/ns/probe/id"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		w := httptest.NewRecorder()
		s.isolatedHandler(b).ServeHTTP(w, req)
		require.Equal(t, 403, w.Code)
	}
	r.URL.Path = "/portForward/ns/probe/wrong"
	w := httptest.NewRecorder()
	s.isolatedHandler(b).ServeHTTP(w, r)
	require.Equal(t, 403, w.Code)
}
func TestIsolatedNodeCertificate(t *testing.T) {
	leaf := &x509.Certificate{Raw: []byte("node cert"), Subject: pkix.Name{CommonName: "system:node:node", Organization: []string{"system:nodes"}}}
	fingerprint := sha256.Sum256(leaf.Raw)
	b := isolatedScope{node: "node", fingerprint: hex.EncodeToString(fingerprint[:])}
	r := httptest.NewRequest(http.MethodGet, "/v1/kubeedge/connect", nil)
	r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf}, VerifiedChains: [][]*x509.Certificate{{leaf}}}
	r.Header.Set(stream.SessionKeyHostNameOverride, "node")
	r.Header.Set(stream.SessionKeyPortForward, "1")
	r.Header.Set(stream.SessionKeyHTTPStatus, "1")
	require.False(t, b.verifiedTunnel(r))
	r.Header.Set(stream.SessionKeyLogUID, "1")
	require.True(t, b.verifiedTunnel(r))
	r.Header.Set(stream.SessionKeyHostNameOverride, "spoofed")
	require.False(t, b.verifiedTunnel(r))
	r.Header.Set(stream.SessionKeyHostNameOverride, "node")
	leaf.Raw = []byte("different")
	require.False(t, b.verifiedTunnel(r))
}
