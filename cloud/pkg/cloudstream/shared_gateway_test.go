// Copyright 2026 The KubeEdge Authors.
// SPDX-License-Identifier: Apache-2.0

package cloudstream

import (
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kubeedge/kubeedge/pkg/stream"
	"github.com/stretchr/testify/require"
)

func TestSharedGatewayScope(t *testing.T) {
	s := testReplica(testTunnelPort)
	b := &isolatedScope{node: testNodeName, ns: "default", pod: "test-pod", client: "gateway"}
	s.tunnel.probe = b
	legacy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })
	h := s.gatewayRoutes(b, s.isolatedHandler(b), legacy)
	for _, tc := range []struct {
		path       string
		cn, header bool
		want       int
	}{
		{"/metrics", false, false, 204},
		{"/containerLogs/default/other/c", false, false, 204},
		{"/containerLogs/default/test-pod/c", false, false, 403},
		{"/exec/default/test-pod/id/c", false, false, 403},
		{"/portForward/default/other/id", false, false, 403},
		{"/metrics", true, false, 403},
		{"/containerLogs/default/other/c", false, true, 403},
	} {
		req := readRequest(tc.path)
		if tc.cn {
			req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{{Subject: pkix.Name{CommonName: b.client}}}}
		}
		if tc.header {
			req.Header.Set(stream.PodUIDHeader, "uid")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		require.Equal(t, tc.want, w.Code, tc.path)
	}
	req := readRequest("/containerLogs/default/test-pod/c")
	_, err := s.getSessionKey(req)
	require.Error(t, err)
	first := testSession(testNodeName, "192.0.2.1", &MockTunneler{})
	s.tunnel.register(first)
	req = withGatewaySession(req, first)
	_, ok := s.requestSession(req, testNodeName)
	require.True(t, ok)
	replacement := testSession(testNodeName, "192.0.2.1", &MockTunneler{})
	s.tunnel.register(replacement)
	defer replacement.Close()
	_, ok = s.requestSession(req, testNodeName)
	require.False(t, ok)
}
