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
	"bufio"
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kubeedge/kubeedge/pkg/stream"
	"github.com/stretchr/testify/require"
)

func forwardRequest(t *testing.T, s *StreamServer) *http.Request {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test-api"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, key)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	s.forwardAuth = portForwardAuth{clients: x509.NewCertPool(), clientName: "test-api"}
	s.forwardAuth.clients.AddCert(leaf)
	req := httptest.NewRequest("POST", "/portForward/default/test-pod", nil)
	req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf}}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "SPDY/3.1")
	req.Header.Set("X-Stream-Protocol-Version", "portforward.k8s.io")
	return req
}

func TestPortForwardGuards(t *testing.T) {
	s := testReplica(testTunnelPort)
	req := forwardRequest(t, s)
	check := func(status int) {
		t.Helper()
		w := httptest.NewRecorder()
		s.container.ServeHTTP(w, req)
		require.Equal(t, status, w.Code)
	}
	check(503)
	req.Header.Set(peerHeader, "1")
	check(403)
	req.Header.Del(peerHeader)
	req.Header.Del("Upgrade")
	check(400)
	req.Header.Set("Upgrade", "SPDY/3.1")
	tunnel := &callbackTunnel{write: func(*stream.Message) error { t.Fatal("unexpected frame for old EdgeCore"); return nil }}
	session := testSession(testNodeName, "192.0.2.40", tunnel)
	s.tunnel.register(session)
	check(501)
	req.TLS = nil
	check(403)
	require.False(t, session.tunnelClosed.Load())
}

func TestPortForwardPeerUpgrade(t *testing.T) {
	s := testReplica(testTunnelPort)
	req := forwardRequest(t, s)
	req.Header.Set("Authorization", "never relay")
	calls := 0
	s.forwardTransport = roundTripFunc(func(out *http.Request) (*http.Response, error) {
		calls++
		require.Equal(t, "192.0.2.11:10003", out.URL.Host)
		require.Equal(t, "1", out.Header.Get(peerHeader))
		require.Empty(t, out.Header.Get("Authorization"))
		require.Equal(t, "portforward.k8s.io", out.Header.Get("X-Stream-Protocol-Version"))
		return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader("unavailable")), Header: make(http.Header)}, nil
	})
	w := httptest.NewRecorder()
	s.container.ServeHTTP(w, req)
	require.Equal(t, 1, calls)
	require.Equal(t, 503, w.Code)
}

func TestPortForwardDuplex(t *testing.T) {
	s := testReplica(testTunnelPort)
	req := forwardRequest(t, s)
	tunnel := &callbackTunnel{}
	sess := testSession(testNodeName, "192.0.2.40", tunnel)
	sess.portForward = true
	s.tunnel.register(sess)
	spec := &stream.EdgedPortForwardConnection{Path: req.URL.Path, Method: req.Method, Header: req.Header}
	c := &portForwardConnection{session: sess, spec: spec, inbox: make(chan []byte, 3), done: make(chan struct{}), req: req}
	_, err := sess.AddAPIServerConnection(s, c)
	require.NoError(t, err)
	tunnel.write = func(m *stream.Message) error {
		data := m.Data
		if m.MessageType == stream.MessageTypePortForwardConnect {
			data, _ = json.Marshal(stream.PortForwardReply{Status: 101, Header: stream.PortForwardHeaders(req.Header)})
		}
		return sess.ProxyTunnelMessageToApiserver(stream.NewMessage(m.ConnectID, stream.MessageTypeData, data))
	}
	resp, err := c.RoundTrip(req)
	require.NoError(t, err)
	require.Equal(t, 101, resp.StatusCode)
	// Reproduce both upgrade writes (owner -> peer -> API server). The
	// first Connection value must remain Upgrade on the second hop.
	wire := *resp
	for hop := 1; hop <= 2; hop++ {
		var raw bytes.Buffer
		wire.Body = nil
		require.NoError(t, wire.Write(&raw))
		got, err := http.ReadResponse(bufio.NewReader(&raw), req)
		require.NoError(t, err)
		require.Equal(t, "HTTP/1.1", got.Proto, "hop %d", hop)
		require.False(t, got.Close, "hop %d", hop)
		require.Equal(t, []string{"Upgrade"}, got.Header.Values("Connection"), "hop %d", hop)
		require.Equal(t, "SPDY/3.1", got.Header.Get("Upgrade"))
		require.Equal(t, "portforward.k8s.io", got.Header.Get("X-Stream-Protocol-Version"))
		got.Body.Close()
		wire = *got
	}
	body := resp.Body.(io.ReadWriteCloser)
	_, err = body.Write([]byte("payload"))
	require.NoError(t, err)
	end := stream.NewMessage(c.GetMessageID(), stream.MessageTypeRemoveConnect, nil)
	require.NoError(t, sess.ProxyTunnelMessageToApiserver(end))
	data, err := io.ReadAll(body)
	require.NoError(t, err)
	require.Equal(t, "payload", string(data))
	require.NoError(t, body.Close())
	sess.DeleteAPIServerConnection(c)
	require.NoError(t, sess.ProxyTunnelMessageToApiserver(end))
	require.Empty(t, sess.apiServerConn)
}
