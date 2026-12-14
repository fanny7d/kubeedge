/*
Copyright 2020 The KubeEdge Authors.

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
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
	"github.com/kubeedge/kubeedge/common/constants"
	"github.com/kubeedge/kubeedge/edge/pkg/edgestream"
	"github.com/kubeedge/kubeedge/pkg/stream"
)

const (
	logPath     = "/containerLogs/default/test-pod/app?tailLines=2"
	metricsPath = "/stats/summary?only_cpu_and_memory=true"
)

func testReplica(port int) *StreamServer {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: testNodeName}}
	node.Status.DaemonEndpoints.KubeletEndpoint.Port = testTunnelPort + 1
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"}, Spec: corev1.PodSpec{NodeName: testNodeName}}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: modules.TunnelPort, Namespace: constants.SystemNamespace, Annotations: map[string]string{
		modules.TunnelPortRecordAnnotationKey: `{"ipTunnelPort":{"192.0.2.10":10350,"192.0.2.11":10351}}`,
	}}}
	client := fake.NewSimpleClientset(node, pod, cm)
	s := newStreamServer(newTunnelServerWithClient(port, client.CoreV1(), time.Millisecond, time.Second))
	s.installDebugHandler()
	s.streamPort = 10003
	return s
}

func readRequest(path string) *http.Request {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Host = "192.0.2.40:10350"
	if strings.HasPrefix(path, "/stats/") {
		req.Header.Set("X-Forwarded-Uri", "/api/v1/nodes/"+testNodeName+"/proxy/stats/summary")
	}
	return req
}

type callbackTunnel struct {
	MockTunneler
	write func(*stream.Message) error
}

func (c *callbackTunnel) WriteMessage(m *stream.Message) error {
	return c.write(m)
}

// 计数以捕获第一次提交后的重复 WriteHeader，ResponseRecorder 自身会忽略它。
type countedRecorder struct {
	*httptest.ResponseRecorder
	headers int
}

func (r *countedRecorder) WriteHeader(code int) {
	r.headers++
	r.ResponseRecorder.WriteHeader(code)
}

func TestReadResponseLifecycle(t *testing.T) {
	for _, path := range []string{logPath, metricsPath} {
		for _, tc := range []struct {
			name string
			want int
			body string
		}{
			{"absent", 503, "Service Unavailable\n"},
			{"closed", 503, "Service Unavailable\n"},
			{"write error", 502, "Bad Gateway\n"},
			{"lost before data", 503, "Service Unavailable\n"},
			{"empty EOF", 200, ""},
			{"normal EOF", 200, "payload"},
			{"lost after data", 200, "payload"},
		} {
			t.Run(path+"/"+tc.name, func(t *testing.T) {
				s := testReplica(testTunnelPort)
				tun := &callbackTunnel{}
				session := testSession(testNodeName, "192.0.2.40", tun)
				if tc.name != "absent" {
					s.tunnel.register(session)
				}
				if tc.name == "closed" {
					// 人工保留索引，模拟注销与查询交错。
					session.tunnelClosed.Store(true)
				}
				tun.write = func(m *stream.Message) error {
					switch tc.name {
					case "write error":
						return io.ErrClosedPipe
					case "lost before data":
						session.Close()
						return nil
					case "absent", "closed":
						t.Fatal("unexpected tunnel write")
					}
					if tc.body == "payload" {
						require.NoError(t, session.ProxyTunnelMessageToApiserver(stream.NewMessage(m.ConnectID, stream.MessageTypeData, []byte(tc.body))))
					}
					if tc.name == "lost after data" {
						session.Close()
						return nil
					}
					return session.ProxyTunnelMessageToApiserver(stream.NewMessage(m.ConnectID, stream.MessageTypeRemoveConnect, nil))
				}
				w := &countedRecorder{ResponseRecorder: httptest.NewRecorder()}
				s.container.ServeHTTP(w, readRequest(path))
				require.Equal(t, tc.want, w.Code)
				require.Equal(t, tc.body, w.Body.String())
				require.LessOrEqual(t, w.headers, 1)
				require.Empty(t, session.apiServerConn)
				if tc.name == "write error" {
					require.Empty(t, s.tunnel.sessions)
				}
			})
		}
	}
}

func TestReadRetryToOwner(t *testing.T) {
	first, owner := testReplica(testTunnelPort), testReplica(testTunnelPort+1)
	tun := &callbackTunnel{}
	active := testSession(testNodeName, "192.0.2.40", tun)
	owner.tunnel.register(active)
	tun.write = func(m *stream.Message) error {
		if err := active.ProxyTunnelMessageToApiserver(stream.NewMessage(m.ConnectID, stream.MessageTypeData, []byte("owner"))); err != nil {
			return err
		}
		return active.ProxyTunnelMessageToApiserver(stream.NewMessage(m.ConnectID, stream.MessageTypeRemoveConnect, nil))
	}
	var calls atomic.Int32
	peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get(peerHeader) != "1" || r.Header.Get("Authorization") != "" || (r.URL.RequestURI() != logPath && r.URL.RequestURI() != metricsPath) {
			t.Error("unexpected forwarded request")
		}
		owner.container.ServeHTTP(w, r)
	}))
	defer peer.Close()
	pool := x509.NewCertPool()
	pool.AddCert(peer.Certificate())
	transport := newPeerTransport(pool)
	transport.TLSClientConfig.ServerName = peer.Certificate().DNSNames[0]
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != "192.0.2.11:10003" {
			return nil, errors.New("unexpected peer")
		}
		return (&net.Dialer{}).DialContext(ctx, network, peer.Listener.Addr().String())
	}
	defer transport.CloseIdleConnections()
	first.peerTransport = transport
	for _, path := range []string{logPath, metricsPath} {
		// 首次写失败也能重试；第二个请求不再命中已失效的本地索引。
		first.tunnel.register(testSession(testNodeName, "192.0.2.40", &MockTunneler{err: io.ErrClosedPipe}))
		for i := 0; i < 2; i++ {
			w := httptest.NewRecorder()
			req := readRequest(path)
			req.Header.Set("Authorization", "test-only")
			first.container.ServeHTTP(w, req)
			require.Equal(t, 200, w.Code)
			require.Equal(t, "owner", w.Body.String())
			require.Empty(t, w.Header().Get(peerHeader))
		}
	}
	active.Close()
	owner.peerTransport = transport
	w := httptest.NewRecorder()
	first.container.ServeHTTP(w, readRequest(logPath))
	require.Equal(t, 503, w.Code)
	req := readRequest(logPath)
	req.Header.Set(peerHeader, "1")
	first.container.ServeHTTP(httptest.NewRecorder(), req)
	require.EqualValues(t, 5, calls.Load())
}

func TestTunnelDisconnect(t *testing.T) {
	s := testReplica(testTunnelPort)
	s.tunnel.installDefaultHandler()
	done := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(done)
		s.tunnel.container.ServeHTTP(w, r)
	}))
	defer server.Close()
	h := http.Header{}
	h.Set(stream.SessionKeyHostNameOverride, testNodeName)
	h.Set(stream.SessionKeyInternalIP, "192.0.2.40")
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/kubeedge/connect", h)
	require.NoError(t, err)
	defer c.Close()
	require.Eventually(t, func() bool { _, ok := s.tunnel.getSession(testNodeName); return ok }, time.Second, time.Millisecond)
	w := httptest.NewRecorder()
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		s.container.ServeHTTP(w, readRequest(logPath))
	}()
	require.NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
	_, _, err = c.ReadMessage()
	require.NoError(t, err)
	require.NoError(t, c.Close())
	for _, ch := range []chan struct{}{done, readDone} {
		select {
		case <-ch:
		case <-time.After(time.Second):
			t.Fatal("disconnect blocked")
		}
	}
	require.Equal(t, 503, w.Code)
	require.Empty(t, s.tunnel.sessions)
	require.Empty(t, s.tunnel.byIP)
}

func TestQuietFollowAndCancellation(t *testing.T) {
	s := testReplica(testTunnelPort)
	tun := &callbackTunnel{}
	session := testSession(testNodeName, "192.0.2.40", tun)
	s.tunnel.register(session)
	removed := make(chan struct{})
	tun.write = func(m *stream.Message) error {
		if m.MessageType == stream.MessageTypeRemoveConnect {
			close(removed)
		}
		return nil
	}
	done := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(done)
		s.container.ServeHTTP(w, r)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+logPath+"&follow=true", nil)
	require.NoError(t, err)
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	require.Equal(t, 200, resp.StatusCode)
	cancel()
	resp.Body.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("request not released")
	}
	select {
	case <-removed:
	default:
		t.Fatal("edge did not receive cancellation")
	}
	require.Empty(t, session.apiServerConn)
	tun.write = func(*stream.Message) error { return io.ErrClosedPipe }
	w := httptest.NewRecorder()
	s.container.ServeHTTP(w, readRequest(logPath+"&follow=true"))
	require.Equal(t, 502, w.Code)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func TestNoReplayAfterFirstByteOrUnknownOwner(t *testing.T) {
	s := testReplica(testTunnelPort)
	calls := 0
	s.peerTransport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	w := httptest.NewRecorder()
	s.container.ServeHTTP(w, readRequest(logPath))
	require.Equal(t, 503, w.Code, "unmarked response from old CloudCore must not mask failure")
	require.Equal(t, 1, calls)
	tun := &callbackTunnel{}
	local := testSession(testNodeName, "192.0.2.40", tun)
	s.tunnel.register(local)
	tun.write = func(m *stream.Message) error {
		err := local.ProxyTunnelMessageToApiserver(stream.NewMessage(m.ConnectID, stream.MessageTypeData, []byte("once")))
		local.Close()
		return err
	}
	w = httptest.NewRecorder()
	s.container.ServeHTTP(w, readRequest(logPath))
	require.Equal(t, "once", w.Body.String())
	require.Equal(t, 1, calls)
	req := readRequest(metricsPath)
	req.Header.Del("X-Forwarded-Uri")
	s.container.ServeHTTP(httptest.NewRecorder(), req)
	require.Equal(t, 1, calls)
	s.tunnel.tunnelPort = testTunnelPort + 1
	s.container.ServeHTTP(httptest.NewRecorder(), readRequest(logPath))
	require.Equal(t, 1, calls)
}

func TestInvalidPeerRecords(t *testing.T) {
	s := testReplica(testTunnelPort)
	ctx := context.Background()
	cms := s.tunnel.kubeClient.ConfigMaps(constants.SystemNamespace)
	cm, err := cms.Get(ctx, modules.TunnelPort, metav1.GetOptions{})
	require.NoError(t, err)
	for _, record := range []string{
		"bad json",
		`{"ipTunnelPort":{"192.0.2.10":10351,"192.0.2.11":10351}}`,
		`{"ipTunnelPort":{"127.0.0.1":10351}}`,
		`{"ipTunnelPort":{"not-an-ip":10351}}`,
	} {
		cm.Annotations[modules.TunnelPortRecordAnnotationKey] = record
		cm, err = cms.Update(ctx, cm, metav1.UpdateOptions{})
		require.NoError(t, err)
		require.Empty(t, s.peerAddress(ctx, testNodeName))
	}
}

// 使用真实的云边 WebSocket，测试时只将 Edged 地址改为本地随机端口。
type testEdgedTunnel struct {
	stream.SafeWriteTunneler
	host string
}

func (t testEdgedTunnel) NextReader() (int, io.Reader, error) {
	kind, r, err := t.SafeWriteTunneler.NextReader()
	if err != nil {
		return kind, r, err
	}
	m, err := stream.ReadMessageFromTunnel(r)
	if err != nil {
		return kind, nil, err
	}
	if m.MessageType == stream.MessageTypeLogsConnect || m.MessageType == stream.MessageTypeMetricConnect {
		m.Data = bytes.Replace(m.Data, []byte("127.0.0.1:10350"), []byte(t.host), 1)
	}
	return kind, bytes.NewReader(m.Bytes()), nil
}

func TestHTTPStatusAcrossTunnel(t *testing.T) {
	canceled := make(chan struct{})
	long := strings.Repeat("a", 70*1024)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("test") {
		case "missing":
			http.Error(w, "missing", 404)
		case "truncated":
			w.Header().Set("Content-Length", "10")
			w.WriteHeader(200)
		case "empty":
			w.WriteHeader(503)
		case "long":
			_, _ = io.WriteString(w, long)
		case "quiet":
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			close(canceled)
		}
	}))
	defer backend.Close()
	s := testReplica(testTunnelPort + 1)
	s.tunnel.installDefaultHandler()
	tunnelServer := httptest.NewServer(s.tunnel.container)
	defer tunnelServer.Close()
	h := http.Header{}
	h.Set(stream.SessionKeyHostNameOverride, testNodeName)
	h.Set(stream.SessionKeyHTTPStatus, "1")
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(tunnelServer.URL, "http")+"/v1/kubeedge/connect", h)
	require.NoError(t, err)
	edge := edgestream.NewTunnelSession(c)
	edge.Tunnel = testEdgedTunnel{edge.Tunnel, backend.Listener.Addr().String()}
	done := make(chan struct{})
	go func() { defer close(done); _ = edge.Serve() }()
	defer func() { edge.Close(); <-done }()
	require.Eventually(t, func() bool { _, ok := s.tunnel.getSession(testNodeName); return ok }, time.Second, time.Millisecond)
	peer := testReplica(testTunnelPort)
	owner := httptest.NewServer(s.container)
	defer owner.Close()
	peer.peerTransport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		r.URL.Scheme = "http"
		r.URL.Host = owner.Listener.Addr().String()
		return http.DefaultTransport.RoundTrip(r)
	})
	for _, source := range []*StreamServer{s, peer} {
		for _, tc := range []struct {
			path string
			code int
			body string
		}{
			{logPath + "&test=missing&follow=true", 404, "missing\n"},
			{metricsPath + "&test=empty", 503, ""},
			{metricsPath + "&test=truncated", 502, ""},
			{metricsPath + "&test=long", 200, long},
			{logPath, 200, ""},
		} {
			w := httptest.NewRecorder()
			source.container.ServeHTTP(w, readRequest(tc.path))
			require.Equal(t, tc.code, w.Code)
			require.Equal(t, tc.body, w.Body.String())
		}
	}
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Get(owner.URL + logPath + "&test=quiet&follow=true")
	require.NoError(t, err)
	require.Equal(t, 200, resp.StatusCode)
	resp.Body.Close()
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("follow not canceled")
	}
	backend.Close()
	w := httptest.NewRecorder()
	peer.container.ServeHTTP(w, readRequest(logPath))
	require.Equal(t, 502, w.Code)
}

func TestHTTPStatusRequired(t *testing.T) {
	for _, data := range []string{"", "101", "invalid", "600"} {
		s := testReplica(testTunnelPort)
		tun := &callbackTunnel{}
		session := testSession(testNodeName, "192.0.2.40", tun)
		session.httpStatus = true
		s.tunnel.register(session)
		tun.write = func(m *stream.Message) error {
			if data != "" {
				require.Error(t, session.ProxyTunnelMessageToApiserver(stream.NewMessage(m.ConnectID, stream.MessageTypeHTTPStatus, []byte(data))))
			}
			require.Error(t, session.ProxyTunnelMessageToApiserver(stream.NewMessage(m.ConnectID, stream.MessageTypeData, []byte("invalid"))))
			return session.ProxyTunnelMessageToApiserver(stream.NewMessage(m.ConnectID, stream.MessageTypeRemoveConnect, nil))
		}
		w := httptest.NewRecorder()
		s.container.ServeHTTP(w, readRequest(logPath+"&follow=true"))
		require.Equal(t, 502, w.Code)
	}
}

func TestTunnelLostAfterOKBeforeBody(t *testing.T) {
	s := testReplica(testTunnelPort)
	tun := &callbackTunnel{}
	session := testSession(testNodeName, "192.0.2.40", tun)
	session.httpStatus = true
	s.tunnel.register(session)
	tun.write = func(m *stream.Message) error {
		require.NoError(t, session.ProxyTunnelMessageToApiserver(stream.NewMessage(m.ConnectID, stream.MessageTypeHTTPStatus, []byte("200"))))
		session.Close()
		return nil
	}
	w := httptest.NewRecorder()
	s.container.ServeHTTP(w, readRequest(logPath))
	require.Equal(t, 503, w.Code)
}
