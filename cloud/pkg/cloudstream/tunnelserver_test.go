/*
Copyright 2025 The KubeEdge Authors.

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
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/emicklei/go-restful"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	v1 "k8s.io/client-go/kubernetes/typed/core/v1"

	hubconfig "github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/config"
	streamconfig "github.com/kubeedge/kubeedge/cloud/pkg/cloudstream/config"
	"github.com/kubeedge/kubeedge/pkg/stream"
)

const (
	testNodeName   = "test-node"
	testTunnelPort = 10350
)

func setupTest(_ *testing.T) (*TunnelServer, *fake.Clientset) {
	fakeClient := fake.NewSimpleClientset()
	ts := newTunnelServerWithClient(testTunnelPort, fakeClient.CoreV1(), time.Millisecond*10, time.Millisecond*100)
	return ts, fakeClient
}

func TestInstallDefaultHandler(t *testing.T) {
	ts := newTunnelServer(testTunnelPort)
	ts.installDefaultHandler()

	foundHandler := false
	for _, ws := range ts.container.RegisteredWebServices() {
		if ws.RootPath() == "/v1/kubeedge/connect" {
			foundHandler = true
			break
		}
	}

	assert.True(t, foundHandler, "Default handler should be registered")
}

func testSession(node, ip string, tunnel stream.SafeWriteTunneler) *Session {
	return &Session{
		sessionID: node, internalIP: ip, tunnel: tunnel,
		apiConnlock: &sync.RWMutex{}, apiServerConn: make(map[uint64]APIServerConnection),
	}
}

func TestSessionManagement(t *testing.T) {
	ts, _ := setupTest(t)
	check := func(key string, want *Session) {
		t.Helper()
		got, ok := ts.getSession(key)
		assert.Equal(t, want != nil, ok, key)
		assert.Same(t, want, got, key)
	}

	const ip1, ip2 = "192.0.2.1", "192.0.2.2"
	first := testSession("node-a", ip1, newMockTunnel())
	ts.register(first)
	check("node-a", first)
	check(ip1, first)
	check("non-existent", nil)

	// 同名重连改 IP，旧连接的延迟清理不能误删新连接。
	second := testSession("node-a", ip2, newMockTunnel())
	ts.register(second)
	assert.True(t, first.tunnelClosed.Load())
	ts.unregister(first)
	check(ip1, nil)
	check(ip2, second)
	check("node-a", second)
	third := testSession("node-a", ip2, newMockTunnel())
	ts.register(third)
	ts.unregister(second)
	check(ip2, third)

	// 两地设备可能同 IP。此时只能通过节点名区分，不能串读。
	other := testSession("node-b", ip2, newMockTunnel())
	ts.register(other)
	check(ip2, nil)
	check("node-a", third)
	check("node-b", other)
	other.Close()
	check(ip2, third)
	third.Close()
	third.Close()
	check(ip2, nil)
	check("node-a", nil)
	assert.Empty(t, ts.sessions)
	assert.Empty(t, ts.byIP)
}

func TestConcurrentSessionReplacement(t *testing.T) {
	ts, _ := setupTest(t)
	for i := 0; i < 100; i++ {
		s := testSession("node", "192.0.2.1", newMockTunnel())
		ts.register(s)
		replacement := testSession("node", s.internalIP, newMockTunnel())
		done := make(chan struct{})
		go func() {
			s.Close()
			close(done)
		}()
		ts.register(replacement)
		<-done
		got, _ := ts.getSession("node")
		assert.Same(t, replacement, got)
		got, _ = ts.getSession(s.internalIP)
		assert.Same(t, replacement, got)
	}
}

func TestUpdateNodeKubeletEndpoint(t *testing.T) {
	t.Run("Success", func(t *testing.T) {
		fakeClient := fake.NewSimpleClientset(
			&corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: testNodeName},
				Status: corev1.NodeStatus{
					DaemonEndpoints: corev1.NodeDaemonEndpoints{
						KubeletEndpoint: corev1.DaemonEndpoint{Port: 0},
					},
				},
			},
		)

		tunnelPort := testTunnelPort
		ts := newTunnelServerWithClient(tunnelPort, fakeClient.CoreV1(), time.Millisecond*10, time.Millisecond*300)

		err := ts.updateNodeKubeletEndpoint(context.Background(), testNodeName)
		assert.NoError(t, err)

		node, err := fakeClient.CoreV1().Nodes().Get(context.Background(), testNodeName, metav1.GetOptions{})
		assert.NoError(t, err)
		assert.Equal(t, int32(tunnelPort), node.Status.DaemonEndpoints.KubeletEndpoint.Port)
	})
	t.Run("NilKubeClient", func(t *testing.T) {
		ts := newTunnelServerWithClient(testTunnelPort, nil, time.Millisecond*10, time.Millisecond*100)

		err := ts.updateNodeKubeletEndpoint(context.Background(), testNodeName)

		assert.Error(t, err)
		assert.Contains(t, err.Error(), "kubeclient is nil")
	})

	t.Run("FailureNoNode", func(t *testing.T) {
		fakeClient := fake.NewSimpleClientset()

		tunnelPort := testTunnelPort
		ts := newTunnelServerWithClient(tunnelPort, fakeClient.CoreV1(), time.Millisecond*10, time.Millisecond*100)

		err := ts.updateNodeKubeletEndpoint(context.Background(), "non-existent-node")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "failed to Update KubeletEndpoint Port")
	})

	t.Run("UpdateFailure", func(t *testing.T) {
		nodeName := "test-node-immutable"
		fakeClient := fake.NewSimpleClientset()

		customClient := &fakeCoreV1{
			CoreV1Interface: fakeClient.CoreV1(),
			nodeName:        nodeName,
		}

		tunnelPort := testTunnelPort
		ts := newTunnelServerWithClient(tunnelPort, customClient, time.Millisecond*10, time.Millisecond*100)

		err := ts.updateNodeKubeletEndpoint(context.Background(), nodeName)
		assert.Error(t, err, "updateNodeKubeletEndpoint should return an error when update fails")
		assert.Contains(t, err.Error(), "failed to Update KubeletEndpoint Port", "Error message should indicate failure to update")
	})
}

type fakeCoreV1 struct {
	v1.CoreV1Interface
	nodeName string
}

func (f *fakeCoreV1) Nodes() v1.NodeInterface {
	return &fakeNodeInterface{
		f.CoreV1Interface.Nodes(),
		f.nodeName,
	}
}

type fakeNodeInterface struct {
	v1.NodeInterface
	nodeName string
}

func (f *fakeNodeInterface) Get(_ context.Context, name string, _ metav1.GetOptions) (*corev1.Node, error) {
	if name == f.nodeName {
		return &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: f.nodeName,
			},
			Status: corev1.NodeStatus{
				DaemonEndpoints: corev1.NodeDaemonEndpoints{
					KubeletEndpoint: corev1.DaemonEndpoint{
						Port: 0,
					},
				},
			},
		}, nil
	}
	return nil, errors.New("node not found")
}

func (f *fakeNodeInterface) UpdateStatus(_ context.Context, _ *corev1.Node, _ metav1.UpdateOptions) (*corev1.Node, error) {
	return nil, errors.New("simulated update failure")
}

func TestConnect(t *testing.T) {
	// Test cases
	testCases := []struct {
		name               string
		setupRequest       func(*http.Request)
		setupClient        func() *fake.Clientset
		expectedStatusCode int
		nodeName           string
	}{
		{
			name: "WithInternalIP",
			setupRequest: func(req *http.Request) {
				req.Header.Set(stream.SessionKeyHostNameOverride, testNodeName)
				req.Header.Set(stream.SessionKeyInternalIP, "192.168.1.2")
			},
			setupClient: func() *fake.Clientset {
				return fake.NewSimpleClientset(&corev1.Node{
					ObjectMeta: metav1.ObjectMeta{
						Name: testNodeName,
					},
				})
			},
			nodeName:           testNodeName,
			expectedStatusCode: http.StatusOK,
		},
		{
			name: "WithoutInternalIP",
			setupRequest: func(req *http.Request) {
				req.Header.Set(stream.SessionKeyHostNameOverride, testNodeName)
				req.RemoteAddr = "192.168.1.3:12345"
			},
			setupClient: func() *fake.Clientset {
				return fake.NewSimpleClientset(&corev1.Node{
					ObjectMeta: metav1.ObjectMeta{
						Name: testNodeName,
					},
				})
			},
			nodeName:           testNodeName,
			expectedStatusCode: http.StatusOK,
		},
		{
			name: "NodeUpdateError",
			setupRequest: func(req *http.Request) {
				req.Header.Set(stream.SessionKeyHostNameOverride, "non-existent-node")
				req.Header.Set(stream.SessionKeyInternalIP, "192.168.1.4")
			},
			setupClient: func() *fake.Clientset {
				return fake.NewSimpleClientset()
			},
			nodeName:           "non-existent-node",
			expectedStatusCode: http.StatusOK,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			fakeClient := tc.setupClient()
			ts := newTunnelServerWithClient(testTunnelPort, fakeClient.CoreV1(), time.Millisecond*10, time.Millisecond*100)

			req := httptest.NewRequest("GET", "/v1/kubeedge/connect", nil)
			tc.setupRequest(req)
			resp := httptest.NewRecorder()

			restReq := restful.NewRequest(req)
			restResp := restful.NewResponse(resp)

			origUpgrader := ts.upgrader
			ts.upgrader = websocket.Upgrader{
				HandshakeTimeout: time.Second * 2,
				ReadBufferSize:   1024,
				CheckOrigin:      func(r *http.Request) bool { return true },
				Error: func(w http.ResponseWriter, r *http.Request, status int, reason error) {
					w.WriteHeader(status)
					_, _ = w.Write([]byte(reason.Error()))
				},
			}

			defer func() {
				ts.upgrader = origUpgrader
			}()

			ts.connect(restReq, restResp)

			// In our test cases, WebSocket upgrade should always fail since we're not setting up
			// a proper WebSocket connection
			assert.True(t, resp.Code != http.StatusOK, "connect should fail when WebSocket upgrade fails")
		})
	}
}

func TestTLSSetup(t *testing.T) {
	fakeCert := []byte("fake-certificate-data")
	fakeKey := []byte("fake-key-data")

	// Save original configs
	origHubCa := hubconfig.Config.Ca
	origHubCert := hubconfig.Config.Cert
	origHubKey := hubconfig.Config.Key
	origStreamCa := streamconfig.Config.Ca
	origStreamCert := streamconfig.Config.Cert
	origStreamKey := streamconfig.Config.Key
	origStreamPort := streamconfig.Config.TunnelPort

	defer func() {
		// Restore original configs
		hubconfig.Config.Ca = origHubCa
		hubconfig.Config.Cert = origHubCert
		hubconfig.Config.Key = origHubKey
		streamconfig.Config.Ca = origStreamCa
		streamconfig.Config.Cert = origStreamCert
		streamconfig.Config.Key = origStreamKey
		streamconfig.Config.TunnelPort = origStreamPort
	}()

	testCases := []struct {
		name        string
		setupConfig func()
	}{
		{
			name: "WithHubConfig",
			setupConfig: func() {
				hubconfig.Config.Ca = fakeCert
				hubconfig.Config.Cert = fakeCert
				hubconfig.Config.Key = fakeKey

				streamconfig.Config.Ca = nil
				streamconfig.Config.Cert = nil
				streamconfig.Config.Key = nil
			},
		},
		{
			name: "WithStreamConfig",
			setupConfig: func() {
				hubconfig.Config.Ca = nil
				hubconfig.Config.Cert = nil
				hubconfig.Config.Key = nil

				streamconfig.Config.Ca = fakeCert
				streamconfig.Config.Cert = fakeCert
				streamconfig.Config.Key = fakeKey
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tc.setupConfig()
			streamconfig.Config.TunnelPort = testTunnelPort

			ts, _ := setupTest(t)
			assert.NotNil(t, ts.container, "Container should be initialized")
		})
	}
}
