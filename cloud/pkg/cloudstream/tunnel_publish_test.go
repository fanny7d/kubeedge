// Copyright 2026 The KubeEdge Authors.
// SPDX-License-Identifier: Apache-2.0

package cloudstream

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	v1 "k8s.io/client-go/kubernetes/typed/core/v1"
	clienttest "k8s.io/client-go/testing"

	"github.com/kubeedge/kubeedge/pkg/stream"
)

func TestEndpointConflict(t *testing.T) {
	for _, tc := range []string{"unrelated change", "replica moved", "node replaced"} {
		t.Run(tc, func(t *testing.T) {
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: testNodeName, UID: "original"}}
			cli := fake.NewSimpleClientset(node)
			attempts := 0
			cli.PrependReactor("update", "nodes", func(action clienttest.Action) (bool, runtime.Object, error) {
				attempts++
				require.Equal(t, "status", action.GetSubresource())
				if attempts > 1 {
					return false, nil, nil
				}
				changed := node.DeepCopy()
				changed.Status.NodeInfo.MachineID = "changed"
				switch tc {
				case "replica moved":
					changed.Status.DaemonEndpoints.KubeletEndpoint.Port = 10354
				case "node replaced":
					changed.UID = "another"
				}
				require.NoError(t, cli.Tracker().Update(corev1.SchemeGroupVersion.WithResource("nodes"), changed, ""))
				return true, nil, apierrors.NewConflict(corev1.Resource("nodes"), testNodeName, errors.New("concurrent status update"))
			})
			// The slow polling interval must never be needed for a 409.
			ts := newTunnelServerWithClient(10352, cli.CoreV1(), 20*time.Second, time.Second)
			err := ts.updateNodeKubeletEndpoint(context.Background(), testNodeName)
			current, getErr := cli.CoreV1().Nodes().Get(context.Background(), testNodeName, metav1.GetOptions{})
			require.NoError(t, getErr)
			require.Equal(t, "changed", current.Status.NodeInfo.MachineID)
			if tc == "unrelated change" {
				require.NoError(t, err)
				require.Equal(t, 2, attempts)
				require.Equal(t, int32(10352), current.Status.DaemonEndpoints.KubeletEndpoint.Port)
			} else {
				require.ErrorContains(t, err, "changed during registration")
				require.Equal(t, 1, attempts)
				require.NotEqual(t, int32(10352), current.Status.DaemonEndpoints.KubeletEndpoint.Port)
			}
		})
	}
}

type blockedPublication struct {
	v1.CoreV1Interface
	v1.NodeInterface
	entered, canceled chan struct{}
	calls             atomic.Int32
}

func (b *blockedPublication) Nodes() v1.NodeInterface { return b }
func (b *blockedPublication) UpdateStatus(ctx context.Context, _ *corev1.Node, _ metav1.UpdateOptions) (*corev1.Node, error) {
	if b.calls.Add(1) == 1 {
		close(b.entered)
	}
	<-ctx.Done()
	close(b.canceled)
	return nil, ctx.Err()
}

func TestHeartbeatAndDisconnectWhilePublishing(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: testNodeName}})
	block := &blockedPublication{CoreV1Interface: client.CoreV1(), NodeInterface: client.CoreV1().Nodes(), entered: make(chan struct{}), canceled: make(chan struct{})}
	ts := newTunnelServerWithClient(10352, block, 20*time.Second, 10*time.Second)
	ts.installDefaultHandler()
	srv := httptest.NewServer(ts.container)
	defer srv.Close()
	h := make(http.Header)
	h.Set(stream.SessionKeyHostNameOverride, testNodeName)
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/kubeedge/connect", h)
	require.NoError(t, err)
	defer c.Close()
	select {
	case <-block.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("no endpoint update")
	}
	_, ok := ts.getSession(testNodeName)
	require.False(t, ok, "unpublished tunnel used as a route")
	pong := make(chan string, 1)
	c.SetPongHandler(func(s string) error { pong <- s; return nil })
	go func() { _, _, _ = c.ReadMessage() }()
	require.NoError(t, c.WriteControl(websocket.PingMessage, []byte("live"), time.Now().Add(time.Second)))
	select {
	case msg := <-pong:
		require.Equal(t, "live", msg)
	case <-time.After(2 * time.Second):
		t.Fatal("Node API stalled tunnel heartbeat")
	}
	require.NoError(t, c.Close())
	select {
	case <-block.canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("client disconnect left endpoint update running")
	}
	require.Equal(t, int32(1), block.calls.Load())
	ts.Lock()
	defer ts.Unlock()
	require.Empty(t, ts.sessions)
}
