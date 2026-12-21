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

package stream

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type forwardTransport func(*http.Request) (*http.Response, error)

func (f forwardTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type forwardFrames struct {
	SafeWriteTunneler
	frames chan *Message
}

func (f forwardFrames) WriteMessage(m *Message) error {
	f.frames <- NewMessage(m.ConnectID, m.MessageType, append([]byte(nil), m.Data...))
	return nil
}

func TestPortForwardEdged(t *testing.T) {
	for _, protocol := range []string{"websocket", "SPDY/3.1"} {
		t.Run(protocol, func(t *testing.T) {
			e := &EdgedPortForwardConnection{MessID: 22, Method: "POST", Path: "/portForward/default/test-pod", RawQuery: "port=80", Header: http.Header{"Upgrade": {protocol}, "Connection": {"Upgrade"}, "Authorization": {"not-forwarded"}}, Stop: make(chan struct{}), ReadChan: make(chan *Message, 1)}
			client, server := net.Pipe()
			defer server.Close()
			require.NoError(t, server.SetDeadline(time.Now().Add(3*time.Second)))
			frames := forwardFrames{frames: make(chan *Message, 4)}
			transport := forwardTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.String() != "http://127.0.0.1:10350/portForward/default/test-pod?port=80" || r.Header.Get("Authorization") != "" {
					t.Error("invalid edge request")
				}
				return &http.Response{StatusCode: 101, Header: r.Header, Body: client}, nil
			})
			done := make(chan error, 1)
			go func() { done <- e.serve(frames, transport) }()
			receive := func() *Message {
				select {
				case m := <-frames.frames:
					require.Equal(t, e.MessID, m.ConnectID)
					return m
				case <-time.After(3 * time.Second):
					t.Fatal("missing frame")
					return nil
				}
			}
			var reply PortForwardReply
			require.NoError(t, json.Unmarshal(receive().Data, &reply))
			require.Equal(t, 101, reply.Status)
			require.Equal(t, protocol, reply.Header.Get("Upgrade"))
			payload := []byte{0, 1, 2, 255, 0, 12}
			e.ReadChan <- NewMessage(22, MessageTypeData, payload)
			buf := make([]byte, len(payload))
			_, err := io.ReadFull(server, buf)
			require.NoError(t, err)
			require.Equal(t, payload, buf)
			_, err = server.Write(payload)
			require.NoError(t, err)
			require.Equal(t, payload, receive().Data)
			close(e.Stop)
			require.Equal(t, MessageTypeRemoveConnect, receive().MessageType)
			require.NoError(t, <-done)
		})
	}
}

func TestPortForwardRejectsInvalidRoutes(t *testing.T) {
	c := EdgedPortForwardConnection{Method: "GET", Header: http.Header{"Upgrade": {"websocket"}, "Connection": {"Upgrade"}}}
	for _, path := range []string{"/exec/default/pod/c", "/portForward/../other", "/portForward/ns/pod/x/y", "//other.host/portForward/ns/pod"} {
		c.Path = path
		require.False(t, c.Valid())
	}
	c.Path = "/portForward/ns/pod/123-abc"
	require.True(t, c.Valid())
	c.Header.Set("Upgrade", "unrelated")
	require.False(t, c.Valid())
}
