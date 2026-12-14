/*
Copyright 2024 The KubeEdge Authors.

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
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type MockStreamTunneler struct {
	Messages    []*Message
	WriteErr    error
	ControlData []byte
	ControlType int
	ControlErr  error
	ReaderType  int
	ReaderData  []byte
	ReaderErr   error
	CloseErr    error
	Closed      bool
}

func (m *MockStreamTunneler) WriteMessage(msg *Message) error {
	if m.WriteErr != nil {
		return m.WriteErr
	}
	m.Messages = append(m.Messages, NewMessage(msg.ConnectID, msg.MessageType, append([]byte(nil), msg.Data...)))
	return nil
}

func (m *MockStreamTunneler) WriteControl(messageType int, data []byte, deadline time.Time) error {
	m.ControlType = messageType
	m.ControlData = data
	return m.ControlErr
}

func (m *MockStreamTunneler) NextReader() (messageType int, r io.Reader, err error) {
	if m.ReaderErr != nil {
		return 0, nil, m.ReaderErr
	}
	return m.ReaderType, strings.NewReader(string(m.ReaderData)), nil
}

func (m *MockStreamTunneler) Close() error {
	m.Closed = true
	return m.CloseErr
}

func TestMetricsConnection_CreateConnectMessage(t *testing.T) {
	assert := assert.New(t)
	edgedMetricsConn := &EdgedMetricsConnection{
		MessID: 1,
	}

	msg, err := edgedMetricsConn.CreateConnectMessage()
	assert.NoError(err)

	expectedData, err := json.Marshal(edgedMetricsConn)
	assert.NoError(err)
	expectedMessage := NewMessage(edgedMetricsConn.MessID, MessageTypeMetricConnect, expectedData)

	assert.Equal(expectedMessage, msg)
}

func TestMetricsConnection_GetMessageID(t *testing.T) {
	assert := assert.New(t)

	edgedMetricsConn := &EdgedMetricsConnection{
		MessID: uint64(100),
	}

	messID := edgedMetricsConn.GetMessageID()
	stdResult := uint64(100)

	assert.Equal(messID, stdResult)
}

func TestMetricsConnection_String(t *testing.T) {
	assert := assert.New(t)

	edgedMetricsConn := &EdgedMetricsConnection{
		MessID: uint64(100),
	}

	stdResult := "EDGE_METRICS_CONNECTOR Message MessageID 100"
	result := edgedMetricsConn.String()

	assert.Equal(result, stdResult)
}

func TestMetricsConnection_CacheTunnelMessage(t *testing.T) {
	assert := assert.New(t)
	edgedMetricsConn := &EdgedMetricsConnection{
		ReadChan: make(chan *Message, 1),
	}

	msg := &Message{ConnectID: 100, MessageType: MessageTypeData, Data: []byte("test data")}
	edgedMetricsConn.CacheTunnelMessage(msg)

	assert.Equal(msg, <-edgedMetricsConn.ReadChan)
}

func TestMetricsConnection_CloseReadChannel(t *testing.T) {
	assert := assert.New(t)
	edgedMetricsConn := &EdgedMetricsConnection{
		ReadChan: make(chan *Message),
	}

	go func() {
		time.Sleep(1 * time.Second)
		edgedMetricsConn.CloseReadChannel()
	}()

	_, ok := <-edgedMetricsConn.ReadChan
	assert.False(ok)
}

func TestMetricsConnection_CleanChannel(t *testing.T) {
	assert := assert.New(t)

	metricsConn := &EdgedMetricsConnection{
		Stop: make(chan struct{}, 2),
	}

	metricsConn.Stop <- struct{}{}
	metricsConn.Stop <- struct{}{}

	metricsConn.CleanChannel()

	assert.Equal(0, len(metricsConn.Stop))
}

func TestHTTPStream(t *testing.T) {
	long := strings.Repeat("a", 70*1024) + "\nlast"
	for _, tc := range []struct {
		name   string
		code   int
		body   string
		report bool
	}{
		{"empty", 503, "", true}, {"error", 404, "missing", true}, {"long", 200, long, true}, {"legacy", 200, "legacy", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "identity", r.Header.Get("Accept-Encoding"))
				w.WriteHeader(tc.code)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			u, err := url.Parse(server.URL)
			require.NoError(t, err)
			for _, conn := range []EdgedConnection{
				&EdgedMetricsConnection{MessID: 1, URL: *u, ReportStatus: tc.report},
				&EdgedLogsConnection{MessID: 1, URL: *u, ReportStatus: tc.report},
			} {
				tunnel := &MockStreamTunneler{}
				require.NoError(t, conn.Serve(tunnel))
				msgs := tunnel.Messages
				require.NotEmpty(t, msgs)
				require.Equal(t, MessageTypeRemoveConnect, msgs[len(msgs)-1].MessageType)
				msgs = msgs[:len(msgs)-1]
				if tc.report {
					require.Equal(t, MessageTypeHTTPStatus, msgs[0].MessageType)
					require.Equal(t, strconv.Itoa(tc.code), string(msgs[0].Data))
					msgs = msgs[1:]
				}
				var body strings.Builder
				for _, m := range msgs {
					require.Equal(t, MessageTypeData, m.MessageType)
					body.Write(m.Data)
				}
				require.Equal(t, tc.body, body.String())
				if tc.report {
					broken := &MockStreamTunneler{WriteErr: io.ErrClosedPipe}
					require.ErrorIs(t, conn.Serve(broken), io.ErrClosedPipe)
				}
			}
		})
	}
}

func TestHTTPStreamDialError(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	server.Close()
	tunnel := &MockStreamTunneler{}
	require.Error(t, serveHTTP(tunnel, 1, server.URL, nil, true, nil))
	require.Len(t, tunnel.Messages, 2)
	require.Equal(t, MessageTypeHTTPStatus, tunnel.Messages[0].MessageType)
	require.Equal(t, "502", string(tunnel.Messages[0].Data))
	require.Equal(t, MessageTypeRemoveConnect, tunnel.Messages[1].MessageType)
}

func TestHTTPStreamCancel(t *testing.T) {
	for _, flush := range []bool{false, true} {
		ready, done := make(chan struct{}), make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if flush {
				w.(http.Flusher).Flush()
			}
			close(ready)
			<-r.Context().Done()
			close(done)
		}))
		defer server.Close()
		inbox := make(chan *Message, 1)
		result := make(chan error, 1)
		go func() { result <- serveHTTP(&MockStreamTunneler{}, 1, server.URL, nil, true, inbox) }()
		<-ready
		if flush {
			close(inbox)
		} else {
			inbox <- NewMessage(1, MessageTypeRemoveConnect, nil)
		}
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("local request not canceled")
		}
		require.NoError(t, <-result)
	}
}
