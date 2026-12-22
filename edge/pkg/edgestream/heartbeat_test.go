package edgestream

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

func TestTunnelHeartbeat(t *testing.T) {
	for _, mode := range []string{"healthy", "silent", "stale", "future", "missed"} {
		t.Run(mode, func(t *testing.T) {
			var probes atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				upgrader := websocket.Upgrader{}
				ws, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer ws.Close()
				ws.SetPingHandler(func(payload string) error {
					n := probes.Add(1)
					switch mode {
					case "silent":
						return nil
					case "stale":
						payload = "1"
					case "future":
						payload = "99999"
					case "missed":
						if n%2 == 0 {
							return nil
						}
					}
					return ws.WriteControl(websocket.PongMessage, []byte(payload), time.Now().Add(time.Second))
				})
				_, _, _ = ws.ReadMessage()
			}))
			defer server.Close()
			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
			require.NoError(t, err)
			const timeout = 320 * time.Millisecond
			session := newTunnelSession(conn, timeout, time.Second)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- session.serve(ctx) }()
			healthy := mode == "healthy" || mode == "missed"
			if healthy {
				require.Eventually(t, func() bool { return probes.Load() >= 9 }, 2*time.Second, 10*time.Millisecond)
				cancel()
			}
			select {
			case err := <-done:
				require.Error(t, err)
				if healthy {
					require.Greater(t, session.healthyFor, timeout)
				} else {
					var ne net.Error
					require.True(t, errors.As(err, &ne) && ne.Timeout(), "expected read timeout, got %v", err)
					require.Zero(t, session.healthyFor)
					require.GreaterOrEqual(t, probes.Load(), int32(2))
				}
			case <-time.After(time.Second):
				t.Fatal("reader remained blocked")
			}
		})
	}
}
