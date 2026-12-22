package wsclient

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/pkg/viaduct/pkg/api"
	"github.com/kubeedge/kubeedge/pkg/viaduct/pkg/client"
)

// Exercise the real Viaduct reader and FIFO. The peer still accepts application
// writes, but can silently stop returning pongs without closing its socket.
func TestControlHeartbeat(t *testing.T) {
	for _, mode := range []string{"silent", "stale", "close", "healthy"} {
		t.Run(mode, func(t *testing.T) {
			var pings atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				upgrader := websocket.Upgrader{}
				ws, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer ws.Close()
				ws.SetPingHandler(func(s string) error {
					pings.Add(1)
					switch mode {
					case "silent":
						return nil
					case "stale":
						s = "1"
					case "close":
						return ws.Close()
					}
					return ws.WriteControl(websocket.PongMessage, []byte(s), time.Now().Add(time.Second))
				})
				for {
					if _, _, err := ws.ReadMessage(); err != nil {
						return
					}
				}
			}))
			defer server.Close()
			wsc := NewWebSocketClient(&WebSocketConfig{ReadDeadline: 200 * time.Millisecond, WriteDeadline: time.Second})
			opts := client.Options{Type: api.ProtocolTypeWS, Addr: "ws" + strings.TrimPrefix(server.URL, "http"), ConnUse: api.UseTypeMessage}
			require.NoError(t, wsc.connect(opts, api.WSClientOption{Header: make(http.Header)}, 20*time.Millisecond))
			defer wsc.UnInit()
			read := make(chan error, 1)
			go func() {
				_, err := wsc.Receive()
				read <- err
			}()
			require.NoError(t, wsc.Send(*model.NewMessage("")))
			if mode == "healthy" {
				require.Eventually(t, func() bool { return pings.Load() >= 12 }, time.Second, 5*time.Millisecond)
				require.NoError(t, wsc.Send(*model.NewMessage("")))
				select {
				case <-read:
					t.Fatal("healthy idle connection was closed")
				default:
				}
				return
			}
			select {
			case err := <-read:
				require.Error(t, err)
			case <-time.After(2 * time.Second):
				t.Fatal("blocked Receive was not unblocked")
			}
			want := int32(1)
			if mode == "stale" {
				want = 2
			}
			require.Equal(t, want, pings.Load())
		})
	}
}
