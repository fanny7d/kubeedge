package wsclient

import (
	"context"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"k8s.io/klog/v2"
)

// CloudHub consumes the application keepalive without replying. Use a separate
// WebSocket control frame to prove both directions work, even on an idle node.
// WriteControl and Close are safe while Viaduct is reading or writing data.
func watchPongs(ws *websocket.Conn, interval, timeout time.Duration) context.CancelFunc {
	ctx, cancel := context.WithCancel(context.Background())
	var pending atomic.Uint64
	pongs := make(chan struct{}, 1)
	ws.SetPongHandler(func(payload string) error {
		seq, err := strconv.ParseUint(payload, 10, 64)
		if err == nil && seq != 0 && pending.CompareAndSwap(seq, 0) {
			pongs <- struct{}{}
		}
		return nil
	})
	go func() {
		for seq := uint64(1); ; seq++ {
			select {
			case <-ctx.Done():
				return
			case <-time.After(interval):
			}

			payload := strconv.FormatUint(seq, 10)
			pending.Store(seq)
			deadline := time.Now().Add(timeout)
			if err := ws.WriteControl(websocket.PingMessage, []byte(payload), deadline); err != nil {
				klog.Errorf("EdgeHub WebSocket ping failed: %v", err)
				_ = ws.Close()
				return
			}
			timer := time.NewTimer(time.Until(deadline))
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
				klog.Warningf("EdgeHub WebSocket pong timeout after %s, closing %s", timeout, ws.RemoteAddr())
				_ = ws.Close()
				return
			case <-pongs:
				timer.Stop()
			}
		}
	}()
	return cancel
}
