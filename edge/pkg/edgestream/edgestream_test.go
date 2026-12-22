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

package edgestream

import (
	"io"
	"sync"
	"testing"
	"time"

	"github.com/kubeedge/kubeedge/pkg/stream"
)

func TestEdgeStreamReconnectBackoff(t *testing.T) {
	backoff := newEdgeStreamReconnectBackoff(0)
	want := []time.Duration{
		time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		30 * time.Second,
		30 * time.Second,
	}
	for i, expected := range want {
		if got := backoff.Step(); got != expected {
			t.Fatalf("step %d: expected %s, got %s", i, expected, got)
		}
	}
}

func TestResetEdgeStreamReconnectBackoff(t *testing.T) {
	t.Run("short session retains accumulated delay", func(t *testing.T) {
		backoff := newEdgeStreamReconnectBackoff(0)
		_ = backoff.Step()
		_ = backoff.Step()
		if resetEdgeStreamReconnectBackoff(&backoff, edgeStreamStableSessionDuration-time.Second) {
			t.Fatal("short session unexpectedly reset reconnect backoff")
		}
		if got := backoff.Step(); got != 4*time.Second {
			t.Fatalf("expected accumulated 4s delay, got %s", got)
		}
	})

	t.Run("stable session resets to initial delay", func(t *testing.T) {
		backoff := newEdgeStreamReconnectBackoff(0)
		_ = backoff.Step()
		_ = backoff.Step()
		if !resetEdgeStreamReconnectBackoff(&backoff, edgeStreamStableSessionDuration) {
			t.Fatal("stable session did not reset reconnect backoff")
		}
		if got := backoff.Step(); got != edgeStreamInitialReconnectDelay {
			t.Fatalf("expected initial %s delay, got %s", edgeStreamInitialReconnectDelay, got)
		}
	})
}

func TestWaitForEdgeStreamReconnect(t *testing.T) {
	t.Run("stops before a long retry delay", func(t *testing.T) {
		stop := make(chan struct{})
		close(stop)
		result := make(chan bool, 1)
		go func() {
			result <- waitForEdgeStreamReconnect(stop, time.Hour)
		}()
		select {
		case allowed := <-result:
			if allowed {
				t.Fatal("closed stop channel allowed another reconnect")
			}
		case <-time.After(time.Second):
			t.Fatal("closed stop channel did not cancel retry delay")
		}
	})

	t.Run("allows retry after delay", func(t *testing.T) {
		stop := make(chan struct{})
		if !waitForEdgeStreamReconnect(stop, time.Millisecond) {
			t.Fatal("retry delay unexpectedly stopped")
		}
	})
}

func TestLocalConnectionConcurrentShutdown(t *testing.T) {
	for i := 0; i < 100; i++ {
		c := &localConnection{inbox: make(chan *stream.Message, 1), stop: make(chan struct{}, 2)}
		s := &TunnelSession{localCons: map[uint64]*localConnection{1: c}}
		var wg sync.WaitGroup
		wg.Add(3)
		go func() { defer wg.Done(); s.WriteToLocalConnection(stream.NewMessage(1, stream.MessageTypeData, nil)) }()
		go func() { defer wg.Done(); s.DeleteLocalConnection(1) }()
		go func() {
			defer wg.Done()
			s.WriteToLocalConnection(stream.NewMessage(1, stream.MessageTypeRemoveConnect, nil))
		}()
		wg.Wait()
		if len(s.localCons) != 0 || len(c.stop) != 1 {
			t.Fatal("connection not removed exactly once")
		}
	}
}

type pingFailureTunnel struct {
	stream.SafeWriteTunneler
	closed chan struct{}
}

func (p *pingFailureTunnel) WriteControl(int, []byte, time.Time) error { return io.ErrClosedPipe }
func (p *pingFailureTunnel) Close() error                              { close(p.closed); return nil }
func (p *pingFailureTunnel) NextReader() (int, io.Reader, error)       { <-p.closed; return 0, nil, io.EOF }

func TestPingFailureInterruptsReader(t *testing.T) {
	tunnel := &pingFailureTunnel{closed: make(chan struct{})}
	c := &localConnection{inbox: make(chan *stream.Message), stop: make(chan struct{}, 2)}
	s := &TunnelSession{Tunnel: tunnel, localCons: map[uint64]*localConnection{1: c}}
	done := make(chan error, 1)
	go func() { done <- s.Serve() }()
	select {
	case err := <-done:
		if err != io.EOF {
			t.Fatal(err)
		}
	case <-time.After(7 * time.Second):
		t.Fatal("reader stuck after ping failed")
	}
	if _, ok := <-c.inbox; ok {
		t.Fatal("inbox still open")
	}
}
