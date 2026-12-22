package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/kubelet/pkg/cri/streaming/portforward"
)

type testRuntime struct{ reject bool }

func (rt testRuntime) PortForward(_ context.Context, pod string, uid types.UID, port int32, stream io.ReadWriteCloser) error {
	if rt.reject || pod != "stream-probe" || uid != "bound-uid" || port != 8080 {
		return errors.New("runtime denied")
	}
	data, err := io.ReadAll(stream)
	if err != nil || string(data) != "ping" {
		return errors.New("wrong data")
	}
	_, err = io.WriteString(stream, "pong")
	return err
}

type probeStream struct {
	io.Reader
	io.Writer
}

func (*probeStream) Close() error { return nil }

func TestNativePortForward(t *testing.T) {
	for _, reject := range []bool{false, true} {
		t.Run(map[bool]string{true: "error stream", false: "data stream"}[reject], func(t *testing.T) {
			// Use the real SPDY server and stream pairing, without an exec path.
			s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.URL.RequestURI() != "/portForward/edge-stream-pre/stream-probe/bound-uid" || r.Header.Get("Upgrade") != "SPDY/3.1" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(400)
					return
				}
				portforward.ServePortForward(w, r, testRuntime{reject}, "stream-probe", "bound-uid", nil, 5*time.Second, time.Second, portforward.SupportedProtocols)
			}))
			defer s.Close()
			g := gateway{isolated: true, pod: "stream-probe", uid: "bound-uid", transport: s.Client().Transport.(*http.Transport)}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var reply bytes.Buffer
			stream := &forwardStream{ReadWriteCloser: &probeStream{strings.NewReader("ping"), &reply}}
			err := g.forwardNative(ctx, strings.TrimPrefix(s.URL, "https://"), stream)
			if reject {
				if err == nil || err.Error() != "runtime refused port-forward" {
					t.Fatalf("runtime failure lost: %v", err)
				}
			} else if err != nil || reply.String() != "pong" || stream.sent.Load() != 4 {
				t.Fatalf("response %q bytes=%d error=%v", reply.String(), stream.sent.Load(), err)
			}
		})
	}
}

func TestNativeLogBinding(t *testing.T) {
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/containerLogs/edge-stream-pre/stream-probe/probe" ||
			r.Header.Get("X-KubeEdge-Pod-Uid") != "bound-uid" || len(r.Header.Values("X-KubeEdge-Pod-Uid")) != 1 ||
			r.Header.Get("Authorization") != "" || r.Header.Get("X-Remote-User") != "" {
			t.Error("invalid upstream request")
		}
		w.WriteHeader(http.StatusConflict)
	}))
	defer s.Close()
	g := gateway{isolated: true, uid: "bound-uid", transport: s.Client().Transport.(*http.Transport)}
	req := httptest.NewRequest("GET", "https://gateway/log", nil)
	req.Header.Set("X-KubeEdge-Pod-Uid", "user-controlled")
	req.Header.Set("Authorization", "must not forward")
	req.Header.Set("X-Remote-User", "alice")
	target := httptest.NewRequest("GET", s.URL+"/containerLogs/edge-stream-pre/stream-probe/probe", nil)
	w := httptest.NewRecorder()
	if status := g.logs(w, req, *target.URL); status != 409 || w.Body.Len() != 0 {
		t.Fatalf("lost upstream conflict: %d", status)
	}
}

func TestForwardOutcome(t *testing.T) {
	for _, tc := range []struct {
		err, cause error
		want       string
	}{
		{nil, nil, "completed"},
		{io.ErrClosedPipe, nil, "failed"},
		{io.ErrClosedPipe, context.Canceled, "client-closed"},
		{context.DeadlineExceeded, context.DeadlineExceeded, "timeout"},
	} {
		if got := forwardOutcome(tc.err, tc.cause); got != tc.want {
			t.Errorf("got %s want %s", got, tc.want)
		}
	}
}

func TestSharedProbeUsesNativeChecks(t *testing.T) {
	g := &gateway{shared: true, forward: true, pod: "stream-probe", uid: "bound-uid"}
	if !g.nativeProbe() || g.isolated || g.relay {
		t.Fatal("unexpected shared probe mode")
	}
	relay := probeRelay{g: g, ctx: context.Background()}
	if relay.PortForward(relay.ctx, g.pod, "bound-uid", 8081, nil) == nil || relay.PortForward(relay.ctx, g.pod, "another", 8080, nil) == nil {
		t.Fatal("unbound TCP stream permitted")
	}
}
