package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/httpstream/spdy"
	clientspdy "k8s.io/client-go/transport/spdy"
)

func (g *gateway) nativeProbe() bool { return g.isolated || g.shared }

const isolatedHost = "cloudcore-stream-pre.edge-stream-pre.svc"

// A client may close the entire kubectl session as soon as it receives its
// response, before the runtime has closed the error stream. Record transport
// shutdown and delivered bytes separately. Neither proves application success.
type forwardStream struct {
	io.ReadWriteCloser
	sent atomic.Int64
}

func (s *forwardStream) Write(p []byte) (int, error) {
	n, err := s.ReadWriteCloser.Write(p)
	s.sent.Add(int64(n))
	return n, err
}

func forwardOutcome(err, cause error) string {
	switch {
	case err == nil:
		return "completed"
	case errors.Is(cause, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(cause, context.Canceled):
		return "client-closed"
	default:
		return "failed"
	}
}

// Terminate only the multiplexing layer so each client stream is authorized
// and checked against the canary's single allowed port. Rebuild both SPDY
// streams against the real CloudStream/Edged port-forward endpoint. Never
// execute a container command or dial a Pod IP here.
func (g *gateway) forwardNative(ctx context.Context, addr string, client io.ReadWriteCloser) error {
	u := url.URL{Scheme: "https", Host: addr, Path: "/portForward/" + namespace + "/" + g.pod + "/" + g.uid}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), nil)
	if err != nil {
		return err
	}
	rt, err := spdy.NewRoundTripperWithConfig(spdy.RoundTripperConfig{UpgradeTransport: g.transport, PingPeriod: 5 * time.Second})
	if err != nil {
		return err
	}
	httpClient := &http.Client{Transport: rt, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	conn, proto, err := clientspdy.Negotiate(rt, httpClient, r, "portforward.k8s.io")
	if err != nil {
		return err
	}
	defer conn.Close()
	if proto != "portforward.k8s.io" {
		return errors.New("wrong port-forward protocol")
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	h := make(http.Header)
	h.Set(core.PortHeader, "8080")
	h.Set(core.PortForwardRequestIDHeader, "0")
	h.Set(core.StreamType, core.StreamTypeError)
	es, err := conn.CreateStream(h)
	if err != nil {
		return err
	}
	_ = es.Close()
	failures := make(chan error, 1)
	go func() {
		data, err := io.ReadAll(io.LimitReader(es, 4096))
		if len(data) != 0 {
			err = errors.New("runtime refused port-forward")
		}
		failures <- err
	}()
	h = h.Clone()
	h.Set(core.StreamType, core.StreamTypeData)
	ds, err := conn.CreateStream(h)
	if err != nil {
		return err
	}
	defer ds.Reset()
	incoming := make(chan error, 1)
	outgoing := make(chan error, 1)
	go func() { _, err := io.Copy(ds, client); _ = ds.Close(); outgoing <- err }()
	go func() { _, err := io.Copy(client, ds); incoming <- err }()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-outgoing:
			if err != nil {
				return err
			}
		case err := <-failures:
			if err != nil {
				return err
			}
			failures = nil
		case err := <-incoming:
			if err != nil || failures == nil {
				return err
			}
			select {
			case err := <-failures:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}
