package main

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/apimachinery/pkg/util/httpstream/wsstream"
	"k8s.io/apimachinery/pkg/util/proxy"
	"k8s.io/apiserver/pkg/authentication/user"
	translator "k8s.io/apiserver/pkg/util/proxy"
)

func container(p *core.Pod, name string) string {
	if name == "" && len(p.Spec.Containers) == 1 {
		return p.Spec.Containers[0].Name
	}
	for _, c := range p.Spec.Containers {
		if name == c.Name {
			return name
		}
	}
	for _, c := range p.Spec.InitContainers {
		if name == c.Name {
			return name
		}
	}
	for _, c := range p.Spec.EphemeralContainers {
		if name == c.Name {
			return name
		}
	}
	return ""
}
func validLogs(q url.Values) bool {
	if q.Has("sinceSeconds") && q.Has("sinceTime") {
		return false
	}
	for k, vs := range q {
		if len(vs) != 1 {
			return false
		}
		switch k {
		case "follow", "previous", "timestamps":
			if vs[0] != "true" && vs[0] != "false" {
				return false
			}
		case "tailLines", "sinceSeconds", "limitBytes":
			n, err := strconv.ParseInt(vs[0], 10, 64)
			if err != nil || n < 0 || n == 0 && k != "tailLines" {
				return false
			}
		case "sinceTime":
			if _, err := time.Parse(time.RFC3339Nano, vs[0]); err != nil {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (g *gateway) logs(w http.ResponseWriter, r *http.Request, target url.URL) int {
	req, err := http.NewRequestWithContext(r.Context(), "GET", target.String(), nil)
	if err != nil {
		return 400
	}
	req.Header.Set("Accept-Encoding", "identity")
	if g.nativeProbe() {
		req.Header.Set("X-KubeEdge-Pod-Uid", g.uid)
	}
	resp, err := g.transport.RoundTrip(req)
	if err != nil {
		return 502
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		if resp.StatusCode >= 400 && resp.StatusCode <= 599 {
			return resp.StatusCode
		}
		return 502
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(200)
	rc := http.NewResponseController(w)
	_ = rc.Flush()
	b := make([]byte, 32*1024)
	for {
		n, err := resp.Body.Read(b)
		if n > 0 {
			_ = rc.SetWriteDeadline(time.Now().Add(20 * time.Second))
			if _, e := w.Write(b[:n]); e != nil || rc.Flush() != nil {
				return 0
			}
			_ = rc.SetWriteDeadline(time.Time{})
		}
		if err == io.EOF {
			return 0
		}
		if err != nil {
			panic(http.ErrAbortHandler)
		}
	}
}

type responder struct{}

func (responder) Error(w http.ResponseWriter, _ *http.Request, _ error) { reject(w, 502) }

func execQuery(q url.Values) (url.Values, translator.Options, bool) {
	var opts translator.Options
	out := url.Values{"command": q["command"]}
	for k, v := range q {
		if k == "command" {
			continue
		}
		if len(v) != 1 || (v[0] != "true" && v[0] != "false") {
			return nil, opts, false
		}
		enabled := v[0] == "true"
		key := ""
		switch k {
		case "stdin":
			opts.Stdin = enabled
			key = "input"
		case "stdout":
			opts.Stdout = enabled
			key = "output"
		case "stderr":
			opts.Stderr = enabled
			key = "error"
		case "tty":
			opts.Tty = enabled
			key = "tty"
		default:
			return nil, opts, false
		}
		if enabled {
			out.Set(key, "1")
		}
	}
	ok := len(out["command"]) > 0 && out["command"][0] != "" && (opts.Stdin || opts.Stdout || opts.Stderr) && !(opts.Tty && opts.Stderr)
	return out, opts, ok
}

// Limit hijacked connections as well as regular HTTP requests.
type sessionWriter struct {
	http.ResponseWriter
	deadline time.Time
	stop     func() bool
}

func (w *sessionWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, r, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil {
		// Upgrade libraries can reset socket deadlines after handoff.
		w.stop = time.AfterFunc(time.Until(w.deadline), func() { _ = c.Close() }).Stop
	}
	return c, r, err
}
func (w sessionWriter) Flush() { _ = http.NewResponseController(w.ResponseWriter).Flush() }

func (g *gateway) stream(w http.ResponseWriter, r *http.Request, p *core.Pod, addr, op string, u user.Info) int {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q["container"]) > 1 {
		return 400
	}
	c := container(p, q.Get("container"))
	if op != "portforward" && c == "" {
		return 400
	}
	if op == "portforward" && q.Has("container") {
		return 400
	}
	q.Del("container")
	target := url.URL{Scheme: "https", Host: addr}
	path := "/" + p.Namespace + "/" + p.Name
	limit := 15 * time.Minute
	// client-go appends this to the request URL. It controls the session, never the Edged query.
	if q.Has("timeout") {
		d, err := time.ParseDuration(q.Get("timeout"))
		if err != nil || len(q["timeout"]) != 1 || d < 0 {
			return 400
		}
		if d > 0 && d < limit {
			limit = d
		}
		q.Del("timeout")
	}
	deadline := time.Now().Add(limit)
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()
	r = r.Clone(ctx)
	if op == "log" {
		if !validLogs(q) {
			return 400
		}
		target.Path = "/containerLogs" + path + "/" + c
		target.RawQuery = q.Encode()
		return g.logs(w, r, target)
	}
	if !httpstream.IsUpgradeRequest(r) {
		return 400
	}
	ws := r.Method == "GET"
	if ws {
		if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") || r.Header.Get("Sec-WebSocket-Version") != "13" || r.Header.Get("Sec-WebSocket-Key") == "" {
			return 400
		}
	} else if !strings.EqualFold(r.Header.Get("Upgrade"), "SPDY/3.1") {
		return 400
	}
	// Rebuild the request. In particular, never forward bearer tokens, identity,
	// proxy hop headers, arbitrary X-Forwarded-* fields or a client-selected Host.
	h := make(http.Header)
	for _, k := range []string{"Upgrade", "Sec-WebSocket-Key", "Sec-WebSocket-Version", "Sec-WebSocket-Protocol", "X-Stream-Protocol-Version"} {
		for _, v := range r.Header.Values(k) {
			h.Add(k, v)
		}
	}
	h.Set("Connection", "Upgrade")
	r.Header = h
	r.Host = addr
	r.RemoteAddr = ""
	r.Trailer = nil
	r.RequestURI = ""
	var handler http.Handler
	switch op {
	case "exec":
		// Even when the relay feature is switched off, an exec-only user must
		// never be able to invoke the helper directly on this test image.
		if g.pod == "stream-probe" && !allowedProbeCommand(q["command"]) {
			return 403
		}
		args, opts, ok := execQuery(q)
		if !ok {
			return 400
		}
		target.Path = "/exec" + path + "/" + string(p.UID) + "/" + c
		target.RawQuery = args.Encode()
		if ws {
			if !wsstream.IsWebSocketRequestWithStreamCloseProtocol(r) {
				return 400
			}
			handler = translator.NewStreamTranslatorHandler(&target, g.transport, 0, opts)
		}
	case "portforward":
		if len(q) != 0 {
			return 400
		}
		target.Path = "/portForward" + path + "/" + string(p.UID)
		if ws && (!wsstream.IsWebSocketRequestWithTunnelingProtocol(r) || h.Get("Sec-WebSocket-Protocol") != "SPDY/3.1+portforward.k8s.io") {
			return 400
		}
	default:
		return 400
	}
	if op == "portforward" && (g.relay || g.nativeProbe()) {
		handler = probeRelay{g: g, ctx: ctx, subject: u}
		if ws {
			handler = tunnelRelay(handler)
		}
	}
	if handler == nil {
		proxyHandler := proxy.NewUpgradeAwareHandler(&target, g.transport, false, true, responder{})
		proxyHandler.UseLocationHost = true
		handler = proxyHandler
		if ws {
			handler = translator.NewTunnelingHandler(handler)
		}
	}
	sw := &sessionWriter{ResponseWriter: w, deadline: deadline}
	defer func() {
		if sw.stop != nil {
			sw.stop()
		}
	}()
	handler.ServeHTTP(sw, r)
	return 0
}
