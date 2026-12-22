package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"time"

	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/httpstream/spdy"
	"k8s.io/apiserver/pkg/authentication/user"
	translator "k8s.io/apiserver/pkg/util/proxy"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/kubelet/pkg/cri/streaming/portforward"
)

// This compatibility path is opt-in and limited to the shell-free canary.
// There is no automatic fallback from CloudStream or from a denied request.
func (g *gateway) probeMatches(p *core.Pod) bool {
	if g.pod != "stream-probe" || p.Name != g.pod || p.Namespace != namespace || g.uid == "" || string(p.UID) != g.uid ||
		p.Spec.NodeName != g.node || p.Status.Phase != core.PodRunning || p.DeletionTimestamp != nil ||
		p.Spec.HostNetwork || p.Spec.HostPID || p.Spec.HostIPC || p.Spec.AutomountServiceAccountToken == nil || *p.Spec.AutomountServiceAccountToken ||
		len(p.Spec.Containers) != 1 || len(p.Spec.InitContainers) != 0 || len(p.Spec.EphemeralContainers) != 0 || len(p.Spec.Volumes) != 0 || len(p.Status.ContainerStatuses) != 1 {
		return false
	}
	c := p.Spec.Containers[0]
	state := p.Status.ContainerStatuses[0]
	return c.Name == "probe" && c.Image == g.probeImage && g.probeImage != "" && len(c.Args) == 0 && len(c.Command) == 0 && state.Name == c.Name && state.Ready && state.ImageID == c.Image
}

func allowedProbeCommand(cmd []string) bool {
	return len(cmd) == 2 && cmd[0] == "/app" && (cmd[1] == "check" || cmd[1] == "exit7")
}

// Require both operations for every protocol. A denied GET cannot be
// circumvented by retrying as a POST. No prior grant is cached.
func (g *gateway) authorizeRelay(ctx context.Context, u user.Info) int {
	for _, op := range []string{"portforward", "exec"} {
		if status := g.check(ctx, u, op, "GET"); status != 200 {
			return status
		}
	}
	return 200
}

type probeRelay struct {
	g       *gateway
	ctx     context.Context
	subject user.Info
}

func (f probeRelay) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	portforward.ServePortForward(w, r, f, f.g.pod, types.UID(f.g.uid), nil, 90*time.Second, 5*time.Second, portforward.SupportedProtocols)
}

func (f probeRelay) PortForward(_ context.Context, name string, uid types.UID, port int32, stream io.ReadWriteCloser) error {
	g := f.g
	if (!g.nativeProbe() && (!g.relay || !g.exec)) || !g.forward || port != 8080 || name != g.pod || string(uid) != g.uid {
		return errors.New("only the pinned probe on TCP 8080 is allowed")
	}
	select {
	case g.relaySlots <- struct{}{}:
		defer func() { <-g.relaySlots }()
	default:
		return errors.New("probe is busy")
	}
	ctx, cancel := context.WithTimeout(f.ctx, 35*time.Second)
	defer cancel()
	if g.nativeProbe() {
		if g.check(ctx, f.subject, "portforward", "GET") != 200 {
			return errors.New("portforward authorization denied")
		}
	} else if g.authorizeRelay(ctx, f.subject) != 200 {
		return errors.New("probe authorization denied")
	}
	var p core.Pod
	if err := g.api.call(ctx, "/api/v1/namespaces/"+namespace+"/pods/stream-probe", nil, &p); err != nil || !g.probeMatches(&p) {
		return errors.New("probe binding changed")
	}
	addr, err := g.route(ctx)
	if err != nil {
		return errors.New("tunnel unavailable")
	}
	if g.nativeProbe() {
		meter := &forwardStream{ReadWriteCloser: stream}
		err := g.forwardNative(ctx, addr, meter)
		outcome := forwardOutcome(err, ctx.Err())
		log.Printf("user=%q action=native-portforward uid=%s port=8080 result=%s bytes_to_client=%d", f.subject.GetName(), g.uid, outcome, meter.sent.Load())
		if err != nil && outcome != "client-closed" {
			return errors.New("native port-forward failed")
		}
		return nil
	}
	target := url.URL{Scheme: "https", Host: addr, Path: "/exec/" + namespace + "/stream-probe/" + g.uid + "/probe",
		RawQuery: url.Values{"command": {"/app", "relay-8080"}, "input": {"1"}, "output": {"1"}, "error": {"1"}}.Encode()}
	rt, err := spdy.NewRoundTripperWithConfig(spdy.RoundTripperConfig{UpgradeTransport: g.transport, PingPeriod: 5 * time.Second})
	if err != nil {
		return errors.New("transport unavailable")
	}
	executor, err := remotecommand.NewSPDYExecutorRejectRedirects(rt, rt, "POST", &target)
	if err != nil {
		return errors.New("relay unavailable")
	}
	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: stream, Stdout: stream, Stderr: io.Discard})
	if errors.Is(ctx.Err(), context.Canceled) {
		log.Printf("user=%q action=probe-relay uid=%s port=8080 client-closed", f.subject.GetName(), g.uid)
		return nil
	}
	log.Printf("user=%q action=probe-relay uid=%s port=8080 completed=%t", f.subject.GetName(), g.uid, err == nil)
	if err != nil {
		return errors.New("probe relay closed")
	}
	return nil
}

// The kubelet SPDY server calls WriteHeader(101) before Hijack. The apiserver
// tunneling adapter expects that same response on the hijacked byte stream.
// Delay just this status until Hijack and supply the buffered reader that the
// kubelet upgrader requires. Ordinary HTTP errors still go to the original writer.
type relayHandshake struct {
	http.ResponseWriter
	pending bool
}

func (w *relayHandshake) WriteHeader(status int) {
	if status == http.StatusSwitchingProtocols {
		w.pending = true
		return
	}
	w.ResponseWriter.WriteHeader(status)
}
func (w *relayHandshake) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if !w.pending {
		return nil, nil, errors.New("missing relay handshake")
	}
	conn, _, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	var header bytes.Buffer
	header.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	_ = w.Header().Write(&header)
	header.WriteString("\r\n")
	if _, err := conn.Write(header.Bytes()); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	return conn, bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn)), nil
}

func tunnelRelay(local http.Handler) http.Handler {
	return translator.NewTunnelingHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		local.ServeHTTP(&relayHandshake{ResponseWriter: w}, r)
	}))
}
