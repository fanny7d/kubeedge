package main

import (
	"context"
	"encoding/json"
	"k8s.io/client-go/rest"
	clientpf "k8s.io/client-go/tools/portforward"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	authz "k8s.io/api/authorization/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/authentication/user"
)

func TestProbeRestrictions(t *testing.T) {
	g := &gateway{pod: "stream-probe", uid: "uid", node: "node", relay: true, forward: true, exec: true, probeImage: "probe@sha256:test", relaySlots: make(chan struct{}, 1)}
	no := false
	p := core.Pod{ObjectMeta: meta.ObjectMeta{Name: g.pod, UID: "uid", Namespace: namespace}, Spec: core.PodSpec{
		AutomountServiceAccountToken: &no, NodeName: g.node, Containers: []core.Container{{Name: "probe", Image: g.probeImage}},
	}, Status: core.PodStatus{Phase: core.PodRunning, ContainerStatuses: []core.ContainerStatus{{Name: "probe", Ready: true, ImageID: g.probeImage}}}}
	if !g.probeMatches(&p) {
		t.Fatal("valid probe rejected")
	}
	for _, change := range []func(*core.Pod){
		func(p *core.Pod) { p.Spec.HostNetwork = true },
		func(p *core.Pod) { p.Spec.AutomountServiceAccountToken = nil },
		func(p *core.Pod) { p.Spec.Volumes = []core.Volume{{Name: "mount"}} },
		func(p *core.Pod) { p.Status.ContainerStatuses[0].ImageID = "different" },
		func(p *core.Pod) { p.Spec.Containers[0].Command = []string{"different"} },
		func(p *core.Pod) { p.UID = "different" },
		func(p *core.Pod) { p.Spec.NodeName = "different" },
	} {
		other := p.DeepCopy()
		change(other)
		if g.probeMatches(other) {
			t.Fatal("modified probe accepted")
		}
	}
	f := probeRelay{g: g, ctx: context.Background()}
	if f.PortForward(f.ctx, g.pod, "uid", 8081, nil) == nil || f.PortForward(f.ctx, g.pod, "wrong", 8080, nil) == nil {
		t.Fatal("accepted wrong port or UID")
	}
	for _, cmd := range [][]string{{"/app", "relay-8080"}, {"sh"}, {"check"}, {"/app", "check", "extra"}, {"/app", "relay-8080", "host"}} {
		if allowedProbeCommand(cmd) {
			t.Fatal("client invoked restricted program")
		}
	}
	if !allowedProbeCommand([]string{"/app", "check"}) {
		t.Fatal("check rejected")
	}
}
func TestProbeRelayPermissions(t *testing.T) {
	for _, deny := range []string{"portforward", "exec", "proxy", ""} {
		t.Run("deny_"+deny, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var review authz.SubjectAccessReview
				if r.URL.Path != sarPath || json.NewDecoder(r.Body).Decode(&review) != nil {
					t.Error("unexpected request")
					w.WriteHeader(500)
					return
				}
				review.Status.Allowed = review.Spec.ResourceAttributes.Subresource != deny
				send(w, 201, review)
			}))
			defer srv.Close()
			g := &gateway{pod: "stream-probe", api: cluster{srv.URL, srv.Client()}}
			got := g.authorizeRelay(context.Background(), &user.DefaultInfo{Name: "alice"})
			if deny == "" && got != 200 || deny != "" && got != 403 {
				t.Fatalf("denied %s: got %d", deny, got)
			}
		})
	}
}

// No fallback dialer here. A 101/hijack mismatch must fail the test even if
// kubectl could transparently retry with a plain SPDY POST.
func TestRelayWebSocketUpgrade(t *testing.T) {
	g := &gateway{pod: "stream-probe", uid: "probe-uid"}
	s := httptest.NewServer(tunnelRelay(probeRelay{g: g, ctx: context.Background()}))
	defer s.Close()
	dest, err := url.Parse(s.URL)
	if err != nil {
		t.Fatal(err)
	}
	d, err := clientpf.NewSPDYOverWebsocketDialer(dest, &rest.Config{Host: s.URL})
	if err != nil {
		t.Fatal(err)
	}
	c, proto, err := d.Dial("portforward.k8s.io")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if proto != "portforward.k8s.io" {
		t.Fatal(proto)
	}
}

func TestProbeExecNotABypass(t *testing.T) {
	for _, mode := range []bool{false, true} {
		g := gateway{pod: "stream-probe", relay: mode}
		p := &core.Pod{Spec: core.PodSpec{Containers: []core.Container{{Name: "probe"}}}}
		r := httptest.NewRequest("POST", "https://gateway/exec?command=%2Fapp&command=relay-8080&stdout=true", nil)
		r.Header.Set("Connection", "Upgrade")
		r.Header.Set("Upgrade", "SPDY/3.1")
		if status := g.stream(httptest.NewRecorder(), r, p, "unreachable", "exec", &user.DefaultInfo{Name: "test"}); status != 403 {
			t.Fatalf("probe relay enabled=%v exec returned %d", mode, status)
		}
	}
}
