package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"slices"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func send(w http.ResponseWriter, status int, obj any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(obj)
}
func reject(w http.ResponseWriter, status int) {
	reasons := map[int]meta.StatusReason{400: "BadRequest", 401: "Unauthorized", 403: "Forbidden", 404: "NotFound", 405: "MethodNotAllowed", 409: "Conflict", 429: "TooManyRequests", 501: "MethodNotAllowed", 502: "InternalError", 503: "ServiceUnavailable", 504: "Timeout"}
	send(w, status, meta.Status{TypeMeta: meta.TypeMeta{APIVersion: "v1", Kind: "Status"}, Status: "Failure", Code: int32(status), Reason: reasons[status], Message: "edge-stream-gateway: " + http.StatusText(status)})
}
func discover(w http.ResponseWriter, path string) bool {
	switch path {
	case base, base + "/":
		send(w, 200, meta.APIResourceList{TypeMeta: meta.TypeMeta{Kind: "APIResourceList", APIVersion: "v1"}, GroupVersion: gv, APIResources: []meta.APIResource{
			{Name: "edgestreamgateways", SingularName: "edgestreamgateway", Namespaced: true, Kind: "EdgeStreamGateway", Verbs: meta.Verbs{}},
			{Name: "edgestreamgateways/proxy", Namespaced: true, Kind: "EdgeStreamGateway", Verbs: meta.Verbs{"get", "create"}},
		}})
	case "/openapi/v2":
		send(w, 200, map[string]any{"swagger": "2.0", "info": map[string]string{"title": "edge-stream-gateway", "version": "v1alpha1"}, "paths": map[string]any{}})
	case prefix + "/api":
		send(w, 200, meta.APIVersions{TypeMeta: meta.TypeMeta{Kind: "APIVersions", APIVersion: "v1"}, Versions: []string{"v1"}})
	case prefix + "/apis":
		send(w, 200, meta.APIGroupList{TypeMeta: meta.TypeMeta{Kind: "APIGroupList", APIVersion: "v1"}, Groups: []meta.APIGroup{}})
	case prefix + "/api/v1":
		send(w, 200, meta.APIResourceList{TypeMeta: meta.TypeMeta{Kind: "APIResourceList", APIVersion: "v1"}, GroupVersion: "v1", APIResources: []meta.APIResource{
			{Name: "pods", SingularName: "pod", Namespaced: true, Kind: "Pod", Verbs: meta.Verbs{"get"}},
		}})
	default:
		return false
	}
	return true
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	// APIService discovery checks also carry a verified front-proxy certificate.
	// Some aggregators omit the user on their internal OpenAPI/discovery probes.
	if r.Method == "GET" && (r.URL.Path == base || r.URL.Path == base+"/" || r.URL.Path == "/openapi/v2") && r.TLS != nil && len(r.TLS.VerifiedChains) > 0 {
		discover(w, r.URL.Path)
		return
	}
	u := g.trust.Load().identify(r)
	if u == nil {
		reject(w, 401)
		return
	}
	if r.Method != "GET" && r.Method != "POST" {
		reject(w, 405)
		return
	}
	if r.URL.RawPath != "" || strings.Contains(r.URL.EscapedPath(), "%") || r.ContentLength != 0 || len(r.TransferEncoding) > 0 || len(r.URL.RawQuery) > 16384 {
		reject(w, 400)
		return
	}
	if !slices.Contains(g.users, u.GetName()) {
		reject(w, 403)
		return
	}
	if r.Method == "GET" && discover(w, r.URL.Path) {
		return
	}
	path := "/api/v1/namespaces/" + namespace + "/pods/" + g.pod
	op, ok := strings.CutPrefix(r.URL.Path, prefix+path)
	if !ok {
		reject(w, 403)
		return
	}
	switch op {
	case "", "/log":
		if r.Method != "GET" || r.Header.Get("Upgrade") != "" {
			reject(w, 405)
			return
		}
	case "/exec", "/portforward":
	default:
		reject(w, 404)
		return
	}
	op = strings.TrimPrefix(op, "/")
	start := time.Now()
	outcome := "denied"
	defer func() {
		log.Printf("user=%q groups=%q action=pods/%s method=%s pod=%s uid=%s node=%s result=%s duration_ms=%d", u.GetName(), u.GetGroups(), op, r.Method, g.pod, g.uid, g.node, outcome, time.Since(start).Milliseconds())
	}()
	select {
	case g.slots <- struct{}{}:
		defer func() { <-g.slots }()
	default:
		reject(w, 429)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	var status int
	if g.relay && op == "portforward" {
		status = g.authorizeRelay(ctx, u)
	} else {
		status = g.check(ctx, u, op, r.Method)
	}
	if status != 200 {
		outcome = fmt.Sprintf("sar-%d", status)
		reject(w, status)
		return
	}
	if op == "exec" && !g.exec || op == "portforward" && !g.forward {
		outcome = "disabled"
		reject(w, 501)
		return
	}
	var p core.Pod
	if err := g.api.call(ctx, path, nil, &p); err != nil {
		reject(w, 503)
		return
	}
	if p.Namespace != namespace || p.Name != g.pod || string(p.UID) != g.uid || p.Spec.NodeName != g.node || p.DeletionTimestamp != nil || p.Spec.HostNetwork || p.Spec.HostPID || p.Spec.HostIPC {
		reject(w, 409)
		return
	}
	if (g.relay || g.nativeProbe()) && !g.probeMatches(&p) {
		reject(w, 409)
		return
	}
	if op == "" {
		outcome = "metadata"
		send(w, 200, &p)
		return
	}
	if op != "log" && p.Status.Phase != core.PodRunning {
		reject(w, 409)
		return
	}
	target, err := g.route(ctx)
	if err != nil {
		outcome = "no-route"
		log.Printf("route: %v", err)
		reject(w, 503)
		return
	}
	cancel()
	outcome = "authorized"
	if status := g.stream(w, r, &p, target, op, u); status != 0 {
		outcome = fmt.Sprintf("stream-%d", status)
		reject(w, status)
	}
}

// Resolve the tunnel port to exactly one live CloudCore endpoint. Neither
// Host nor the (frequently duplicated) edge InternalIP is an upstream target.
func (g *gateway) route(ctx context.Context) (string, error) {
	var n core.Node
	if err := g.api.call(ctx, "/api/v1/nodes/"+g.node, nil, &n); err != nil {
		return "", err
	}
	ready := false
	for _, c := range n.Status.Conditions {
		if c.Type == core.NodeReady && c.Status == core.ConditionTrue {
			ready = true
		}
	}
	port := n.Status.DaemonEndpoints.KubeletEndpoint.Port
	if n.Name != g.node || string(n.UID) != g.nodeUID || !ready || n.DeletionTimestamp != nil || (!g.isolated && port <= 0) {
		return "", errors.New("invalid node binding")
	}
	if g.isolated {
		return net.JoinHostPort(isolatedHost, "10003"), nil
	}
	var cm core.ConfigMap
	if err := g.api.call(ctx, "/api/v1/namespaces/kubeedge/configmaps/tunnelport", nil, &cm); err != nil {
		return "", err
	}
	var endpoints core.Endpoints
	if err := g.api.call(ctx, "/api/v1/namespaces/kubeedge/endpoints/cloudcore", nil, &endpoints); err != nil {
		return "", err
	}
	return owner(port, cm.Annotations["tunnelportrecord.kubeedge.io"], endpoints)
}
func owner(port int32, record string, endpoints core.Endpoints) (string, error) {
	var ports struct{ IPTunnelPort map[string]int32 }
	if err := json.Unmarshal([]byte(record), &ports); err != nil {
		return "", err
	}
	var ip string
	for addr, p := range ports.IPTunnelPort {
		if p == port {
			if ip != "" || !net.ParseIP(addr).IsGlobalUnicast() {
				return "", errors.New("invalid or ambiguous tunnel owner")
			}
			ip = addr
		}
	}
	for _, set := range endpoints.Subsets {
		for _, p := range set.Ports {
			if p.Port != 10003 || p.Protocol != core.ProtocolTCP {
				continue
			}
			for _, a := range set.Addresses {
				if ip != "" && a.IP == ip && a.TargetRef != nil && a.TargetRef.Kind == "Pod" && a.TargetRef.Namespace == "kubeedge" && strings.HasPrefix(a.TargetRef.Name, "cloudcore-") {
					return net.JoinHostPort(ip, "10003"), nil
				}
			}
		}
	}
	return "", errors.New("no ready CloudCore for tunnel")
}
