package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	authz "k8s.io/api/authorization/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/authentication/user"
)

func certificate(t *testing.T, cn string) *x509.Certificate {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	c := &x509.Certificate{SerialNumber: big.NewInt(42), Subject: pkix.Name{CommonName: cn}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, c, c, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}
func proxyTrust(t *testing.T, c *x509.Certificate) *trust {
	t.Helper()
	cm := core.ConfigMap{Data: map[string]string{
		"requestheader-client-ca-file": string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.Raw})),
		"requestheader-allowed-names":  `["front-proxy-client"]`, "requestheader-username-headers": `["X-Remote-User"]`,
		"requestheader-group-headers": `["X-Remote-Group"]`, "requestheader-uid-headers": `["X-Remote-Uid"]`,
		"requestheader-extra-headers-prefix": `["X-Remote-Extra-"]`,
	}}
	tr, err := loadTrust(cm, tls.Certificate{})
	if err != nil {
		t.Fatal(err)
	}
	cm.Data["requestheader-allowed-names"] = "[]"
	if _, err = loadTrust(cm, tls.Certificate{}); err == nil {
		t.Fatal("accepted empty proxy name list")
	}
	return tr
}
func request(cert *x509.Certificate, path string) *http.Request {
	r := httptest.NewRequest("GET", "https://gateway"+path, nil)
	r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}
	r.Header.Set("X-Remote-User", "alice")
	r.Header.Set("X-Remote-Uid", "user-42")
	r.Header.Set("X-Remote-Group", "staff")
	r.Header.Set("X-Remote-Extra-test", "value")
	r.Header.Set("Authorization", "never-forward")
	return r
}
func TestIdentity(t *testing.T) {
	c := certificate(t, "front-proxy-client")
	tr := proxyTrust(t, c)
	r := request(c, "/")
	u := tr.identify(r)
	if u == nil || u.GetName() != "alice" || u.GetUID() != "user-42" || u.GetGroups()[0] != "staff" || u.GetExtra()["test"][0] != "value" || r.Header.Get("X-Remote-User") != "" {
		t.Fatal("identity mismatch")
	}
	bad := certificate(t, "other")
	if proxyTrust(t, bad).identify(request(bad, "/")) != nil {
		t.Fatal("wrong CN accepted")
	}
	for _, change := range []func(*http.Request){
		func(r *http.Request) { r.TLS = nil },
		func(r *http.Request) { r.TLS.PeerCertificates[0] = certificate(t, "front-proxy-client") },
		func(r *http.Request) { r.Header.Add("X-Remote-User", "bob") },
		func(r *http.Request) { r.Header.Set("X-Remote-User", "system:anonymous") },
		func(r *http.Request) { r.Header.Del("X-Remote-User") },
		func(r *http.Request) { r.Header.Add("X-Remote-Uid", "another") },
	} {
		r = request(c, "/")
		change(r)
		if tr.identify(r) != nil {
			t.Fatal("accepted forged identity")
		}
	}
	tr.expires = time.Now().Add(-time.Second)
	if tr.identify(request(c, "/")) != nil {
		t.Fatal("stale trust accepted")
	}
}

func TestAuthorization(t *testing.T) {
	u := &user.DefaultInfo{Name: "alice", UID: "user-42", Groups: []string{"team"}, Extra: map[string][]string{"claim": {"value"}}}
	for _, c := range []struct {
		method, op string
		want       []string
	}{
		{"GET", "", []string{"get pods/"}},
		{"GET", "log", []string{"get pods/log"}},
		{"GET", "exec", []string{"create edgestreamgateways/proxy", "get pods/exec", "create pods/exec"}},
		{"POST", "exec", []string{"create pods/exec"}},
		{"GET", "portforward", []string{"create edgestreamgateways/proxy", "get pods/portforward", "create pods/portforward"}},
		{"POST", "portforward", []string{"create pods/portforward"}},
	} {
		t.Run(c.method+c.op, func(t *testing.T) {
			var got []string
			var lock sync.Mutex
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var sar authz.SubjectAccessReview
				if r.URL.Path != sarPath || r.Method != "POST" || json.NewDecoder(r.Body).Decode(&sar) != nil {
					t.Error("bad review")
					http.Error(w, "bad", 500)
					return
				}
				a := sar.Spec.ResourceAttributes
				if sar.Spec.User != "alice" || sar.Spec.UID != "user-42" || sar.Spec.Groups[0] != "team" || sar.Spec.Extra["claim"][0] != "value" || a.Namespace != namespace {
					t.Error("user or namespace lost")
				}
				if a.Resource == "pods" && (a.Group != "" || a.Name != "stream-probe") || a.Resource == "edgestreamgateways" && (a.Group != group || a.Name != "ack") {
					t.Error("resource mismatch")
				}
				lock.Lock()
				got = append(got, a.Verb+" "+a.Resource+"/"+a.Subresource)
				lock.Unlock()
				sar.Status.Allowed = true
				send(w, 201, sar)
			}))
			defer srv.Close()
			g := gateway{api: cluster{srv.URL, srv.Client()}, pod: "stream-probe"}
			status := g.check(context.Background(), u, c.op, c.method)
			lock.Lock()
			defer lock.Unlock()
			if status != 200 || !slices.Equal(c.want, got) {
				t.Fatalf("%d %v", status, got)
			}
		})
	}
}

func TestFailClosed(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   int
	}{
		{200, `{"status":{"allowed":false}}`, 403},
		{200, `{"status":{"allowed":true,"denied":true}}`, 403},
		{201, `{"status":{"allowed":true,"evaluationError":"incomplete"}}`, 503},
		{500, `{"status":{"allowed":true}}`, 503},
		{200, `invalid`, 503},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != sarPath {
				t.Error("target read after failed authorization")
			}
			w.WriteHeader(tc.status)
			_, _ = io.WriteString(w, tc.body)
		}))
		c := certificate(t, "front-proxy-client")
		g := gateway{api: cluster{srv.URL, srv.Client()}, pod: "stream-probe", slots: make(chan struct{}, 1), users: []string{"alice"}}
		g.trust.Store(proxyTrust(t, c))
		r := request(c, prefix+"/api/v1/namespaces/"+namespace+"/pods/stream-probe/log")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, r)
		srv.Close()
		if w.Code != tc.want {
			t.Fatalf("got %d want %d", w.Code, tc.want)
		}
	}
}

func endpoints() core.Endpoints {
	return core.Endpoints{Subsets: []core.EndpointSubset{{Addresses: []core.EndpointAddress{{IP: "10.1.1.2", TargetRef: &core.ObjectReference{Kind: "Pod", Namespace: "kubeedge", Name: "cloudcore-1"}}}, Ports: []core.EndpointPort{{Port: 10003, Protocol: core.ProtocolTCP}}}}}
}
func TestTunnelOwner(t *testing.T) {
	if addr, err := owner(10354, `{"ipTunnelPort":{"10.1.1.2":10354}}`, endpoints()); err != nil || addr != "10.1.1.2:10003" {
		t.Fatal(addr, err)
	}
	for _, r := range []string{`invalid`, `{}`, `{"ipTunnelPort":{"127.0.0.1":10354}}`, `{"ipTunnelPort":{"10.1.1.2":10354,"10.1.1.3":10354}}`, `{"ipTunnelPort":{"10.1.1.4":10354}}`} {
		if _, err := owner(10354, r, endpoints()); err == nil {
			t.Fatal(r)
		}
	}
}

func TestLogRoute(t *testing.T) {
	const path = "/api/v1/namespaces/" + namespace + "/pods/stream-probe"
	c := certificate(t, "front-proxy-client")
	var calls atomic.Int32
	backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "" || r.Header.Get("X-Remote-User") != "" || r.Header.Get("X-Forwarded-For") != "" || r.URL.Path != "/containerLogs/"+namespace+"/stream-probe/probe" || r.URL.Query().Has("timeout") {
			t.Error("unsafe upstream request")
		}
		switch r.URL.Query().Get("tailLines") {
		case "0":
			w.WriteHeader(200)
		case "2":
			io.WriteString(w, "one\ntwo\n")
		default:
			http.Error(w, "do not expose upstream details", 503)
		}
	}))
	defer backend.Close()
	var replaced atomic.Bool
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case sarPath:
			io.WriteString(w, `{"status":{"allowed":true}}`)
		case path:
			p := core.Pod{ObjectMeta: meta.ObjectMeta{Name: "stream-probe", Namespace: namespace, UID: "probe-uid"}, Spec: core.PodSpec{NodeName: "node", Containers: []core.Container{{Name: "probe"}}}}
			if replaced.Load() {
				p.UID = "new-pod"
			}
			send(w, 200, p)
		case "/api/v1/nodes/node":
			n := core.Node{ObjectMeta: meta.ObjectMeta{Name: "node", UID: "node-uid"}}
			n.Status.Conditions = []core.NodeCondition{{Type: core.NodeReady, Status: core.ConditionTrue}}
			n.Status.DaemonEndpoints.KubeletEndpoint.Port = 10354
			send(w, 200, n)
		case "/api/v1/namespaces/kubeedge/configmaps/tunnelport":
			send(w, 200, core.ConfigMap{ObjectMeta: meta.ObjectMeta{Annotations: map[string]string{"tunnelportrecord.kubeedge.io": `{"ipTunnelPort":{"10.1.1.2":10354}}`}}})
		case "/api/v1/namespaces/kubeedge/endpoints/cloudcore":
			send(w, 200, endpoints())
		default:
			t.Error("unexpected cluster access")
			w.WriteHeader(500)
		}
	}))
	defer api.Close()
	tr := backend.Client().Transport.(*http.Transport).Clone()
	tr.TLSClientConfig.ServerName = "example.com"
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != "10.1.1.2:10003" {
			t.Error("wrong endpoint")
		}
		return (&net.Dialer{}).DialContext(ctx, network, backend.Listener.Addr().String())
	}
	g := gateway{api: cluster{api.URL, api.Client()}, pod: "stream-probe", uid: "probe-uid", node: "node", nodeUID: "node-uid", users: []string{"alice"}, slots: make(chan struct{}, 1), transport: tr}
	g.trust.Store(proxyTrust(t, c))
	for _, tc := range []struct {
		uri  string
		want int
	}{
		{path + "/log?tailLines=2&timeout=10s", 200}, {path + "/log?tailLines=0", 200}, {path + "/log", 503}, {path + "/log?container=x", 400},
		{path + "/log?timeout=4s&timeout=5s", 400}, {path + "/log?tailLines=2&tailLines=3", 400}, {path + "/log?insecureSkipTLSVerifyBackend=true", 400},
		{path + "/log?sinceTime=2026-12-01T00:00:00Z&sinceSeconds=15", 400},
		{path + "/log/..", 404}, {path + "%2flog", 400}, {"/api/v1/nodes/node/proxy", 403}, {path + "/attach", 404}, {path + "/exec", 501}, {path + "/portforward", 501}, {path + "/log?tailLines=3", 409},
	} {
		replaced.Store(tc.want == 409)
		r := request(c, prefix+tc.uri)
		w := httptest.NewRecorder()
		g.ServeHTTP(w, r)
		if w.Code != tc.want || strings.Contains(w.Body.String(), "upstream details") {
			t.Fatalf("%s => %d %s", tc.uri, w.Code, w.Body.String())
		}
		if tc.want == 200 && (strings.Contains(tc.uri, "Lines=2") && w.Body.String() != "one\ntwo\n" || strings.Contains(tc.uri, "Lines=0") && w.Body.Len() != 0) {
			t.Fatal("log mismatch")
		}
	}
	if calls.Load() != 3 {
		t.Fatal("unexpected stream count", calls.Load())
	}
}

func TestExecOptions(t *testing.T) {
	q, opts, ok := execQuery(url.Values{"command": {"echo", "two words"}, "stdin": {"true"}, "stdout": {"true"}, "tty": {"true"}})
	if !ok || !opts.Tty || !opts.Stdin || !reflect.DeepEqual(q, url.Values{"command": {"echo", "two words"}, "input": {"1"}, "output": {"1"}, "tty": {"1"}}) {
		t.Fatal(q)
	}
	for _, s := range []string{"command=x&stdin=1", "stdout=true", "command=x&tty=true&stderr=true", "command=x&output=1", "command=x&stdout=true&stdout=false"} {
		args, _ := url.ParseQuery(s)
		if _, _, ok := execQuery(args); ok {
			t.Fatal(s)
		}
	}
}
