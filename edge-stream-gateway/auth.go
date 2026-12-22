package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	authz "k8s.io/api/authorization/v1"
	core "k8s.io/api/core/v1"
	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authentication/request/headerrequest"
	"k8s.io/apiserver/pkg/authentication/user"
)

const (
	group     = "stream.edge.nxin.com"
	gv        = group + "/v1alpha1"
	base      = "/apis/" + gv
	namespace = "edge-stream-pre"
	prefix    = base + "/namespaces/" + namespace + "/edgestreamgateways/ack/proxy"
	sarPath   = "/apis/authorization.k8s.io/v1/subjectaccessreviews"
)

// All paths are built from constants and validated configuration, never from a
// request URI. This is the only HTTP client that possesses the service token.
type cluster struct {
	host string
	http *http.Client
}

func (a cluster) call(ctx context.Context, path string, body, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	method := "GET"
	var reader io.Reader
	if body != nil {
		method = "POST"
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, a.host+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 && resp.StatusCode != 201 {
		return fmt.Errorf("cluster %s: HTTP %d", path, resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(out)
}

type trust struct {
	config        *tls.Config
	authenticator authenticator.Request
	users, uids   []string
	expires       time.Time
}

func loadTrust(cm core.ConfigMap, cert tls.Certificate) (*trust, error) {
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(cm.Data["requestheader-client-ca-file"])) {
		return nil, errors.New("missing front proxy CA")
	}
	var names, users, uids, groups, extra headerrequest.StaticStringSlice
	for field, dst := range map[string]*headerrequest.StaticStringSlice{
		"allowed-names": &names, "username-headers": &users, "uid-headers": &uids, "group-headers": &groups, "extra-headers-prefix": &extra,
	} {
		raw := cm.Data["requestheader-"+field]
		if field == "uid-headers" && raw == "" {
			continue
		}
		if json.Unmarshal([]byte(raw), dst) != nil || (field != "uid-headers" && len(*dst) == 0) {
			return nil, fmt.Errorf("missing requestheader %s", field)
		}
		for _, v := range *dst {
			if strings.TrimSpace(v) == "" {
				return nil, errors.New("blank requestheader setting")
			}
		}
	}
	// Verify on every request as well as during the handshake. A rotated
	// requestheader CA must also take effect on established keepalives.
	verify := func() (x509.VerifyOptions, bool) {
		return x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, true
	}
	t := &trust{users: users, uids: uids, expires: time.Now().Add(5 * time.Minute)}
	t.authenticator = headerrequest.NewDynamicVerifyOptionsSecure(verify, names, users, uids, groups, extra)
	t.config = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}, ClientCAs: roots,
		ClientAuth: tls.RequireAndVerifyClientCert, SessionTicketsDisabled: true,
		VerifyConnection: func(c tls.ConnectionState) error {
			if len(c.VerifiedChains) == 0 || !slices.Contains(names, c.PeerCertificates[0].Subject.CommonName) {
				return errors.New("untrusted front proxy")
			}
			return nil
		}}
	return t, nil
}

func (t *trust) identify(r *http.Request) user.Info {
	if t == nil || time.Now().After(t.expires) {
		return nil
	}
	count := func(keys []string) int {
		n := 0
		for _, k := range keys {
			n += len(r.Header.Values(k))
		}
		return n
	}
	if count(t.users) != 1 || count(t.uids) > 1 {
		return nil
	}
	res, ok, err := t.authenticator.AuthenticateRequest(r)
	if err != nil || !ok || res.User.GetName() == "" || res.User.GetName() == user.Anonymous || slices.Contains(res.User.GetGroups(), user.AllUnauthenticated) {
		return nil
	}
	return res.User
}

func (a cluster) authorize(ctx context.Context, u user.Info, attrs authz.ResourceAttributes) int {
	review := authz.SubjectAccessReview{}
	review.Kind = "SubjectAccessReview"
	review.APIVersion = "authorization.k8s.io/v1"
	review.Spec = authz.SubjectAccessReviewSpec{User: u.GetName(), UID: u.GetUID(), Groups: u.GetGroups(), Extra: map[string]authz.ExtraValue{}, ResourceAttributes: &attrs}
	for k, v := range u.GetExtra() {
		review.Spec.Extra[k] = v
	}
	var res authz.SubjectAccessReview
	if err := a.call(ctx, sarPath, review, &res); err != nil || res.Status.EvaluationError != "" {
		return 503
	}
	if res.Status.Denied || !res.Status.Allowed {
		return 403
	}
	return 200
}

func (g *gateway) check(ctx context.Context, u user.Info, op, method string) int {
	interactive := op == "exec" || op == "portforward"
	// Outer GET also covers WebSocket. Enforce interactive access at both
	// layers before a GET upgrade. The aggregator independently checks POST.
	if interactive && method == "GET" {
		a := authz.ResourceAttributes{Group: group, Version: "v1alpha1", Resource: "edgestreamgateways", Subresource: "proxy", Namespace: namespace, Name: "ack", Verb: "create"}
		if status := g.api.authorize(ctx, u, a); status != 200 {
			return status
		}
	}
	a := authz.ResourceAttributes{Namespace: namespace, Name: g.pod, Resource: "pods", Version: "v1", Subresource: op, Verb: "get"}
	if method == "GET" {
		if status := g.api.authorize(ctx, u, a); status != 200 {
			return status
		}
	}
	if interactive {
		a.Verb = "create"
		return g.api.authorize(ctx, u, a)
	}
	if method != "GET" {
		return 405
	}
	return 200
}
