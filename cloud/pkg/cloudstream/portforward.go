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

package cloudstream

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/emicklei/go-restful"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"

	"github.com/kubeedge/kubeedge/common/constants"
	"github.com/kubeedge/kubeedge/pkg/stream"
)

// The legacy stream listener only requests client certificates. Require a
// verified API server (or the owning replica's authenticated peer) for this
// upgrade. A hop header alone is never an identity.
type portForwardAuth struct {
	clients, peers *x509.CertPool
	clientName     string
}

func (a portForwardAuth) authorized(req *http.Request, peer bool) bool {
	if a.clientName == "" || req.TLS == nil || len(req.TLS.PeerCertificates) == 0 {
		return false
	}
	cert := req.TLS.PeerCertificates[0]
	opts := x509.VerifyOptions{Roots: a.clients, Intermediates: x509.NewCertPool(), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	for _, c := range req.TLS.PeerCertificates[1:] {
		opts.Intermediates.AddCert(c)
	}
	if peer {
		opts.Roots = a.peers
		opts.DNSName = "cloudcore." + constants.SystemNamespace + ".svc"
	} else if cert.Subject.CommonName != a.clientName {
		return false
	}
	if opts.Roots == nil {
		return false
	}
	_, err := cert.Verify(opts)
	return err == nil
}

func (s *StreamServer) configurePortForward(streamCA *x509.CertPool, certFile, keyFile string) *x509.CertPool {
	advertised := streamCA.Clone()

	if path := os.Getenv("KUBEEDGE_PORTFORWARD_CLIENT_CA"); path != "" {
		pem, err := os.ReadFile(path)
		pool := x509.NewCertPool()
		if err != nil || !pool.AppendCertsFromPEM(pem) {
			klog.Errorf("PortForward: invalid API server client CA at %s", path)
		} else {
			advertised.AppendCertsFromPEM(pem)
			s.forwardAuth.peers = streamCA
			s.forwardAuth.clients = pool
			s.forwardAuth.clientName = os.Getenv("KUBEEDGE_PORTFORWARD_CLIENT_CN")
		}
	}
	if s.forwardAuth.clients == nil || s.forwardAuth.clientName == "" {
		return advertised
	}
	if cert, err := tls.LoadX509KeyPair(certFile, keyFile); err == nil {
		tr := newPeerTransport(streamCA)
		tr.TLSClientConfig.Certificates = []tls.Certificate{cert}
		s.forwardTransport = tr
	}
	return advertised
}

func (s *StreamServer) getPortForward(r *restful.Request, w *restful.Response) {
	req := r.Request
	peer := req.Header.Get(peerHeader) != ""
	if !s.forwardAuth.authorized(req, peer) {
		http.Error(w, "untrusted port-forward client", 403)
		return
	}
	spec := &stream.EdgedPortForwardConnection{Method: req.Method, Path: req.URL.Path, RawQuery: req.URL.RawQuery, Header: req.Header}
	if !spec.Valid() || req.ContentLength != 0 || len(req.TransferEncoding) > 0 {
		http.Error(w, "expected a port-forward upgrade", 400)
		return
	}
	node, err := s.getSessionKey(req)
	if apierrors.IsNotFound(err) {
		http.Error(w, "pod not found", 404)
		return
	}
	if err != nil || node == "" {
		http.Error(w, "cannot locate pod node", 503)
		return
	}
	session, ok := s.requestSession(req, node)
	if !ok {
		if !peer && req.Context().Value(gatewaySessionKey{}) == nil && s.forwardTransport != nil {
			if addr := s.peerAddress(req.Context(), node); addr != "" {
				proxy := httputil.ReverseProxy{Transport: s.forwardTransport, Rewrite: func(p *httputil.ProxyRequest) {
					p.Out.URL.Scheme = "https"
					p.Out.URL.Host = addr
					p.Out.Host = addr
					p.Out.Header = stream.PortForwardHeaders(req.Header)
					p.Out.Header.Set(peerHeader, "1")
				}}
				proxy.ServeHTTP(w.ResponseWriter, req)
				return
			}
		}
		http.Error(w, "edge tunnel unavailable", 503)
		return
	}
	if !session.portForward {
		http.Error(w, "EdgeCore does not support port forwarding", 501)
		return
	}
	spec.Header = stream.PortForwardHeaders(req.Header)
	c := &portForwardConnection{session: session, spec: spec, inbox: make(chan []byte, 128), done: make(chan struct{}), req: req, w: w.ResponseWriter}
	if _, err := session.AddAPIServerConnection(s, c); err != nil {
		http.Error(w, "edge tunnel unavailable", 503)
		return
	}
	defer session.DeleteAPIServerConnection(c)
	defer c.Close()
	if err := c.Serve(); err != nil {
		klog.V(3).Infof("PortForward close for %s: %v", node, err)
	}
}

// A bounded queue keeps a slow forwarding client from blocking the shared
// tunnel reader. The upgrade is committed only after Edged returns 101.
type portForwardConnection struct {
	session *Session
	spec    *stream.EdgedPortForwardConnection
	inbox   chan []byte
	done    chan struct{}
	once    sync.Once
	pending []byte
	req     *http.Request
	w       http.ResponseWriter
}

func (c *portForwardConnection) String() string {
	return fmt.Sprintf("APIServer_PortForward %d", c.spec.MessID)
}

func (c *portForwardConnection) SetMessageID(id uint64)      { c.spec.MessID = id }
func (c *portForwardConnection) GetMessageID() uint64        { return c.spec.MessID }
func (c *portForwardConnection) EdgePeerDone() chan struct{} { return c.done }
func (c *portForwardConnection) SetEdgePeerDone()            { c.once.Do(func() { close(c.done) }) }
func (c *portForwardConnection) WriteToTunnel(m *stream.Message) error {
	return c.session.WriteMessageToTunnel(m)
}

func (c *portForwardConnection) SendConnection() (stream.EdgedConnection, error) {
	msg, err := c.spec.CreateConnectMessage()
	if err != nil {
		return nil, err
	}
	return c.spec, c.WriteToTunnel(msg)
}

func (c *portForwardConnection) WriteToAPIServer(p []byte) (int, error) {
	select {
	case <-c.done:
		return 0, io.ErrClosedPipe
	case c.inbox <- p:
		return len(p), nil
	default:
		c.SetEdgePeerDone()
		return 0, errors.New("stalled port-forward client")
	}
}

func (c *portForwardConnection) next(ctx context.Context) ([]byte, error) {
	select {
	case b := <-c.inbox:
		return b, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.done:
		// REMOVE may immediately follow the last data frame.
		select {
		case b := <-c.inbox:
			return b, nil
		default:
			return nil, io.EOF
		}
	}
}

func (c *portForwardConnection) Read(p []byte) (int, error) {
	if len(c.pending) == 0 {
		b, err := c.next(c.req.Context())
		if err != nil {
			return 0, err
		}
		c.pending = b
	}
	n := copy(p, c.pending)
	c.pending = c.pending[n:]
	return n, nil
}

func (c *portForwardConnection) Write(p []byte) (int, error) {
	if len(p) > constants.MaxRespBodyLength {
		return 0, errors.New("port-forward frame too large")
	}
	select {
	case <-c.done:
		return 0, io.ErrClosedPipe
	default:
	}
	if err := c.WriteToTunnel(stream.NewMessage(c.spec.MessID, stream.MessageTypeData, p)); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *portForwardConnection) Close() error { c.SetEdgePeerDone(); return nil }
func (c *portForwardConnection) RoundTrip(req *http.Request) (*http.Response, error) {
	if _, err := c.SendConnection(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(req.Context(), 12*time.Second)
	defer cancel()
	b, err := c.next(ctx)
	if err != nil {
		return nil, err
	}
	var reply stream.PortForwardReply
	if json.Unmarshal(b, &reply) != nil {
		return nil, errors.New("invalid port-forward response")
	}
	if reply.Status >= 400 && reply.Status <= 599 {
		return &http.Response{StatusCode: reply.Status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(http.StatusText(reply.Status)))}, nil
	}
	if reply.Status != 101 || !strings.EqualFold(reply.Header.Get("Upgrade"), req.Header.Get("Upgrade")) {
		return nil, errors.New("port-forward upgrade rejected")
	}
	// ReverseProxy serializes this response on the wire. With the zero
	// protocol version the next CloudCore treats it as HTTP/0.0 and adds
	// Connection: close ahead of Upgrade, which breaks the SPDY handshake.
	return &http.Response{
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		StatusCode: http.StatusSwitchingProtocols,
		Header:     stream.PortForwardHeaders(reply.Header), Body: c,
	}, nil
}

func (c *portForwardConnection) Serve() error {
	proxy := httputil.ReverseProxy{Transport: c, Rewrite: func(*httputil.ProxyRequest) {}}
	proxy.ServeHTTP(c.w, c.req)
	return c.WriteToTunnel(stream.NewMessage(c.spec.MessID, stream.MessageTypeRemoveConnect, nil))
}
