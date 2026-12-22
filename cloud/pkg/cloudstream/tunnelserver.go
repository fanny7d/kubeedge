/*
Copyright 2020 The KubeEdge Authors.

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
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/emicklei/go-restful"
	"github.com/gorilla/websocket"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	v1 "k8s.io/client-go/kubernetes/typed/core/v1"
	certutil "k8s.io/client-go/util/cert"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"

	hubconfig "github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/config"
	streamconfig "github.com/kubeedge/kubeedge/cloud/pkg/cloudstream/config"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/client"
	"github.com/kubeedge/kubeedge/pkg/stream"
)

const (
	// The amount of time the tunnelserver should sleep between retrying node status updates
	DefaultRetrySleepTime          = 20 * time.Second
	DefaultNodeStatusUpdateTimeout = 2 * time.Minute
)

type TunnelServer struct {
	isolated  *isolatedScope
	probe     *isolatedScope
	container *restful.Container
	upgrader  websocket.Upgrader
	sync.Mutex
	sessions      map[string]*Session
	byIP          map[string]map[*Session]struct{}
	tunnelPort    int
	kubeClient    v1.CoreV1Interface
	retrySleep    time.Duration
	updateTimeout time.Duration
}

func newTunnelServer(tunnelPort int) *TunnelServer {
	var kubeClient v1.CoreV1Interface
	// Safely get the kube client, handling the nil case for tests
	k8sClient := client.GetKubeClient()
	if k8sClient != nil {
		kubeClient = k8sClient.CoreV1()
	}

	return newTunnelServerWithClient(tunnelPort, kubeClient, DefaultRetrySleepTime, DefaultNodeStatusUpdateTimeout)
}

func newTunnelServerWithClient(tunnelPort int, kubeClient v1.CoreV1Interface, retrySleep, updateTimeout time.Duration) *TunnelServer {
	return &TunnelServer{
		container:     restful.NewContainer(),
		sessions:      make(map[string]*Session),
		byIP:          make(map[string]map[*Session]struct{}),
		tunnelPort:    tunnelPort,
		kubeClient:    kubeClient,
		retrySleep:    retrySleep,
		updateTimeout: updateTimeout,
		upgrader: websocket.Upgrader{
			HandshakeTimeout: time.Second * 2,
			ReadBufferSize:   1024,
			Error: func(w http.ResponseWriter, r *http.Request, status int, reason error) {
				w.WriteHeader(status)
				_, err := w.Write([]byte(reason.Error()))
				if err != nil {
					klog.Errorf("failed to write http response, err: %v", err)
				}
			},
		},
	}
}

func (s *TunnelServer) installDefaultHandler() {
	ws := new(restful.WebService)
	ws.Path("/v1/kubeedge/connect")
	ws.Route(ws.GET("/").
		To(s.connect))
	s.container.Add(ws)
}

// 节点名是主键。多个现场可能使用相同的内网 IP，不能相互覆盖或串流。
func (s *TunnelServer) register(session *Session) {
	s.Lock()
	old := s.sessions[session.sessionID]
	if old != nil {
		s.removeLocked(old)
	}
	session.server = s
	s.sessions[session.sessionID] = session
	ip := session.internalIP
	if ip != "" {
		if s.byIP[ip] == nil {
			s.byIP[ip] = make(map[*Session]struct{})
		}
		s.byIP[ip][session] = struct{}{}
	}
	s.Unlock()
	// 旧连接退出时会再次注销，只能删除仍指向自身的索引。
	if old != nil && old != session {
		old.Close()
	}
}

func (s *TunnelServer) unregister(session *Session) {
	s.Lock()
	defer s.Unlock()
	s.removeLocked(session)
}

func (s *TunnelServer) removeLocked(session *Session) {
	if s.sessions[session.sessionID] == session {
		delete(s.sessions, session.sessionID)
	}
	ip := session.internalIP
	delete(s.byIP[ip], session)
	if len(s.byIP[ip]) == 0 {
		delete(s.byIP, ip)
	}
}

func (s *TunnelServer) getSession(key string) (*Session, bool) {
	s.Lock()
	defer s.Unlock()
	session := s.sessions[key]
	if session == nil && len(s.byIP[key]) == 1 {
		for candidate := range s.byIP[key] {
			session = candidate
		}
	}
	if session == nil || session.tunnelClosed.Load() || session.publishing.Load() {
		return nil, false
	}
	return session, true
}

func (s *TunnelServer) connect(r *restful.Request, w *restful.Response) {
	if s.isolated != nil && !s.isolated.verifiedTunnel(r.Request) {
		http.Error(w, "untrusted node or missing stream capabilities", http.StatusForbidden)
		return
	}
	hostNameOverride := r.HeaderParameter(stream.SessionKeyHostNameOverride)
	internalIP := r.HeaderParameter(stream.SessionKeyInternalIP)
	if internalIP == "" {
		internalIP, _, _ = net.SplitHostPort(r.Request.RemoteAddr)
	}
	con, err := s.upgrader.Upgrade(w, r.Request, nil)
	if err != nil {
		klog.Errorf("Failed to upgrade the HTTP server connection to the WebSocket protocol: %v", err)
		return
	}
	klog.Infof("get a new tunnel agent hostname %v, internalIP %v", hostNameOverride, internalIP)

	session := &Session{
		tunnel:          stream.NewDefaultTunnel(con),
		apiServerConn:   make(map[uint64]APIServerConnection),
		apiConnlock:     &sync.RWMutex{},
		sessionID:       hostNameOverride,
		portForward:     r.HeaderParameter(stream.SessionKeyPortForward) == "1",
		httpStatus:      r.HeaderParameter(stream.SessionKeyHTTPStatus) == "1",
		internalIP:      internalIP,
		gatewayVerified: s.probe != nil && hostNameOverride == s.probe.node && s.probe.verifiedTunnel(r.Request),
	}

	defer session.Close()
	// Install the ping handler before any Kubernetes call. Gorilla only
	// processes heartbeats while reading. Old clients may never send a ping.
	pong := con.PingHandler()
	con.SetPingHandler(func(data string) error {
		if err := con.SetReadDeadline(time.Now().Add(time.Minute)); err != nil {
			return err
		}
		return pong(data)
	})
	session.publishing.Store(s.isolated == nil)
	s.register(session)
	if s.isolated != nil {
		session.Serve()
		return
	}

	// A status update can take longer than the edge read deadline. Keep the
	// sole WebSocket reader running during API conflicts. A disconnect (or a
	// replacement session) stops retries, including an in-flight API call.
	ctx, cancel := context.WithCancel(r.Request.Context())
	defer cancel()
	go func() {
		defer cancel()
		session.Serve()
	}()
	if err := s.updateNodeKubeletEndpoint(ctx, hostNameOverride); err != nil {
		if ctx.Err() == nil {
			klog.Errorf("Cannot publish tunnel for %s: %v", hostNameOverride, err)
			_ = session.WriteMessageToTunnel(stream.NewMessage(0, stream.MessageTypeCloseConnect, []byte("cannot publish tunnel port")))
		}
		return
	}
	session.publishing.Store(false)
	klog.Infof("Tunnel published node=%s port=%d gateway=%t", hostNameOverride, s.tunnelPort, session.gatewayVerified)
	defer klog.Infof("Tunnel ended node=%s port=%d", hostNameOverride, s.tunnelPort)
	<-ctx.Done()
}

func (s *TunnelServer) Start() {
	s.installDefaultHandler()
	var data []byte
	var key []byte
	var cert []byte

	if streamconfig.Config.Ca != nil {
		data = streamconfig.Config.Ca
		klog.Info("Succeed in loading TunnelCA from local directory")
	} else {
		data = hubconfig.Config.Ca
		klog.Info("Succeed in loading TunnelCA from CloudHub")
	}

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(pem.EncodeToMemory(&pem.Block{Type: certutil.CertificateBlockType, Bytes: data}))

	if streamconfig.Config.Key != nil && streamconfig.Config.Cert != nil {
		cert = streamconfig.Config.Cert
		key = streamconfig.Config.Key
		klog.Info("Succeed in loading TunnelCert and Key from local directory")
	} else {
		cert = hubconfig.Config.Cert
		key = hubconfig.Config.Key
		klog.Info("Succeed in loading TunnelCert and Key from CloudHub")
	}

	certificate, err := tls.X509KeyPair(pem.EncodeToMemory(&pem.Block{Type: certutil.CertificateBlockType, Bytes: cert}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}))
	if err != nil {
		klog.Error("Failed to load TLSTunnelCert and Key")
		panic(err)
	}

	tunnelServer := &http.Server{
		Addr:    fmt.Sprintf(":%d", streamconfig.Config.TunnelPort),
		Handler: s.container,
		TLSConfig: &tls.Config{
			ClientCAs:    pool,
			Certificates: []tls.Certificate{certificate},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			MinVersion:   tls.VersionTLS12,
			CipherSuites: []uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256},
		},
	}
	klog.Infof("Prepare to start tunnel server ...")
	err = tunnelServer.ListenAndServeTLS("", "")
	if err != nil {
		klog.Exitf("Start tunnelServer error %v\n", err)
		return
	}
}

func (s *TunnelServer) updateNodeKubeletEndpoint(ctx context.Context, nodeName string) error {
	if s.kubeClient == nil {
		return fmt.Errorf("kubeclient is nil, cannot update node kubelet endpoint")
	}
	nodes := s.kubeClient.Nodes()
	var observed bool
	var uid types.UID
	var port int32
	err := wait.PollUntilContextTimeout(ctx, s.retrySleep, s.updateTimeout, true, func(ctx context.Context) (bool, error) {
		// Retry unrelated resourceVersion conflicts promptly. If ownership
		// moved while we were retrying, let the edge reconnect instead of
		// overwriting the newer replica's port with our stale value.
		var superseded bool
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			node, err := nodes.Get(ctx, nodeName, metav1.GetOptions{})
			if err != nil {
				return err
			}
			current := node.Status.DaemonEndpoints.KubeletEndpoint.Port
			if observed && (node.UID != uid || current != port) {
				superseded = true
				return fmt.Errorf("node identity or tunnel port changed during registration")
			}
			uid, port, observed = node.UID, current, true
			if current == int32(s.tunnelPort) {
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			node.Status.DaemonEndpoints.KubeletEndpoint.Port = int32(s.tunnelPort)
			_, err = nodes.UpdateStatus(ctx, node, metav1.UpdateOptions{})
			return err
		})
		if err == nil {
			return true, nil
		}
		if superseded || ctx.Err() != nil || apierrors.IsConflict(err) {
			return false, err
		}
		klog.Warningf("Retrying tunnel port %d for %s: %v", s.tunnelPort, nodeName, err)
		return false, nil
	})
	if err != nil {
		return fmt.Errorf("failed to Update KubeletEndpoint Port: %w", err)
	}
	return nil
}
