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
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/emicklei/go-restful"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/klog/v2"

	"github.com/kubeedge/kubeedge/cloud/pkg/cloudstream/config"
	"github.com/kubeedge/kubeedge/pkg/stream/flushwriter"
)

type StreamServer struct {
	// nextMessageID indicates the next message id
	// it starts from 0 , when receive a new apiserver connection and then add 1
	nextMessageID    uint64
	container        *restful.Container
	tunnel           *TunnelServer
	peerTransport    http.RoundTripper
	forwardTransport http.RoundTripper
	forwardAuth      portForwardAuth
	streamPort       int
}

func newStreamServer(t *TunnelServer) *StreamServer {
	return &StreamServer{
		container: restful.NewContainer(),
		tunnel:    t,
	}
}

func (s *StreamServer) installDebugHandler() {
	ws := new(restful.WebService)
	ws.Path("/containerLogs")
	ws.Route(ws.GET("/{podNamespace}/{podID}/{containerName}").
		To(s.getContainerLogs))
	s.container.Add(ws)

	ws = new(restful.WebService)
	ws.Path("/portForward")
	for _, path := range []string{"/{podNamespace}/{podID}", "/{podNamespace}/{podID}/{uid}"} {
		ws.Route(ws.GET(path).To(s.getPortForward))
		ws.Route(ws.POST(path).To(s.getPortForward))
	}
	s.container.Add(ws)

	ws = new(restful.WebService)
	ws.Path("/exec")

	ws.Route(ws.GET("/{podNamespace}/{podID}/{containerName}").
		To(s.getExec))
	ws.Route(ws.POST("/{podNamespace}/{podID}/{containerName}").
		To(s.getExec))
	ws.Route(ws.GET("/{podNamespace}/{podID}/{uid}/{containerName}").
		To(s.getExec))
	ws.Route(ws.POST("/{podNamespace}/{podID}/{uid}/{containerName}").
		To(s.getExec))
	s.container.Add(ws)

	ws = new(restful.WebService)
	ws.Path("/attach")
	ws.Route(ws.GET("/{podNamespace}/{podID}/{containerName}").
		To(s.getAttach))
	ws.Route(ws.POST("/{podNamespace}/{podID}/{containerName}").
		To(s.getAttach))
	ws.Route(ws.GET("/{podNamespace}/{podID}/{uid}/{containerName}").
		To(s.getAttach))
	ws.Route(ws.POST("/{podNamespace}/{podID}/{uid}/{containerName}").
		To(s.getAttach))
	s.container.Add(ws)

	ws = new(restful.WebService)
	ws.Path("/stats")
	ws.Route(ws.GET("").
		To(s.getMetrics))
	ws.Route(ws.GET("/summary").
		To(s.getMetrics))
	ws.Route(ws.GET("/container").
		To(s.getMetrics))
	ws.Route(ws.GET("/{podName}/{containerName}").
		To(s.getMetrics))
	ws.Route(ws.GET("/{namespace}/{podName}/{uid}/{containerName}").
		To(s.getMetrics))
	s.container.Add(ws)

	// metrics api is widely used for Prometheus
	ws = new(restful.WebService)
	ws.Path("/metrics")
	ws.Route(ws.GET("").
		To(s.getMetrics))
	ws.Route(ws.GET("/cadvisor").
		To(s.getMetrics))
	ws.Route(ws.GET("/probes").
		To(s.getMetrics))
	ws.Route(ws.GET("/resource").
		To(s.getMetrics))
	s.container.Add(ws)
}

func (s *StreamServer) getContainerLogs(r *restful.Request, w *restful.Response) {
	node, err := s.getSessionKey(r.Request)
	if err != nil {
		if apierrors.IsNotFound(err) {
			http.Error(w, "pod not found", http.StatusNotFound)
			return
		}
		klog.Errorf("Cannot locate pod for logs: %v", err)
		http.Error(w, "cannot resolve pod node", http.StatusInternalServerError)
		return
	}
	s.serveRead(r, w, node, true)
}

func (s *StreamServer) getMetrics(r *restful.Request, w *restful.Response) {
	key, _, err := net.SplitHostPort(r.Request.Host)
	if err != nil {
		key = strings.Trim(r.Request.Host, "[]")
	}
	if uri := r.Request.Header.Get("X-Forwarded-Uri"); strings.HasPrefix(uri, "/api/v1/nodes/") {
		parts := strings.Split(uri, "/")
		if len(parts) > 6 && parts[4] != "" {
			key = parts[4]
		}
	}
	s.serveRead(r, w, key, false)
}

type readResponse struct {
	response      http.ResponseWriter
	requireStatus bool
	pendingOK     bool
	firstReply    *time.Timer
	writer        io.Writer
	started       bool
	follow        http.Flusher
}

func (out *readResponse) start(code int) {
	if out.firstReply != nil {
		out.firstReply.Stop()
	}
	out.started = true
	out.response.WriteHeader(code)
	if out.follow != nil {
		out.follow.Flush()
	}
}

func (out *readResponse) writeStatus(data []byte) error {
	code, err := strconv.Atoi(string(data))
	if out.started || out.pendingOK || len(data) != 3 || err != nil || code < 200 || code > 599 {
		return errors.New("invalid or duplicate HTTP status from edge")
	}
	// 普通 200 仍需等到首段数据或正常 EOF，避免状态帧后断线产生假成功。
	if code == http.StatusOK && out.follow == nil {
		out.pendingOK = true
		return nil
	}
	out.start(code)
	return nil
}

func (out *readResponse) Write(data []byte) (int, error) {
	if !out.started {
		if out.requireStatus && !out.pendingOK {
			return 0, errors.New("missing HTTP status before data")
		}
		if out.firstReply != nil {
			out.firstReply.Stop()
		}
		out.started = true
	}
	return out.writer.Write(data)
}

func (s *StreamServer) serveRead(r *restful.Request, w *restful.Response, key string, logs bool) {
	req := r.Request
	forwarded := req.Header.Get(peerHeader) != ""
	if forwarded {
		// 在滚动升级期间区分已修复的副本，不把内部标记转发给 EdgeCore。
		req.Header.Del(peerHeader)
		w.Header().Set(peerHeader, "1")
	}
	out := &readResponse{writer: w.ResponseWriter, response: w.ResponseWriter}
	if logs {
		out.writer = flushwriter.Wrap(w.ResponseWriter)
		if req.URL.Query().Get("follow") == "true" {
			out.follow, _ = w.ResponseWriter.(http.Flusher)
		}
	}

	// 新版等待 Edged 的真实状态，旧版沿用首段数据或正常 EOF。注销后检查 started，
	// 与 Session.ProxyTunnelMessageToApiserver 的读锁同步，避免并发写响应。
	session, ok := s.requestSession(req, key)
	err := errTunnelClosed
	if ok {
		err = s.readLocal(session, r, out, logs)
	}
	if err == nil || out.started || req.Context().Err() != nil {
		return
	}

	if !forwarded && req.Context().Value(gatewaySessionKey{}) == nil && s.forwardRead(w.ResponseWriter, req, key, logs, out) {
		return
	}
	status := http.StatusServiceUnavailable
	if errors.Is(err, context.Canceled) {
		status = http.StatusGatewayTimeout
	} else if !errors.Is(err, errTunnelClosed) {
		status = http.StatusBadGateway
	}
	klog.V(2).Infof("CloudStream read unavailable for %s: %v", key, err)
	http.Error(w, http.StatusText(status), status)
}

func (s *StreamServer) readLocal(session *Session, r *restful.Request, out *readResponse, logs bool) error {
	// 旧 EdgeCore 在本地拨号失败时可能不会发回任何帧。首个响应后解除时限。
	ctx, cancel := context.WithCancel(r.Request.Context())
	defer cancel()
	out.firstReply = time.AfterFunc(11*time.Second, cancel)
	defer out.firstReply.Stop()
	out.requireStatus = session.httpStatus
	var conn APIServerConnection
	if logs {
		var connected func()
		if out.follow != nil && !session.httpStatus {
			// 静默容器没有首行可等。发送成功后再刷新响应头，与隧道写数据互斥。
			connected = func() {
				session.apiConnlock.Lock()
				defer session.apiConnlock.Unlock()
				if !session.tunnelClosed.Load() && !out.started {
					out.start(http.StatusOK)
				}
			}
		}
		conn = &ContainerLogsConnection{
			onConnected:  connected,
			r:            r,
			flush:        out,
			session:      session,
			ctx:          ctx,
			edgePeerStop: make(chan struct{}),
		}
	} else {
		conn = &ContainerMetricsConnection{
			r:            r,
			writer:       out,
			session:      session,
			ctx:          ctx,
			edgePeerStop: make(chan struct{}),
		}
	}
	if _, err := session.AddAPIServerConnection(s, conn); err != nil {
		return err
	}
	err := conn.Serve()
	session.DeleteAPIServerConnection(conn)
	if err == nil && session.httpStatus && !out.started && !out.pendingOK {
		return errors.New("edge closed without HTTP status")
	}
	return err
}

func (s *StreamServer) getExec(request *restful.Request, response *restful.Response) {
	var err error
	var hijacked bool
	defer func() {
		if err != nil {
			if !hijacked {
				response.WriteHeader(http.StatusInternalServerError)
			}
			klog.Errorf("Failed to get exec, err: %v", err)
		}
	}()

	sessionKey, err := s.getSessionKey(request.Request)
	if err != nil {
		err = fmt.Errorf("can not get session key: %v", err)
		return
	}
	session, ok := s.requestSession(request.Request, sessionKey)
	if !ok {
		err = fmt.Errorf("exec: can not find %v session ", sessionKey)
		return
	}

	if !httpstream.IsUpgradeRequest(request.Request) {
		err = fmt.Errorf("request was not an upgrade")
		return
	}

	// Once the connection is hijacked, the ErrorResponder will no longer work, so
	// hijacking should be the last step in the upgrade.
	requestHijacker, ok := response.ResponseWriter.(http.Hijacker)
	if !ok {
		klog.V(6).Infof("Unable to hijack response writer: %T", response.ResponseWriter)
		err = fmt.Errorf("request connection cannot be hijacked: %T", response.ResponseWriter)
		return
	}

	requestHijackedConn, _, err := requestHijacker.Hijack()
	if err != nil {
		klog.V(6).Infof("Unable to hijack response: %v", err)
		err = fmt.Errorf("error hijacking connection: %v", err)
		return
	}
	hijacked = true
	defer requestHijackedConn.Close()

	execConnection, err := session.AddAPIServerConnection(s, &ContainerExecConnection{
		r:            request,
		Conn:         requestHijackedConn,
		session:      session,
		ctx:          request.Request.Context(),
		edgePeerStop: make(chan struct{}, 2),
		closeChan:    make(chan bool),
	})

	if err != nil {
		err = fmt.Errorf("add apiServer exec connection into %s error %v", session.String(), err)
		return
	}

	defer session.DeleteAPIServerConnection(execConnection)

	if err = execConnection.Serve(); err != nil {
		err = fmt.Errorf("apiconnection Serve %s in %s error %v",
			execConnection.String(), session.String(), err)
		return
	}
}

func (s *StreamServer) getAttach(request *restful.Request, response *restful.Response) {
	var err error
	var hijacked bool
	defer func() {
		if err != nil {
			if !hijacked {
				response.WriteHeader(http.StatusInternalServerError)
			}
			klog.Errorf("Failed to get attach, err: %v", err)
		}
	}()

	sessionKey, err := s.getSessionKey(request.Request)
	if err != nil {
		err = fmt.Errorf("can not get session key: %v", err)
		return
	}
	session, ok := s.requestSession(request.Request, sessionKey)
	if !ok {
		err = fmt.Errorf("attach: can not find %v session ", sessionKey)
		return
	}

	if !httpstream.IsUpgradeRequest(request.Request) {
		err = fmt.Errorf("request was not an upgrade")
		return
	}

	// Once the connection is hijacked, the ErrorResponder will no longer work, so
	// hijacking should be the last step in the upgrade.
	requestHijacker, ok := response.ResponseWriter.(http.Hijacker)
	if !ok {
		klog.V(6).Infof("Unable to hijack response writer: %T", response.ResponseWriter)
		err = fmt.Errorf("request connection cannot be hijacked: %T", response.ResponseWriter)
		return
	}

	requestHijackedConn, _, err := requestHijacker.Hijack()
	if err != nil {
		klog.V(6).Infof("Unable to hijack response: %v", err)
		err = fmt.Errorf("error hijacking connection: %v", err)
		return
	}
	hijacked = true
	defer requestHijackedConn.Close()

	attachConnection, err := session.AddAPIServerConnection(s, &ContainerAttachConnection{
		r:            request,
		Conn:         requestHijackedConn,
		session:      session,
		ctx:          request.Request.Context(),
		edgePeerStop: make(chan struct{}, 2),
		closeChan:    make(chan bool),
	})

	if err != nil {
		err = fmt.Errorf("add apiServer attach connection into %s error %v", session.String(), err)
		return
	}

	defer session.DeleteAPIServerConnection(attachConnection)

	if err = attachConnection.Serve(); err != nil {
		err = fmt.Errorf("apiconnection Serve %s in %s error %v",
			attachConnection.String(), session.String(), err)
		return
	}
}

func (s *StreamServer) getSessionKey(req *http.Request) (string, error) {
	urlPath := req.URL.Path
	// extract pod namespace and pod name from request
	meta := strings.Split(urlPath, "/")
	if len(meta) < 4 {
		return "", fmt.Errorf("can not get pod name from url path: %s", urlPath)
	}
	namespaceName := meta[2]
	podName := meta[3]

	kubeClient := s.tunnel.kubeClient
	if kubeClient == nil {
		return "", fmt.Errorf("can not get kube client")
	}

	pod, err := kubeClient.Pods(namespaceName).Get(req.Context(), podName, v1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get pod %s/%s failed: %w", namespaceName, podName, err)
	}
	if b := s.tunnel.probe; b != nil {
		_, bound := req.Context().Value(gatewaySessionKey{}).(*Session)
		if (bound && !b.matches(pod)) || (!bound && namespaceName == b.ns && podName == b.pod) {
			return "", fmt.Errorf("gateway binding mismatch")
		}
	}
	if s.tunnel.isolated != nil && !s.tunnel.isolated.matches(pod) {
		return "", fmt.Errorf("stale isolated Pod binding")
	}
	return pod.Spec.NodeName, nil
}

func (s *StreamServer) Start() {
	s.installDebugHandler()

	pool := x509.NewCertPool()
	data, err := os.ReadFile(config.Config.TLSStreamCAFile)
	if err != nil {
		klog.Exitf("Read tls stream ca file error %v", err)
		return
	}
	pool.AppendCertsFromPEM(data)
	s.streamPort = int(config.Config.StreamPort)
	s.peerTransport = newPeerTransport(pool)

	clientCAs := s.configurePortForward(pool, config.Config.TLSStreamCertFile, config.Config.TLSStreamPrivateKeyFile)
	handler, err := s.sharedHandler(clientCAs, os.Getenv("KUBEEDGE_STREAM_GATEWAY_CA"))
	if err != nil {
		klog.Exitf("CloudStream gateway: %v", err)
		return
	}
	startK3s(s)
	streamServer := &http.Server{
		Addr:    fmt.Sprintf(":%d", config.Config.StreamPort),
		Handler: handler,
		TLSConfig: &tls.Config{
			ClientCAs: clientCAs,
			// Populate PeerCertificates in requests, but don't reject connections without verified certificates
			ClientAuth: tls.RequestClientCert,
			MinVersion: tls.VersionTLS12,
		},
	}
	klog.Infof("Prepare to start stream server ...")
	err = streamServer.ListenAndServeTLS(config.Config.TLSStreamCertFile, config.Config.TLSStreamPrivateKeyFile)
	if err != nil {
		klog.Exitf("Start stream server error %v\n", err)
		return
	}
}
