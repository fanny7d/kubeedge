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
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/gorilla/websocket"
	"k8s.io/klog/v2"

	"github.com/kubeedge/kubeedge/pkg/stream"
)

// Session indicates one tunnel connection (default websocket) from edgecore
// And multiple kube-apiserver initiated requests to this edgecore
type Session struct {
	// sessionID indicates the unique id of session
	sessionID       string
	internalIP      string
	httpStatus      bool
	gatewayVerified bool
	portForward     bool
	server          *TunnelServer

	// tunnel indicates  a tunnel connection between edgecore and cloudcore
	// default is websocket
	tunnel stream.SafeWriteTunneler
	// tunnelClosed indicates whether tunnel closed
	tunnelClosed atomic.Bool
	// While publishing the port we must read control frames, but this
	// session is not yet a route for API requests.
	publishing atomic.Bool

	// apiServerConn indicates a connection request made by multiple apiserver to one edgecore
	apiServerConn map[uint64]APIServerConnection
	apiConnlock   *sync.RWMutex
}

func (s *Session) WriteMessageToTunnel(m *stream.Message) error {
	if s.tunnelClosed.Load() {
		return errTunnelClosed
	}
	err := s.tunnel.WriteMessage(m)
	// WebSocket 写入失败后不能继续复用，立即撤销索引，唤醒同隧道的请求。
	if err != nil && s.server != nil {
		s.Close()
	}
	return err
}

func (s *Session) Close() {
	if s.tunnelClosed.Swap(true) {
		return
	}
	if s.server != nil {
		s.server.unregister(s)
	}
	s.tunnel.Close()

	// 锁外通知，避免请求退出时反向等待 DeleteAPIServerConnection。
	s.apiConnlock.Lock()
	conns := s.apiServerConn
	s.apiServerConn = nil
	s.apiConnlock.Unlock()
	for _, c := range conns {
		c.SetEdgePeerDone()
	}
}

// Serve read tunnel message ,and write to specific apiserver connection
func (s *Session) Serve() {
	defer s.Close()

	for {
		t, r, err := s.tunnel.NextReader()
		if err != nil {
			klog.Errorf("get %v reader error %v", s.String(), err)
			return
		}
		if t != websocket.TextMessage {
			klog.Errorf("Websocket message type must be %v type", websocket.TextMessage)
			return
		}
		message, err := stream.ReadMessageFromTunnel(r)
		if err != nil {
			klog.Errorf("Read message from tunnel %v error %v", s.String(), err)
			return
		}

		if err := s.ProxyTunnelMessageToApiserver(message); err != nil {
			klog.Errorf("Proxy tunnel message [%s] to kube-apiserver error %v", message.String(), err)
			continue
		}
	}
}

func (s *Session) ProxyTunnelMessageToApiserver(message *stream.Message) error {
	s.apiConnlock.RLock()
	defer s.apiConnlock.RUnlock()
	kubeCon, ok := s.apiServerConn[message.ConnectID]
	if !ok {
		// A cancelled request may already be unregistered when the edge
		// acknowledges its close. REMOVE is idempotent, DATA is not.
		if message.MessageType == stream.MessageTypeRemoveConnect {
			return nil
		}
		return fmt.Errorf("can not find apiServer connection id %v in %v",
			message.ConnectID, s.String())
	}
	switch message.MessageType {
	case stream.MessageTypeRemoveConnect:
		klog.V(6).Infof("delete connection %v from %v", message.ConnectID, s.String())
		kubeCon.SetEdgePeerDone()
	case stream.MessageTypeHTTPStatus:
		// 仅允许已协商的日志、指标连接写回一次最终 HTTP 状态。
		var out *readResponse
		switch c := kubeCon.(type) {
		case *ContainerLogsConnection:
			out, _ = c.flush.(*readResponse)
		case *ContainerMetricsConnection:
			out, _ = c.writer.(*readResponse)
		}
		if !s.httpStatus || out == nil {
			return fmt.Errorf("unexpected status for %s", kubeCon)
		}
		return out.writeStatus(message.Data)
	case stream.MessageTypeData:
		for i := 0; i < len(message.Data); {
			n, err := kubeCon.WriteToAPIServer(message.Data[i:])
			if err != nil {
				return err
			}
			i += n
		}
	default:
	}
	return nil
}

func (s *Session) String() string {
	return fmt.Sprintf("Tunnel session [%v]", s.sessionID)
}

func (s *Session) AddAPIServerConnection(ss *StreamServer, connection APIServerConnection) (APIServerConnection, error) {
	id := atomic.AddUint64(&(ss.nextMessageID), 1)

	s.apiConnlock.Lock()
	defer s.apiConnlock.Unlock()

	if s.tunnelClosed.Load() {
		return nil, fmt.Errorf("%s: %w", s.String(), errTunnelClosed)
	}
	connection.SetMessageID(id)
	s.apiServerConn[id] = connection
	klog.Infof("Add a new apiserver connection %s in to %s", connection.String(), s.String())
	return connection, nil
}

func (s *Session) DeleteAPIServerConnection(con APIServerConnection) {
	s.apiConnlock.Lock()
	delete(s.apiServerConn, con.GetMessageID())
	// Other operations do not affect the release of the lock,
	// but will increase the lock holding time,
	// so the lock needs to be released in advance.
	s.apiConnlock.Unlock()
	klog.Infof("Delete a apiserver connection %s from %s", con.String(), s.String())
}
