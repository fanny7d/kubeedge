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

package edgestream

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"k8s.io/klog/v2"

	"github.com/kubeedge/kubeedge/pkg/stream"
)

type localConnection struct {
	inbox chan *stream.Message
	stop  chan struct{}
}

type TunnelSession struct {
	Tunnel    stream.SafeWriteTunneler
	mu        sync.Mutex
	closed    bool
	localCons map[uint64]*localConnection
}

func NewTunnelSession(c *websocket.Conn) *TunnelSession {
	// 半开连接没有读错误，依靠 Pong 续期来触发重连。
	renew := func(string) error { return c.SetReadDeadline(time.Now().Add(45 * time.Second)) }
	_ = renew("")
	c.SetPongHandler(renew)
	return &TunnelSession{Tunnel: stream.NewDefaultTunnel(c), localCons: make(map[uint64]*localConnection)}
}

// 先注册再异步请求 Edged，避免紧随创建帧的取消或输入被丢弃。
func (s *TunnelSession) startConnection(m *stream.Message) error {
	c := &localConnection{inbox: make(chan *stream.Message, 128), stop: make(chan struct{}, 2)}
	var con stream.EdgedConnection
	switch m.MessageType {
	case stream.MessageTypeLogsConnect:
		con = &stream.EdgedLogsConnection{ReadChan: c.inbox, Stop: c.stop}
	case stream.MessageTypeMetricConnect:
		con = &stream.EdgedMetricsConnection{ReadChan: c.inbox, Stop: c.stop}
	case stream.MessageTypePortForwardConnect:
		con = &stream.EdgedPortForwardConnection{ReadChan: c.inbox, Stop: c.stop}
	case stream.MessageTypeExecConnect:
		con = &stream.EdgedExecConnection{ReadChan: c.inbox, Stop: c.stop}
	case stream.MessageTypeAttachConnect:
		con = &stream.EdgedAttachConnection{ReadChan: c.inbox, Stop: c.stop}
	default:
		return fmt.Errorf("unknown connection type %v", m.MessageType)
	}
	if err := json.Unmarshal(m.Data, con); err != nil {
		return err
	}
	if con.GetMessageID() != m.ConnectID {
		return fmt.Errorf("connection ID mismatch for %d", m.ConnectID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.localCons[m.ConnectID] != nil {
		return fmt.Errorf("cannot register connection %d", m.ConnectID)
	}
	s.localCons[m.ConnectID] = c
	go func() {
		defer s.DeleteLocalConnection(m.ConnectID)
		if err := con.Serve(s.Tunnel); err != nil {
			klog.Errorf("Serve %s: %v", m, err)
		}
	}()
	return nil
}

func (s *TunnelSession) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	for id := range s.localCons {
		s.removeLocked(id)
	}
	s.mu.Unlock()
	s.Tunnel.Close()
}

func (s *TunnelSession) WriteToLocalConnection(m *stream.Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.localCons[m.ConnectID]
	if c == nil {
		return
	}
	if m.MessageType == stream.MessageTypeRemoveConnect {
		s.removeLocked(m.ConnectID)
		return
	}
	// 发送与关闭共用锁，单个堵塞的 exec 连接不能拖住整条隧道。
	select {
	case c.inbox <- m:
	default:
		klog.Warningf("closing stalled connection %d", m.ConnectID)
		s.removeLocked(m.ConnectID)
	}
}

func (s *TunnelSession) DeleteLocalConnection(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeLocked(id)
}

func (s *TunnelSession) removeLocked(id uint64) {
	if c := s.localCons[id]; c != nil {
		delete(s.localCons, id)
		close(c.inbox)
		// HTTP 请求监听 inbox 关闭，exec/attach 等待 stop 并关闭本地连接。
		select {
		case c.stop <- struct{}{}:
		default:
		}
	}
}

func (s *TunnelSession) startPing(ctx context.Context) {
	t := time.NewTicker(time.Second * 5)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			err := s.Tunnel.WriteControl(websocket.PingMessage, []byte("ping you"), time.Now().Add(time.Second))
			if err != nil {
				klog.Errorf("write ping message error %v", err)
				s.Close()
				return
			}
		}
	}
}

func (s *TunnelSession) Serve() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		s.Close()
		klog.Info("Close tunnel session successfully")
	}()

	go s.startPing(ctx)

	for {
		_, r, err := s.Tunnel.NextReader()
		if err != nil {
			klog.Errorf("Read Message error %v", err)
			return err
		}

		mess, err := stream.ReadMessageFromTunnel(r)
		if err != nil {
			klog.Errorf("Get tunnel Message error %v", err)
			return err
		}

		if mess.MessageType == stream.MessageTypeCloseConnect {
			return fmt.Errorf("close tunnel stream connection, error:%s", string(mess.Data))
		}

		switch mess.MessageType {
		case stream.MessageTypeData, stream.MessageTypeRemoveConnect:
			s.WriteToLocalConnection(mess)
		default:
			if err := s.startConnection(mess); err != nil {
				return err
			}
		}
	}
}
