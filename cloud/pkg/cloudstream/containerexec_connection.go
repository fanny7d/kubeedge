/*
Copyright 2024 The KubeEdge Authors.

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
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/emicklei/go-restful"
	"k8s.io/klog/v2"

	"github.com/kubeedge/kubeedge/common/constants"
	"github.com/kubeedge/kubeedge/pkg/stream"
)

// ContainerExecConnection indicates the container exec request initiated by kube-apiserver
type ContainerExecConnection struct {
	MessageID    uint64
	ctx          context.Context
	r            *restful.Request
	Conn         net.Conn
	session      *Session
	edgePeerStop chan struct{}
	closeChan    chan bool
}

func (c *ContainerExecConnection) String() string {
	return fmt.Sprintf("APIServer_ExecConnection MessageID %v", c.MessageID)
}

func (c *ContainerExecConnection) WriteToAPIServer(p []byte) (n int, err error) {
	return c.Conn.Write(p)
}

func (c *ContainerExecConnection) SetMessageID(id uint64) {
	c.MessageID = id
}

func (c *ContainerExecConnection) GetMessageID() uint64 {
	return c.MessageID
}

func (c *ContainerExecConnection) SetEdgePeerDone() {
	select {
	case <-c.closeChan:
		return
	case c.EdgePeerDone() <- struct{}{}:
		if c.Conn != nil {
			_ = c.Conn.SetReadDeadline(time.Now())
		}
		klog.V(6).Infof("success send channel deleting connection with messageID %v", c.MessageID)
	}
}

func (c *ContainerExecConnection) EdgePeerDone() chan struct{} {
	return c.edgePeerStop
}

func (c *ContainerExecConnection) WriteToTunnel(m *stream.Message) error {
	return c.session.WriteMessageToTunnel(m)
}

func (c *ContainerExecConnection) SendConnection() (stream.EdgedConnection, error) {
	connector := &stream.EdgedExecConnection{
		MessID: c.MessageID,
		Method: c.r.Request.Method,
		URL:    *c.r.Request.URL,
		Header: c.r.Request.Header,
	}
	connector.URL.Scheme = httpScheme
	connector.URL.Host = net.JoinHostPort(defaultServerHost, fmt.Sprintf("%v", constants.ServerPort))
	m, err := connector.CreateConnectMessage()
	if err != nil {
		return nil, err
	}
	if err := c.WriteToTunnel(m); err != nil {
		klog.Errorf("%s failed to create exec connection: %s, err: %v", c.String(), connector.String(), err)
		return nil, err
	}
	return connector, nil
}

func (c *ContainerExecConnection) Serve() error {
	defer func() {
		close(c.closeChan)
		klog.V(6).Infof("%s stop successfully", c.String())
	}()

	connector, err := c.SendConnection()
	if err != nil {
		klog.Errorf("%s send %s info error %v", c.String(), stream.MessageTypeExecConnect, err)
		return err
	}

	sendCloseMessage := func() {
		msg := stream.NewMessage(c.MessageID, stream.MessageTypeRemoveConnect, nil)
		for retry := 0; retry < 3; retry++ {
			if err := c.WriteToTunnel(msg); err == nil {
				klog.V(6).Infof("%s send close message to edge successfully", c.String())
				return
			}
			klog.Warningf("%v failed send %s message to edge, err: %v", c, msg.MessageType, err)
		}
		klog.Errorf("max retry count reached when send %s message to edge", msg.MessageType)
	}

	// A hijacked connection can block in Read until the remote stream ends.
	stop := context.AfterFunc(c.ctx, func() { _ = c.Conn.SetReadDeadline(time.Now()) })
	defer stop()
	var data [4096]byte
	for {
		select {
		case <-c.ctx.Done():
			sendCloseMessage()
			return nil
		case <-c.EdgePeerDone():
			return fmt.Errorf("%s find edge peer done, so stop exec connection", c.String())
		default:
		}
		n, readErr := c.Conn.Read(data[:])
		if n > 0 {
			if err := c.WriteToTunnel(stream.NewMessage(connector.GetMessageID(), stream.MessageTypeData, data[:n])); err != nil {
				return err
			}
		}
		if readErr != nil {
			select {
			case <-c.EdgePeerDone():
				return nil
			default:
			}
			sendCloseMessage()
			if errors.Is(readErr, io.EOF) || c.ctx.Err() != nil {
				return nil
			}
			return readErr
		}
	}
}

var _ APIServerConnection = &ContainerExecConnection{}
