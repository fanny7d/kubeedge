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
	"fmt"
	"io"
	"net"
	"sync"

	"github.com/emicklei/go-restful"
	"k8s.io/klog/v2"

	"github.com/kubeedge/kubeedge/common/constants"
	"github.com/kubeedge/kubeedge/pkg/stream"
)

// ContainerLogsConnection indicates the containerlogs request initiated by kube-apiserver
type ContainerLogsConnection struct {
	// MessageID indicate the unique id to create his message
	MessageID    uint64
	ctx          context.Context
	r            *restful.Request
	flush        io.Writer
	onConnected  func()
	session      *Session
	edgePeerStop chan struct{}
	peerDoneOnce sync.Once
}

func (l *ContainerLogsConnection) String() string {
	return fmt.Sprintf("APIServer_LogsConnection MessageID %v", l.MessageID)
}

func (l *ContainerLogsConnection) WriteToAPIServer(p []byte) (n int, err error) {
	return l.flush.Write(p)
}

func (l *ContainerLogsConnection) SetMessageID(id uint64) {
	l.MessageID = id
}

func (l *ContainerLogsConnection) GetMessageID() uint64 {
	return l.MessageID
}

func (l *ContainerLogsConnection) SetEdgePeerDone() {
	// 正常结束和隧道断开可能同时到达，通知不能阻塞隧道读写。
	l.peerDoneOnce.Do(func() { close(l.edgePeerStop) })
}

func (l *ContainerLogsConnection) EdgePeerDone() chan struct{} {
	return l.edgePeerStop
}

func (l *ContainerLogsConnection) WriteToTunnel(m *stream.Message) error {
	return l.session.WriteMessageToTunnel(m)
}

func (l *ContainerLogsConnection) SendConnection() (stream.EdgedConnection, error) {
	connector := &stream.EdgedLogsConnection{
		MessID:       l.MessageID,
		ReportStatus: l.session.httpStatus,
		URL:          *l.r.Request.URL,
		Header:       l.r.Request.Header,
	}
	connector.URL.Scheme = httpScheme
	connector.URL.Host = net.JoinHostPort(defaultServerHost, fmt.Sprintf("%v", constants.ServerPort))
	m, err := connector.CreateConnectMessage()
	if err != nil {
		return nil, err
	}
	if err := l.WriteToTunnel(m); err != nil {
		klog.Errorf("%s write %s error %v", l.String(), connector.String(), err)
		return nil, err
	}
	return connector, nil
}

func (l *ContainerLogsConnection) Serve() error {
	return serveReadConnection(l.ctx, l.session, l, l.onConnected)
}

var _ APIServerConnection = &ContainerLogsConnection{}
