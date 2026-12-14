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

package stream

import (
	"io"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type SafeWriteTunneler interface {
	WriteMessage(message *Message) error
	WriteControl(messageType int, data []byte, deadline time.Time) error
	NextReader() (messageType int, r io.Reader, err error)
	io.Closer
}

type DefaultTunnel struct {
	lock *sync.Mutex
	con  *websocket.Conn
}

func (t *DefaultTunnel) WriteControl(messageType int, data []byte, deadline time.Time) error {
	// Gorilla 支持并发控制帧，Ping 不能排队等待阻塞的数据写入。
	return t.con.WriteControl(messageType, data, deadline)
}

func (t *DefaultTunnel) Close() error {
	return t.con.Close()
}

func (t *DefaultTunnel) NextReader() (messageType int, r io.Reader, err error) {
	return t.con.NextReader()
}

func (t *DefaultTunnel) WriteMessage(m *Message) error {
	t.lock.Lock()
	defer t.lock.Unlock()
	if err := t.con.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return err
	}
	return t.con.WriteMessage(websocket.TextMessage, m.Bytes())
}

func NewDefaultTunnel(con *websocket.Conn) *DefaultTunnel {
	return &DefaultTunnel{
		lock: &sync.Mutex{},
		con:  con,
	}
}

var _ SafeWriteTunneler = &DefaultTunnel{}
