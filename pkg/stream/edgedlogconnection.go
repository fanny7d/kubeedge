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
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
)

type EdgedLogsConnection struct {
	ReportStatus bool          `json:"reportStatus,omitempty"`
	ReadChan     chan *Message `json:"-"`
	Stop         chan struct{} `json:"-"`
	MessID       uint64        // message id
	URL          url.URL       `json:"url"`
	Header       http.Header   `json:"header"`
}

func (l *EdgedLogsConnection) GetMessageID() uint64 {
	return l.MessID
}

func (l *EdgedLogsConnection) CacheTunnelMessage(msg *Message) {
	l.ReadChan <- msg
}

func (l *EdgedLogsConnection) CloseReadChannel() {
	close(l.ReadChan)
}

func (l *EdgedLogsConnection) CleanChannel() {
	for {
		select {
		case <-l.Stop:
		default:
			return
		}
	}
}

func (l *EdgedLogsConnection) CreateConnectMessage() (*Message, error) {
	data, err := json.Marshal(l)
	if err != nil {
		return nil, err
	}
	return NewMessage(l.MessID, MessageTypeLogsConnect, data), nil
}

func (l *EdgedLogsConnection) String() string {
	return fmt.Sprintf("EDGE_LOGS_CONNECTOR Message MessageID %v", l.MessID)
}

func (l *EdgedLogsConnection) Serve(tunnel SafeWriteTunneler) error {
	return serveHTTP(tunnel, l.MessID, l.URL.String(), l.Header, l.ReportStatus, l.ReadChan)
}

var _ EdgedConnection = &EdgedLogsConnection{}
