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

type EdgedMetricsConnection struct {
	ReportStatus bool          `json:"reportStatus,omitempty"`
	ReadChan     chan *Message `json:"-"`
	Stop         chan struct{} `json:"-"`
	MessID       uint64        // message id
	URL          url.URL       `json:"url"`
	Header       http.Header   `json:"header"`
}

func (ms *EdgedMetricsConnection) GetMessageID() uint64 {
	return ms.MessID
}

func (ms *EdgedMetricsConnection) CacheTunnelMessage(msg *Message) {
	ms.ReadChan <- msg
}

func (ms *EdgedMetricsConnection) CloseReadChannel() {
	close(ms.ReadChan)
}

func (ms *EdgedMetricsConnection) CleanChannel() {
	for {
		select {
		case <-ms.Stop:
		default:
			return
		}
	}
}

func (ms *EdgedMetricsConnection) CreateConnectMessage() (*Message, error) {
	data, err := json.Marshal(ms)
	if err != nil {
		return nil, err
	}
	return NewMessage(ms.MessID, MessageTypeMetricConnect, data), nil
}

func (ms *EdgedMetricsConnection) String() string {
	return fmt.Sprintf("EDGE_METRICS_CONNECTOR Message MessageID %v", ms.MessID)
}

func (ms *EdgedMetricsConnection) Serve(tunnel SafeWriteTunneler) error {
	return serveHTTP(tunnel, ms.MessID, ms.URL.String(), ms.Header, ms.ReportStatus, ms.ReadChan)
}

var _ EdgedConnection = &EdgedMetricsConnection{}
