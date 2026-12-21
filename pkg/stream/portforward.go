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

package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/kubeedge/kubeedge/common/constants"
)

// The first DATA frame contains the upgrade result. All subsequent frames
// are opaque SPDY or WebSocket bytes, including multiplexed connections.
type PortForwardReply struct {
	Status int
	Header http.Header
}

type EdgedPortForwardConnection struct {
	MessID                 uint64
	Method, Path, RawQuery string
	Header                 http.Header
	ReadChan               chan *Message `json:"-"`
	Stop                   chan struct{} `json:"-"`
}

func (e *EdgedPortForwardConnection) String() string {
	return fmt.Sprintf("Edge_PortForward %d", e.MessID)
}

func (e *EdgedPortForwardConnection) GetMessageID() uint64          { return e.MessID }
func (e *EdgedPortForwardConnection) CacheTunnelMessage(m *Message) { e.ReadChan <- m }
func (e *EdgedPortForwardConnection) CloseReadChannel()             { close(e.ReadChan) }
func (e *EdgedPortForwardConnection) CleanChannel() {
	select {
	case <-e.Stop:
	default:
	}
}

func (e *EdgedPortForwardConnection) CreateConnectMessage() (*Message, error) {
	data, err := json.Marshal(e)
	if err != nil {
		return nil, err
	}
	return NewMessage(e.MessID, MessageTypePortForwardConnect, data), nil
}

// Only forward upgrade negotiation headers, never credentials or proxy headers.
func PortForwardHeaders(src http.Header) http.Header {
	out := make(http.Header)
	for _, key := range []string{"Upgrade", "X-Stream-Protocol-Version", "Sec-WebSocket-Key", "Sec-WebSocket-Version", "Sec-WebSocket-Protocol", "Sec-WebSocket-Accept"} {
		for _, v := range src.Values(key) {
			out.Add(key, v)
		}
	}
	out.Set("Connection", "Upgrade")
	return out
}

func (e *EdgedPortForwardConnection) Valid() bool {
	parts := strings.Split(e.Path, "/")
	if (len(parts) != 4 && len(parts) != 5) || parts[0] != "" || parts[1] != "portForward" ||
		len(validation.IsDNS1123Label(parts[2])) != 0 || len(validation.IsDNS1123Subdomain(parts[3])) != 0 ||
		(len(parts) == 5 && len(validation.IsDNS1123Label(parts[4])) != 0) {
		return false
	}
	upgrade := e.Header.Get("Upgrade")
	return (e.Method == http.MethodGet || e.Method == http.MethodPost) &&
		httpstream.IsUpgradeRequest(&http.Request{Header: e.Header}) &&
		(strings.EqualFold(upgrade, "SPDY/3.1") || strings.EqualFold(upgrade, "websocket"))
}

func (e *EdgedPortForwardConnection) Serve(t SafeWriteTunneler) error {
	return e.serve(t, edgedTransport)
}

func (e *EdgedPortForwardConnection) serve(t SafeWriteTunneler, transport http.RoundTripper) error {
	defer func() { _ = t.WriteMessage(NewMessage(e.MessID, MessageTypeRemoveConnect, nil)) }()
	if !e.Valid() {
		return errors.New("invalid port forward request")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-e.Stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	// The destination is local and fixed. Edged resolves the Pod UID and
	// delegates port multiplexing and sandbox selection to the CRI runtime.
	u := url.URL{Scheme: "http", Host: fmt.Sprintf("127.0.0.1:%d", constants.ServerPort), Path: e.Path, RawQuery: e.RawQuery}
	req, err := http.NewRequestWithContext(ctx, e.Method, u.String(), nil)
	if err != nil {
		return err
	}
	req.Header = PortForwardHeaders(e.Header)
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	reply := PortForwardReply{Status: resp.StatusCode}
	if resp.StatusCode == http.StatusSwitchingProtocols {
		reply.Header = PortForwardHeaders(resp.Header)
	}
	data, err := json.Marshal(reply)
	if err != nil {
		return err
	}
	if err = t.WriteMessage(NewMessage(e.MessID, MessageTypeData, data)); err != nil {
		return err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		return nil
	}
	conn, ok := resp.Body.(io.ReadWriteCloser)
	if !ok {
		return errors.New("edged did not provide a duplex stream")
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	go func() {
		defer cancel()
		for {
			select {
			case <-ctx.Done():
				return
			case m, ok := <-e.ReadChan:
				if !ok || m.MessageType != MessageTypeData {
					return
				}
				if _, err := conn.Write(m.Data); err != nil {
					return
				}
			}
		}
	}()
	buf := make([]byte, 32*1024)
	for {
		n, err := conn.Read(buf)
		if n > 0 {
			if sendErr := t.WriteMessage(NewMessage(e.MessID, MessageTypeData, buf[:n])); sendErr != nil {
				return sendErr
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) || ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}
