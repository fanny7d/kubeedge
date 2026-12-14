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
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"
)

// 只限制连接和首部等待时间，允许 follow 在容器无输出时持续保持。
var edgedTransport = &http.Transport{
	DialContext:           (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
	ResponseHeaderTimeout: 8 * time.Second,
	IdleConnTimeout:       30 * time.Second,
	DisableCompression:    true,
}

func serveHTTP(tunnel SafeWriteTunneler, id uint64, url string, header http.Header, report bool, inbox <-chan *Message) (err error) {
	send := func(kind MessageType, data []byte) error {
		return tunnel.WriteMessage(NewMessage(id, kind, data))
	}
	// 建连失败也要通知云端结束。旧 CloudCore 不识别状态帧。
	defer func() {
		if endErr := send(MessageTypeRemoveConnect, nil); err == nil {
			err = endErr
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case m, ok := <-inbox:
				if !ok || m.MessageType == MessageTypeRemoveConnect {
					cancel()
					return
				}
			}
		}
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	var resp *http.Response
	if err == nil {
		if header != nil {
			req.Header = header.Clone()
		}
		req.Header.Set("Accept-Encoding", "identity")
		resp, err = edgedTransport.RoundTrip(req)
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		if report {
			code := http.StatusBadGateway
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				code = http.StatusGatewayTimeout
			}
			if writeErr := send(MessageTypeHTTPStatus, []byte(strconv.Itoa(code))); writeErr != nil {
				return writeErr
			}
		}
		return err
	}
	defer resp.Body.Close()
	// 非跟随请求等首读再确认成功，首读失败仍可返回 502。
	pendingOK := report && resp.StatusCode == http.StatusOK && req.URL.Query().Get("follow") != "true"
	if report && !pendingOK {
		if err := send(MessageTypeHTTPStatus, []byte(strconv.Itoa(resp.StatusCode))); err != nil {
			return err
		}
	}
	// 按字节转发，避免 Scanner 的单行长度上限，并保留 EOF 同时返回的数据。
	buf := make([]byte, 16*1024)
	for {
		n, readErr := resp.Body.Read(buf)
		if pendingOK {
			code := http.StatusOK
			if n == 0 && readErr != nil && !errors.Is(readErr, io.EOF) {
				code = http.StatusBadGateway
			}
			if err := send(MessageTypeHTTPStatus, []byte(strconv.Itoa(code))); err != nil {
				return err
			}
			pendingOK = false
		}
		if n > 0 {
			if err := send(MessageTypeData, buf[:n]); err != nil {
				return err
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) || ctx.Err() != nil {
				return nil
			}
			return readErr
		}
	}
}
