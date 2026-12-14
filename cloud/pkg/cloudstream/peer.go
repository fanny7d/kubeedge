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
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/klog/v2"

	"github.com/kubeedge/kubeedge/cloud/pkg/cloudstream/iptables"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
	"github.com/kubeedge/kubeedge/common/constants"
)

const peerHeader = "X-KubeEdge-CloudStream-Hop"

func newPeerTransport(roots *x509.CertPool) *http.Transport {
	return &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
		TLSHandshakeTimeout:   3 * time.Second,
		ResponseHeaderTimeout: 12 * time.Second,
		IdleConnTimeout:       60 * time.Second,
		DisableCompression:    true,
		TLSClientConfig: &tls.Config{
			RootCAs:    roots,
			ServerName: "cloudcore." + constants.SystemNamespace + ".svc",
			MinVersion: tls.VersionTLS12,
		},
	}
}

// 使用 CloudCore 协商的端口反查归属副本。禁止根据请求提供的地址拨号，
// 也不广播到全部副本，避免内网 IP 重复时读取到其他节点的数据。
func (s *StreamServer) peerAddress(ctx context.Context, key string) string {
	if s.tunnel.kubeClient == nil || net.ParseIP(key) != nil || len(validation.IsDNS1123Subdomain(key)) > 0 {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	client := s.tunnel.kubeClient
	node, err := client.Nodes().Get(ctx, key, metav1.GetOptions{})
	if err != nil {
		klog.V(3).Infof("Cannot resolve CloudStream node %s: %v", key, err)
		return ""
	}
	port := int(node.Status.DaemonEndpoints.KubeletEndpoint.Port)
	if port <= 0 || port == s.tunnel.tunnelPort {
		return ""
	}
	cm, err := client.ConfigMaps(constants.SystemNamespace).Get(ctx, modules.TunnelPort, metav1.GetOptions{})
	if err != nil {
		klog.V(3).Infof("Cannot resolve CloudStream ports: %v", err)
		return ""
	}
	var record iptables.TunnelPortRecord
	if json.Unmarshal([]byte(cm.Annotations[modules.TunnelPortRecordAnnotationKey]), &record) != nil {
		return ""
	}
	var target string
	for addr, p := range record.IPTunnelPort {
		if p != port {
			continue
		}
		ip := net.ParseIP(addr)
		if target != "" || ip == nil || !ip.IsGlobalUnicast() {
			return ""
		}
		target = net.JoinHostPort(ip.String(), strconv.Itoa(s.streamPort))
	}
	return target
}

// 仅在本地尚未写出响应时对只读请求转发一次。直接 RoundTrip 不跟随重定向，
// 不复制客户端凭证；只转发原路径、查询参数及路由所需的节点名。
func (s *StreamServer) forwardRead(w http.ResponseWriter, req *http.Request, key string, logs bool, result *readResponse) bool {
	if s.peerTransport == nil || req.Method != http.MethodGet {
		return false
	}
	addr := s.peerAddress(req.Context(), key)
	if addr == "" {
		return false
	}
	target := &url.URL{Scheme: "https", Host: addr, Path: req.URL.Path, RawPath: req.URL.RawPath, RawQuery: req.URL.RawQuery}
	out, err := http.NewRequestWithContext(req.Context(), http.MethodGet, target.String(), nil)
	if err != nil {
		return false
	}
	out.Header.Set(peerHeader, "1")
	out.Header.Set("Accept-Encoding", "identity")
	if !logs {
		out.Header.Set("X-Forwarded-Uri", "/api/v1/nodes/"+key+"/proxy"+req.URL.Path)
	}
	resp, err := s.peerTransport.RoundTrip(out)
	if err != nil {
		klog.V(2).Infof("Cannot forward CloudStream read for %s to %s: %v", key, addr, err)
		return false
	}
	defer resp.Body.Close()
	// 旧版返回的 200 可能是已关闭隧道，交给调用方尝试其他副本。
	if resp.StatusCode != http.StatusOK || resp.Header.Get(peerHeader) != "1" {
		return false
	}
	if contentType := resp.Header.Get("Content-Type"); contentType != "" {
		w.Header().Set("Content-Type", contentType)
	}
	if result.follow != nil {
		result.started = true
		result.follow.Flush()
	}
	if _, err := io.Copy(result, resp.Body); err != nil && req.Context().Err() == nil {
		klog.Warningf("CloudStream response interrupted for %s: %v", key, err)
		return result.started
	}
	return true
}
