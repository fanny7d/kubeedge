// Copyright 2026 The KubeEdge Authors.
// SPDX-License-Identifier: Apache-2.0
package edgestream

import (
	"context"
	"net/http"
	"net/url"
	"testing"

	"github.com/kubeedge/kubeedge/pkg/stream"
	"k8s.io/apimachinery/pkg/types"
	kubecontainer "k8s.io/kubernetes/pkg/kubelet/container"
)

func TestLogUIDBinding(t *testing.T) {
	h := make(http.Header)
	h.Set(stream.PodUIDHeader, "first")
	if stream.PodUIDHeader != kubecontainer.LogUIDHeader {
		t.Fatal("log header drift")
	}
	for _, header := range []http.Header{nil, h} {
		ctx, err := kubecontainer.BindLogUID(context.Background(), header, types.UID("first"))
		if err != nil || kubecontainer.CheckLogUID(ctx, "first") != nil || kubecontainer.CheckLogUID(ctx, "replacement") == nil {
			t.Fatal("binding was lost")
		}
	}
	if _, err := kubecontainer.BindLogUID(context.Background(), h, "replacement"); err == nil {
		t.Fatal("stale identity accepted")
	}
	h.Add(stream.PodUIDHeader, "first")
	if _, err := kubecontainer.BindLogUID(context.Background(), h, "first"); err == nil {
		t.Fatal("duplicate accepted")
	}
}
func TestIsolatedStream(t *testing.T) {
	b := debugBinding{Namespace: "ns", Pod: "test", UID: "uid", Container: "probe"}
	log := &stream.EdgedLogsConnection{ReportStatus: true, URL: url.URL{Scheme: "http", Host: "127.0.0.1:10350", Path: "/containerLogs/ns/test/probe"}, Header: make(http.Header)}
	if b.allow(log) {
		t.Fatal("missing UID accepted")
	}
	log.Header.Set(stream.PodUIDHeader, "uid")
	if !b.allow(log) {
		t.Fatal("valid logs rejected")
	}
	log.URL.Host = "another-host"
	if b.allow(log) {
		t.Fatal("nonlocal target")
	}
	cmd := &stream.EdgedExecConnection{Method: "POST", URL: url.URL{Scheme: "http", Host: "127.0.0.1:10350", Path: "/exec/ns/test/uid/probe", RawQuery: "command=/app&command=check"}}
	if !b.allow(cmd) {
		t.Fatal("valid exec rejected")
	}
	cmd.URL.RawQuery = "command=/app&command=relay-8080"
	if b.allow(cmd) || b.allow(&stream.EdgedMetricsConnection{}) {
		t.Fatal("unsupported action")
	}
}
