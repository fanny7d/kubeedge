// Copyright 2026 The KubeEdge Authors.
// SPDX-License-Identifier: Apache-2.0
package container

import (
	"context"
	"errors"
	"k8s.io/apimachinery/pkg/types"
	"net/http"
)

// KubeEdge extension: retain the identity observed at HTTP admission through
// the final pod lookup in GetKubeletContainerLogs. A name can be reused.
const LogUIDHeader = "X-KubeEdge-Pod-Uid"

type logUIDKey struct{}

var ErrLogUIDChanged = errors.New("log pod UID changed")

func BindLogUID(ctx context.Context, header http.Header, current types.UID) (context.Context, error) {
	values := header.Values(LogUIDHeader)
	if len(values) > 0 && (len(values) != 1 || current == "" || values[0] != string(current)) {
		return nil, ErrLogUIDChanged
	}
	return context.WithValue(ctx, logUIDKey{}, current), nil
}
func CheckLogUID(ctx context.Context, current types.UID) error {
	if uid, ok := ctx.Value(logUIDKey{}).(types.UID); ok && uid != current {
		return ErrLogUIDChanged
	}
	return nil
}
