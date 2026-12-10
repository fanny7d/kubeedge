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

package client

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
)

func TestValidateServiceAccountTokenMetaCount(t *testing.T) {
	t.Run("cache miss", func(t *testing.T) {
		err := validateServiceAccountTokenMetaCount("test-key", 0)
		require.Error(t, err)
		assert.True(t, errors.Is(err, errServiceAccountTokenCacheMiss))
	})

	t.Run("single cached token", func(t *testing.T) {
		assert.NoError(t, validateServiceAccountTokenMetaCount("test-key", 1))
	})

	t.Run("database invariant violation", func(t *testing.T) {
		err := validateServiceAccountTokenMetaCount("test-key", 2)
		require.Error(t, err)
		assert.False(t, errors.Is(err, errServiceAccountTokenCacheMiss))
		assert.ErrorContains(t, err, "returned 2 entries")
	})
}

func TestRequiresRefreshAt(t *testing.T) {
	now := time.Date(2026, time.August, 8, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		name              string
		expirationSeconds int64
		expiresAt         time.Time
		want              bool
	}{
		{
			name:              "fresh token",
			expirationSeconds: 3600,
			expiresAt:         now.Add(13 * time.Minute),
			want:              false,
		},
		{
			name:              "past proactive refresh threshold",
			expirationSeconds: 3600,
			expiresAt:         now.Add(10 * time.Minute),
			want:              true,
		},
		{
			name:              "older than maximum ttl",
			expirationSeconds: int64((48 * time.Hour) / time.Second),
			expiresAt:         now.Add(20 * time.Hour),
			want:              true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := &authenticationv1.TokenRequest{
				Spec: authenticationv1.TokenRequestSpec{
					ExpirationSeconds: &tt.expirationSeconds,
				},
				Status: authenticationv1.TokenRequestStatus{
					ExpirationTimestamp: metav1.NewTime(tt.expiresAt),
				},
			}
			assert.Equal(t, tt.want, requiresRefreshAt(request, now))
		})
	}
}

func TestServiceAccountTokenRefreshError(t *testing.T) {
	state := klog.CaptureState()
	t.Cleanup(state.Restore)
	var errorLogs bytes.Buffer
	klog.LogToStderr(false)
	klog.SetOutputBySeverity("ERROR", &errorLogs)

	err := serviceAccountTokenRefreshError("test-key")
	klog.Flush()
	require.Error(t, err)
	assert.ErrorIs(t, err, errServiceAccountTokenCacheMiss)
	assert.ErrorContains(t, err, "token refresh required")
	assert.Empty(t, errorLogs.String())
}

func TestKeyFuncKeepsDefaultAndExplicitAudiencesSeparate(t *testing.T) {
	request := &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{
			BoundObjectRef: &authenticationv1.BoundObjectReference{Kind: "Pod", Name: "agent", UID: "pod-uid"},
		},
	}
	explicit := request.DeepCopy()
	explicit.Spec.Audiences = []string{"local-audience"}
	issued := request.DeepCopy()
	issued.Spec.Audiences = []string{"cloud-audience"}
	empty := request.DeepCopy()
	empty.Spec.Audiences = []string{}

	require.NotEqual(t, KeyFunc("agent", "apps", request), KeyFunc("agent", "apps", explicit))
	require.NotEqual(t, KeyFunc("agent", "apps", request), KeyFunc("agent", "apps", issued))
	require.NotEqual(t, KeyFunc("agent", "apps", explicit), KeyFunc("agent", "apps", issued))
	require.Equal(t, KeyFunc("agent", "apps", request), KeyFunc("agent", "apps", empty))
}
