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

package taskexecutor

import (
	"context"
	"reflect"
	"testing"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"

	api "github.com/kubeedge/api/apis/fsm/v1alpha1"
	commontypes "github.com/kubeedge/kubeedge/common/types"
	metaclient "github.com/kubeedge/kubeedge/edge/pkg/metamanager/client"
	"github.com/kubeedge/kubeedge/pkg/containers"
)

type prePullTestRuntime struct {
	containers.ContainerRuntime
	pulls map[string]*runtimeapi.AuthConfig
}

func (r *prePullTestRuntime) PullImage(_ context.Context, image string, auth *runtimeapi.AuthConfig, _ *runtimeapi.PodSandboxConfig) error {
	r.pulls[image] = auth
	return nil
}

func TestPrePullImagesRejectsNegativeRetryTimes(t *testing.T) {
	runtime := &prePullTestRuntime{pulls: make(map[string]*runtimeapi.AuthConfig)}
	reason, statuses := prePullImages(commontypes.ImagePrePullJobRequest{
		Images:     []string{"registry.example.com/team/app:v1"},
		RetryTimes: -1,
	}, runtime)

	require.Contains(t, reason, "retryTimes must be non-negative")
	require.Empty(t, statuses)
	require.Empty(t, runtime.pulls)
}

func TestPrePullImagesWithSecret(t *testing.T) {
	const privateImage = "registry.example.com/team/app:v1"
	const publicImage = "public.example.org/app:v1"
	patches := gomonkey.NewPatches()
	defer patches.Reset()

	patches.ApplyMethodFunc(reflect.TypeOf(metaclient.New().Secrets("default")), "Get",
		func(name string) (*corev1.Secret, error) {
			config := `{"auths":{"registry.example.com":{"username":"alice","password":"pw"}}}`
			if name == "invalid-credentials" {
				config = `{"auths":{"registry.example.com":{"auth":"invalid-base64"}}}`
			}
			return &corev1.Secret{
				Type: corev1.SecretTypeDockerConfigJson,
				Data: map[string][]byte{corev1.DockerConfigJsonKey: []byte(config)},
			}, nil
		})

	t.Run("uses credentials only for matching images", func(t *testing.T) {
		runtime := &prePullTestRuntime{pulls: make(map[string]*runtimeapi.AuthConfig)}
		reason, statuses := prePullImages(commontypes.ImagePrePullJobRequest{
			Images: []string{privateImage, publicImage},
			Secret: "default/registry-credentials",
		}, runtime)

		require.Empty(t, reason)
		require.Len(t, statuses, 2)
		require.Equal(t, api.TaskSuccessful, statuses[0].State)
		require.Equal(t, api.TaskSuccessful, statuses[1].State)
		require.Equal(t, map[string]*runtimeapi.AuthConfig{
			privateImage: {Username: "alice", Password: "pw"},
			publicImage:  nil,
		}, runtime.pulls)
	})

	t.Run("reports invalid credentials as a failure", func(t *testing.T) {
		runtime := &prePullTestRuntime{pulls: make(map[string]*runtimeapi.AuthConfig)}
		reason, statuses := prePullImages(commontypes.ImagePrePullJobRequest{
			Images: []string{privateImage},
			Secret: "default/invalid-credentials",
		}, runtime)

		require.Contains(t, reason, "failed to read registry credentials from secret default/invalid-credentials")
		require.Empty(t, statuses)
		require.Empty(t, runtime.pulls)
	})
}
