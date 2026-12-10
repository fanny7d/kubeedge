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

package image

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	criapitesting "k8s.io/cri-api/pkg/apis/testing"
)

func TestPullSecretAuthMatchesImageRepository(t *testing.T) {
	auth, err := NewPullSecretAuth(&corev1.Secret{
		Type: corev1.SecretTypeDockerConfigJson,
		Data: map[string][]byte{corev1.DockerConfigJsonKey: []byte(`{"auths":{
			"registry.example.com:5000":{"auth":"YWxpY2U6cHc="},
			"registry.example.net/team":{"username":"bob","password":"second"},
			"https://index.docker.io/v1/":{"username":"hub","password":"third"}
		}}`)},
	})
	require.NoError(t, err)

	tests := []struct {
		image string
		want  *runtimeapi.AuthConfig
	}{
		{
			image: "registry.example.com:5000/team/app:v1",
			want:  &runtimeapi.AuthConfig{Username: "alice", Password: "pw"},
		},
		{
			image: "registry.example.net/team/app@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			want:  &runtimeapi.AuthConfig{Username: "bob", Password: "second"},
		},
		{
			image: "redis:7",
			want:  &runtimeapi.AuthConfig{Username: "hub", Password: "third"},
		},
		{image: "registry.example.com:5001/team/app:v1"},
		{image: "registry.example.net/other/app:v1"},
		{image: "public.example.org/app:v1"},
	}
	for _, tt := range tests {
		t.Run(tt.image, func(t *testing.T) {
			imageService := criapitesting.NewFakeImageService()
			runtime := &RuntimeImpl{imgsvc: imageService}
			require.NoError(t, auth.PullImage(context.Background(), runtime, tt.image))
			imageService.AssertImagePulledWithAuth(t, &runtimeapi.ImageSpec{Image: ConvToCRIImage(tt.image)},
				tt.want, "CRI should receive only the credentials matching the image")
		})
	}
}

func TestPullSecretAuthTriesOtherMatchingCredentials(t *testing.T) {
	auth, err := NewPullSecretAuth(&corev1.Secret{
		Type: corev1.SecretTypeDockercfg,
		Data: map[string][]byte{corev1.DockerConfigKey: []byte(`{
			"registry.example.com/team":{"username":"specific","password":"old"},
			"registry.example.com":{"username":"fallback","password":"current"}
		}`)},
	})
	require.NoError(t, err)

	const image = "registry.example.com/team/app:v1"
	imageService := criapitesting.NewFakeImageService()
	imageService.InjectError("PullImage", errors.New("first credential rejected"))
	runtime := &RuntimeImpl{imgsvc: imageService}

	require.NoError(t, auth.PullImage(context.Background(), runtime, image))
	require.Equal(t, []string{"ImageStatus", "PullImage", "ImageStatus", "PullImage"}, imageService.Called)
	imageService.AssertImagePulledWithAuth(t, &runtimeapi.ImageSpec{Image: image},
		&runtimeapi.AuthConfig{Username: "fallback", Password: "current"}, "CRI should receive the second matching credential")
}

func TestPullSecretAuthWithoutSecret(t *testing.T) {
	var auth *PullSecretAuth
	const image = "public.example.org/app:v1"
	imageService := criapitesting.NewFakeImageService()
	runtime := &RuntimeImpl{imgsvc: imageService}

	require.NoError(t, auth.PullImage(context.Background(), runtime, image))
	imageService.AssertImagePulledWithAuth(t, &runtimeapi.ImageSpec{Image: image}, nil,
		"CRI should use its default authentication when no Secret was specified")
}
