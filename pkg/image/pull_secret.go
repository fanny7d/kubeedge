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

	corev1 "k8s.io/api/core/v1"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	"k8s.io/kubernetes/pkg/credentialprovider"
	credentialprovidersecrets "k8s.io/kubernetes/pkg/credentialprovider/secrets"
	"k8s.io/kubernetes/pkg/util/parsers"
)

// PullSecretAuth holds the registry credentials from an image pull Secret.
type PullSecretAuth struct {
	keyring credentialprovider.DockerKeyring
}

// NewPullSecretAuth reads Docker registry credentials using the kubelet's keyring.
func NewPullSecretAuth(secret *corev1.Secret) (*PullSecretAuth, error) {
	if secret == nil {
		return nil, nil
	}
	keyring, err := credentialprovidersecrets.MakeDockerKeyring(
		[]corev1.Secret{*secret}, &credentialprovider.BasicDockerKeyring{},
	)
	if err != nil {
		return nil, err
	}
	return &PullSecretAuth{keyring: keyring}, nil
}

// PullImage tries the credentials matching the image repository. A nil receiver
// or a repository without matching credentials uses the runtime's default authentication.
func (a *PullSecretAuth) PullImage(ctx context.Context, runtime Runtime, image string) error {
	credentials := a.lookup(image)
	if len(credentials) == 0 {
		return runtime.PullImage(ctx, image, nil, nil)
	}

	var pullErrors []error
	for _, credential := range credentials {
		auth := &runtimeapi.AuthConfig{
			Username:      credential.Username,
			Password:      credential.Password,
			Auth:          credential.Auth,
			ServerAddress: credential.ServerAddress,
			IdentityToken: credential.IdentityToken,
			RegistryToken: credential.RegistryToken,
		}
		err := runtime.PullImage(ctx, image, auth, nil)
		if err == nil {
			return nil
		}
		pullErrors = append(pullErrors, err)
	}
	return errors.Join(pullErrors...)
}

func (a *PullSecretAuth) lookup(image string) []credentialprovider.AuthConfig {
	if a == nil || a.keyring == nil {
		return nil
	}
	repository, _, _, err := parsers.ParseImageName(image)
	if err != nil {
		return nil
	}
	credentials, _ := a.keyring.Lookup(repository)
	return credentials
}
