/*
Copyright 2018 The KubeEdge Authors.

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

package metamanager

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	edgeconfig "github.com/kubeedge/api/apis/componentconfig/edgecore/v1alpha2"
	"github.com/kubeedge/beehive/pkg/common"
	"github.com/kubeedge/beehive/pkg/core"
	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	commodule "github.com/kubeedge/kubeedge/edge/pkg/common/modules"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/client"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/dbclient"
)

// metaModule is metamanager implementation of Module interface
var metaModule core.Module

func init() {
	beehiveContext.InitContext([]string{common.MsgCtxTypeChannel})
	add := &common.ModuleInfo{
		ModuleName: commodule.MetaManagerModuleName,
		ModuleType: common.MsgCtxTypeChannel,
	}
	beehiveContext.AddModule(add)
}

func TestNameAndGroup(t *testing.T) {
	modules := core.GetModules()
	core.Register(&metaManager{enable: true})
	for name, module := range modules {
		if name == commodule.MetaManagerModuleName {
			metaModule = module.GetModule()
			break
		}
	}
	t.Run("TestNameAndGroup", func(t *testing.T) {
		if metaModule == nil {
			t.Errorf("failed to register to beehive")
			return
		}
		if commodule.MetaManagerModuleName != metaModule.Name() {
			t.Errorf("Name of module is not correct wanted: %v and got: %v", commodule.MetaManagerModuleName, metaModule.Name())
			return
		}
		if commodule.MetaGroup != metaModule.Group() {
			t.Errorf("Group of module is not correct wanted: %v and got: %v", commodule.MetaGroup, metaModule.Group())
		}
	})
}

func TestIsMetaManagerOnlyResource(t *testing.T) {
	tests := []struct {
		name     string
		resType  string
		expected bool
	}{
		{name: "service account access", resType: model.ResourceTypeSaAccess, expected: true},
		{name: "pod", resType: model.ResourceTypePod, expected: false},
		{name: "node", resType: model.ResourceTypeNode, expected: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isMetaManagerOnlyResource(tt.resType); got != tt.expected {
				t.Fatalf("isMetaManagerOnlyResource(%q) = %t, want %t", tt.resType, got, tt.expected)
			}
		})
	}
}

func TestParseServiceAccountTokenResourceKeepsResourceID(t *testing.T) {
	expirationSeconds := int64(3600)
	tokenRequest := &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{
			Audiences:         []string{"https://kubernetes.default.svc"},
			ExpirationSeconds: &expirationSeconds,
			BoundObjectRef: &authenticationv1.BoundObjectReference{
				Kind:       "Pod",
				APIVersion: corev1.SchemeGroupVersion.String(),
				Name:       "orangepi-agent-v9r2v",
				UID:        types.UID("pod-uid"),
			},
		},
	}
	message := model.NewMessage("").
		BuildRouter(commodule.EdgedModuleName, commodule.MetaGroup,
			"led/serviceaccounttoken/orangepi-agent", model.QueryOperation).
		FillBody(tokenRequest)

	resourceKey, resourceType, resourceID := parseResource(message)

	if want := client.KeyFunc("orangepi-agent", "led", tokenRequest); resourceKey != want {
		t.Fatalf("resource key = %q, want %q", resourceKey, want)
	}
	if resourceType != model.ResourceTypeServiceAccountToken {
		t.Fatalf("resource type = %q, want %q", resourceType, model.ResourceTypeServiceAccountToken)
	}
	if resourceID != "orangepi-agent" {
		t.Fatalf("resource ID = %q, want %q", resourceID, "orangepi-agent")
	}
}

func TestCacheRemoteServiceAccountTokenUnderRequestedAndIssuedKeys(t *testing.T) {
	dao.Init("file:remote-token-cache-test?mode=memory&cache=shared", &edgeconfig.MetaManager{Enable: true})
	manager := &metaManager{metaService: dbclient.NewMetaService()}
	const namespace, name = "cache-tests", "agent"
	resource := namespace + "/serviceaccounttoken/" + name
	expirationRequested, expirationIssued := int64(3600), int64(600)
	request := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
		ExpirationSeconds: &expirationRequested,
		BoundObjectRef: &authenticationv1.BoundObjectReference{
			APIVersion: "v1", Kind: "Pod", Name: "agent", UID: "pod-uid",
		},
	}}
	message := func(operation string, tr *authenticationv1.TokenRequest) *model.Message {
		return model.NewMessage("").SetResourceOperation(resource, operation).FillBody(tr)
	}
	explicit := request.DeepCopy()
	explicit.Spec.Audiences = []string{"local-api"}
	local := explicit.DeepCopy()
	local.Status.Token = "local-test-token"
	require.NoError(t, manager.cacheRemoteResponse(message(model.QueryOperation, explicit), message(model.ResponseOperation, local)))

	issued := request.DeepCopy()
	issued.Spec.Audiences = []string{"cloud-api"}
	issued.Spec.ExpirationSeconds = &expirationIssued
	issued.Status.Token = "cloud-test-token"
	require.NoError(t, manager.cacheRemoteResponse(message(model.QueryOperation, request), message(model.ResponseOperation, issued)))

	checkCached := func(key string, want *authenticationv1.TokenRequest) {
		t.Helper()
		rows, err := manager.metaService.QueryMeta("key", key)
		require.NoError(t, err)
		require.Len(t, *rows, 1)
		var cached authenticationv1.TokenRequest
		require.NoError(t, json.Unmarshal([]byte((*rows)[0]), &cached))
		require.Equal(t, want.Status.Token, cached.Status.Token)
		require.Equal(t, want.Spec, cached.Spec)
	}
	checkCached(client.KeyFunc(name, namespace, explicit), local)
	checkCached(client.KeyFunc(name, namespace, request), issued)
	checkCached(client.KeyFunc(name, namespace, issued), issued)
}
