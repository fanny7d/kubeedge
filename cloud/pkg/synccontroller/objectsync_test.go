/*
Copyright 2022 The KubeEdge Authors.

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

package synccontroller

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/tools/cache"

	devicesv1beta1 "github.com/kubeedge/api/apis/devices/v1beta1"
	policyv1alpha1 "github.com/kubeedge/api/apis/policy/v1alpha1"
	"github.com/kubeedge/api/apis/reliablesyncs/v1alpha1"
	crdfake "github.com/kubeedge/api/client/clientset/versioned/fake"
	"github.com/kubeedge/beehive/pkg/common"
	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	tf "github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common/testing"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/client"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/informers"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/messagelayer"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
)

func TestCompareResourceVersion(t *testing.T) {
	tests := []struct {
		name       string
		testNumber []string
		want       int
	}{
		{
			name:       "test greater than",
			testNumber: []string{"123", "124"},
			want:       -1,
		},
		{
			name:       "test less than",
			testNumber: []string{"124", "123"},
			want:       1,
		},
		{
			name:       "test equal",
			testNumber: []string{"123", "123"},
			want:       0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := CompareResourceVersion(tt.testNumber[0], tt.testNumber[1])
			if !reflect.DeepEqual(tt.want, got) {
				t.Errorf("CompareResourceVersion() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestGetObjectResourceVersion(t *testing.T) {
	tests := []struct {
		name string
		obj  *v1.ObjectMeta
		want string
	}{
		{
			name: "new full object",
			obj:  newK8sObjectMeta("test", "test", "123"),
			want: "123",
		},
		{
			name: "new nil objcet",
			obj:  nil,
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got string
			if tt.obj == nil {
				got = GetObjectResourceVersion(nil)
			} else {
				got = GetObjectResourceVersion(tt.obj)
			}
			if !reflect.DeepEqual(tt.want, got) {
				t.Errorf("GetObjectResourceVersion() = %v, want %v", got, tt.want)
			}
		})
	}
}

func newK8sObjectMeta(name, namespace, resourceVersion string) *v1.ObjectMeta {
	return &v1.ObjectMeta{
		Name:            name,
		Namespace:       namespace,
		ResourceVersion: resourceVersion,
	}
}

func TestGCOrphanedObjectSync(t *testing.T) {
	resource, _ := messagelayer.BuildResource(tf.TestNodeID, tf.TestNamespace, "pod", tf.TestPodName)
	deviceResource, _ := messagelayer.BuildResource(tf.TestNodeID, tf.TestNamespace, "device", "device")
	oldDeviceSync := tf.NewObjectSync(tf.NewTestPodResource("device", "old-device-uid", "1"), "Device")
	oldDeviceSync.Spec.ObjectAPIVersion = devicesv1beta1.SchemeGroupVersion.String()
	tests := []struct {
		name             string
		ExpectedResource string
		ObjectSyncs      *v1alpha1.ObjectSync
	}{
		{
			name:             "test gcOrphanedObjectSyncs",
			ObjectSyncs:      tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			ExpectedResource: resource,
		},
		{
			name:             "orphan device deletion stays on the generic route",
			ObjectSyncs:      oldDeviceSync,
			ExpectedResource: deviceResource,
		},
	}
	cloudHub := &common.ModuleInfo{
		ModuleName: modules.CloudHubModuleName,
		ModuleType: common.MsgCtxTypeChannel,
	}
	beehiveContext.InitContext([]string{common.MsgCtxTypeChannel})
	beehiveContext.AddModule(cloudHub)
	beehiveContext.AddModuleGroup(modules.CloudHubModuleName, modules.CloudHubModuleGroup)
	client.DefaultGetRestMapper = func() (mapper meta.RESTMapper, err error) { return nil, nil }

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testController := newSyncController(true)
			go testController.gcOrphanedObjectSync(tt.ObjectSyncs)
			message, _ := beehiveContext.Receive(modules.CloudHubModuleName)
			if !reflect.DeepEqual(message.GetResource(), tt.ExpectedResource) {
				t.Errorf("gcOrphanedObjectSync() = %v, want %v", message.GetResource(), tt.ExpectedResource)
			}
			if message.GetSource() != modules.EdgeControllerModuleName || message.GetOperation() != model.DeleteOperation {
				t.Fatalf("orphan deletion = %s %s, want generic delete", message.GetSource(), message.GetOperation())
			}
			object, ok := message.GetContent().(*unstructured.Unstructured)
			if !ok {
				t.Fatalf("gcOrphanedObjectSync() content type = %T, want *unstructured.Unstructured", message.GetContent())
			}
			wantGVK := schema.FromAPIVersionAndKind(tt.ObjectSyncs.Spec.ObjectAPIVersion, tt.ObjectSyncs.Spec.ObjectKind)
			if object.GroupVersionKind() != wantGVK {
				t.Errorf("gcOrphanedObjectSync() GVK = %v, want %v", object.GroupVersionKind(), wantGVK)
			}
		})
	}
}

func TestSendEvents(t *testing.T) {
	tests := []struct {
		name              string
		ExpectedOperation string
		ObjectSyncs       *v1alpha1.ObjectSync
	}{
		{
			name:              "test sendEvents",
			ObjectSyncs:       tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			ExpectedOperation: model.UpdateOperation,
		},
	}
	cloudHub := &common.ModuleInfo{
		ModuleName: modules.CloudHubModuleName,
		ModuleType: common.MsgCtxTypeChannel,
	}
	beehiveContext.InitContext([]string{common.MsgCtxTypeChannel})
	beehiveContext.AddModule(cloudHub)
	beehiveContext.AddModuleGroup(modules.CloudHubModuleName, modules.CloudHubModuleGroup)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pod := tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2")
			go sendEvents(tf.TestNodeID, tt.ObjectSyncs, pod.ResourceVersion, pod)
			message, _ := beehiveContext.Receive(modules.CloudHubModuleName)
			if !reflect.DeepEqual(message.GetOperation(), tt.ExpectedOperation) {
				t.Errorf("sendEvents() = %v, want %v", message.GetResource(), tt.ExpectedOperation)
			}
		})
	}
}

func TestSendEventsTreatsEmptyObjectSyncStatusAsZero(t *testing.T) {
	cloudHub := &common.ModuleInfo{
		ModuleName: modules.CloudHubModuleName,
		ModuleType: common.MsgCtxTypeChannel,
	}
	beehiveContext.InitContext([]string{common.MsgCtxTypeChannel})
	beehiveContext.AddModule(cloudHub)
	beehiveContext.AddModuleGroup(modules.CloudHubModuleName, modules.CloudHubModuleGroup)

	objectSync := tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, ""), "Pod")
	objectSync.Status.ObjectResourceVersion = ""
	obj := tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2")

	go sendEvents(tf.TestNodeID, objectSync, obj.ResourceVersion, obj)

	select {
	case message := <-receiveCloudHubMessage():
		if message.GetOperation() != model.UpdateOperation {
			t.Fatalf("expected update operation, got %q", message.GetOperation())
		}
	case <-time.After(time.Second):
		t.Fatal("expected update message for empty objectSync status")
	}
}

func TestBuildObjectSyncUpdatePreservesWireFormatAndRoutes(t *testing.T) {
	metadata := v1.ObjectMeta{Name: "example", Namespace: tf.TestNamespace, UID: "resource-uid", ResourceVersion: "7"}
	access := &policyv1alpha1.ServiceAccountAccess{
		ObjectMeta: metadata,
		Status:     policyv1alpha1.AccessStatus{NodeList: []string{tf.TestNodeID, "second"}},
	}
	accessMap, err := runtime.DefaultUnstructuredConverter.ToUnstructured(access)
	if err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct {
		name, resourceType, source string
		gvk                        schema.GroupVersionKind
		object                     runtime.Object
		stripNodeList              bool
	}{
		{"device", "device", modules.DeviceControllerModuleName,
			devicesv1beta1.SchemeGroupVersion.WithKind("Device"),
			&devicesv1beta1.Device{ObjectMeta: metadata, Spec: devicesv1beta1.DeviceSpec{NodeName: tf.TestNodeID}}, false},
		{"device model", "devicemodel", modules.DeviceControllerModuleName,
			devicesv1beta1.SchemeGroupVersion.WithKind("DeviceModel"),
			&devicesv1beta1.DeviceModel{ObjectMeta: metadata}, false},
		{"typed service account access", "serviceaccountaccess", modules.PolicyControllerModuleName,
			policyv1alpha1.SchemeGroupVersion.WithKind("ServiceAccountAccess"), access, true},
		{"dynamic service account access", "serviceaccountaccess", modules.PolicyControllerModuleName,
			policyv1alpha1.SchemeGroupVersion.WithKind("ServiceAccountAccess"),
			&unstructured.Unstructured{Object: accessMap}, true},
		{"pod", "pod", modules.EdgeControllerModuleName,
			corev1.SchemeGroupVersion.WithKind("Pod"), &corev1.Pod{ObjectMeta: metadata}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cached := tt.object.DeepCopyObject()
			sync := &v1alpha1.ObjectSync{
				ObjectMeta: v1.ObjectMeta{Namespace: metadata.Namespace},
				Spec: v1alpha1.ObjectSyncSpec{
					ObjectAPIVersion: tt.gvk.GroupVersion().String(),
					ObjectKind:       tt.gvk.Kind,
					ObjectName:       metadata.Name,
				},
			}
			msg := buildObjectSyncUpdate(tf.TestNodeID, sync, tt.object)
			if msg == nil {
				t.Fatal("expected a replay message")
			}
			resource, err := messagelayer.BuildResource(tf.TestNodeID, metadata.Namespace, tt.resourceType, metadata.Name)
			if err != nil {
				t.Fatal(err)
			}
			if msg.GetResource() != resource || msg.GetSource() != tt.source ||
				msg.GetGroup() != "resource" || msg.GetOperation() != model.UpdateOperation ||
				msg.GetResourceVersion() != metadata.ResourceVersion {
				t.Fatalf("unexpected replay message: %#v", msg)
			}

			wire, err := msg.GetContentData()
			if err != nil {
				t.Fatal(err)
			}
			var payload unstructured.Unstructured
			if err := json.Unmarshal(wire, &payload); err != nil {
				t.Fatalf("replay wire payload did not decode as a Kubernetes object: %v", err)
			}
			if payload.GroupVersionKind() != tt.gvk || payload.GetUID() != metadata.UID ||
				payload.GetResourceVersion() != metadata.ResourceVersion {
				t.Fatalf("unexpected replay object: %s", wire)
			}
			if tt.stripNodeList {
				if _, exists, _ := unstructured.NestedFieldNoCopy(payload.Object, "status", "nodeList"); exists {
					t.Fatal("service account access replay exposed the node list")
				}
			}
			if !reflect.DeepEqual(cached, tt.object) {
				t.Fatal("replay modified the cached object")
			}
		})
	}
}

func TestBuildObjectSyncUpdateSkipsIneligibleNodes(t *testing.T) {
	for _, tt := range []struct {
		name   string
		gvk    schema.GroupVersionKind
		object runtime.Object
	}{
		{"device moved to another node", devicesv1beta1.SchemeGroupVersion.WithKind("Device"),
			&devicesv1beta1.Device{Spec: devicesv1beta1.DeviceSpec{NodeName: "another-node"}}},
		{"service account access revoked from the original node", policyv1alpha1.SchemeGroupVersion.WithKind("ServiceAccountAccess"),
			&policyv1alpha1.ServiceAccountAccess{Status: policyv1alpha1.AccessStatus{NodeList: []string{"another-node"}}}},
		{"service account access pending approval", policyv1alpha1.SchemeGroupVersion.WithKind("ServiceAccountAccess"),
			&policyv1alpha1.ServiceAccountAccess{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			sync := &v1alpha1.ObjectSync{
				ObjectMeta: v1.ObjectMeta{Namespace: tf.TestNamespace},
				Spec: v1alpha1.ObjectSyncSpec{
					ObjectAPIVersion: tt.gvk.GroupVersion().String(),
					ObjectKind:       tt.gvk.Kind,
					ObjectName:       "example",
				},
			}
			if msg := buildObjectSyncUpdate(tf.TestNodeID, sync, tt.object); msg != nil {
				t.Fatalf("replayed to an ineligible node: %#v", msg)
			}
		})
	}
}

func receiveCloudHubMessage() <-chan model.Message {
	ch := make(chan model.Message, 1)
	go func() {
		message, _ := beehiveContext.Receive(modules.CloudHubModuleName)
		ch <- message
	}()
	return ch
}

type accessSnapshotLister struct {
	informers.Manager
	lister cache.GenericLister
}

func (l accessSnapshotLister) GetLister(resource schema.GroupVersionResource) (cache.GenericLister, error) {
	if resource != policyv1alpha1.SchemeGroupVersion.WithResource("serviceaccountaccesses") {
		return nil, fmt.Errorf("unexpected resource %s", resource)
	}
	return l.lister, nil
}

func TestReconcileObjectSyncHonorsServiceAccountAccessMembership(t *testing.T) {
	beehiveContext.InitContext([]string{common.MsgCtxTypeChannel})
	beehiveContext.AddModule(&common.ModuleInfo{ModuleName: modules.CloudHubModuleName, ModuleType: common.MsgCtxTypeChannel})
	t.Cleanup(func() { beehiveContext.Cleanup(modules.CloudHubModuleName) })

	const node = "edge-a"
	const uid = "access-uid"
	const namespace = "apps"
	const name = "agent"
	resource := policyv1alpha1.SchemeGroupVersion.WithResource("serviceaccountaccesses")
	tests := []struct {
		name   string
		cached []string
		latest []string
		want   string
	}{
		{"revoked on this replica's node", []string{"edge-b"}, []string{"edge-b"}, model.DeleteOperation},
		{"still authorized", []string{node, "edge-b"}, []string{node, "edge-b"}, model.UpdateOperation},
		{"regranted after stale cache snapshot", []string{"edge-b"}, []string{node, "edge-b"}, model.UpdateOperation},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			current := &policyv1alpha1.ServiceAccountAccess{
				ObjectMeta: v1.ObjectMeta{Name: name, Namespace: namespace, UID: uid, ResourceVersion: "3"},
				Status:     policyv1alpha1.AccessStatus{NodeList: tt.latest},
			}
			cached := newUnstructured(resource.GroupVersion().String(), "ServiceAccountAccess", namespace, name)
			cached.SetUID(uid)
			cached.SetResourceVersion("2")
			if err := unstructured.SetNestedStringSlice(cached.Object, tt.cached, "status", "nodeList"); err != nil {
				t.Fatal(err)
			}
			index := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
			if err := index.Add(cached); err != nil {
				t.Fatal(err)
			}
			controller := &SyncController{
				informerManager: accessSnapshotLister{lister: cache.NewGenericLister(index, resource.GroupResource())},
				crdclient:       crdfake.NewSimpleClientset(current),
			}
			ledger := &v1alpha1.ObjectSync{
				ObjectMeta: v1.ObjectMeta{Name: BuildObjectSyncName(node, uid), Namespace: namespace},
				Spec: v1alpha1.ObjectSyncSpec{
					ObjectName: name, ObjectKind: "ServiceAccountAccess", ObjectAPIVersion: resource.GroupVersion().String(),
				},
			}
			ledger.Status.ObjectResourceVersion = "1"
			controller.reconcileObjectSync(ledger)
			select {
			case msg := <-receiveCloudHubMessage():
				if msg.GetOperation() != tt.want || msg.GetResource() != "node/edge-a/apps/serviceaccountaccess/agent" {
					t.Fatalf("operation=%q resource=%q, want %q on edge-a", msg.GetOperation(), msg.GetResource(), tt.want)
				}
				if tt.want == model.DeleteOperation && msg.GetResourceVersion() != current.ResourceVersion {
					t.Fatalf("revocation resource version = %q, want %q", msg.GetResourceVersion(), current.ResourceVersion)
				}
			case <-time.After(time.Second):
				t.Fatal("expected an edge sync message")
			}
		})
	}
}

func newUnstructured(apiVersion, kind, namespace, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": apiVersion,
			"kind":       kind,
			"metadata": map[string]interface{}{
				"namespace": namespace,
				"name":      name,
			},
		},
	}
}

var podGVR = schema.GroupVersionResource{Group: "", Version: "v1", Resource: "pods"}

func TestManageObjectSync(t *testing.T) {
	tests := []struct {
		name              string
		ExpectedOperation string
		ObjectSyncs       *v1alpha1.ObjectSync
	}{
		{
			name:              "test manageObjectSyncs delete",
			ObjectSyncs:       tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "Pod"),
			ExpectedOperation: model.DeleteOperation,
		},
		{
			name:              "test manageObjectSyncs update",
			ObjectSyncs:       tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			ExpectedOperation: model.UpdateOperation,
		},
	}

	cloudHub := &common.ModuleInfo{
		ModuleName: modules.CloudHubModuleName,
		ModuleType: common.MsgCtxTypeChannel,
	}
	beehiveContext.InitContext([]string{common.MsgCtxTypeChannel})
	beehiveContext.AddModule(cloudHub)
	beehiveContext.AddModuleGroup(modules.CloudHubModuleName, modules.CloudHubModuleGroup)

	client.DefaultGetRestMapper = func() (mapper meta.RESTMapper, err error) { return nil, nil }

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testController := newSyncController(true)
			testController.informerManager = informers.NewFakeInformerManager()
			newDynamicClient := fake.NewSimpleDynamicClient(runtime.NewScheme())
			testController.kubeclient = newDynamicClient
			err := testController.informerManager.GetKubeEdgeInformerFactory().Reliablesyncs().V1alpha1().ObjectSyncs().Informer().GetIndexer().Add(tt.ObjectSyncs)
			if err != nil {
				t.Errorf("add objectSync failed: %v", err)
			}
			testController.objectSyncLister = testController.informerManager.GetKubeEdgeInformerFactory().Reliablesyncs().V1alpha1().ObjectSyncs().Lister()

			if tt.ExpectedOperation == model.UpdateOperation {
				testPod := &corev1.Pod{
					TypeMeta:   v1.TypeMeta{Kind: "Pod", APIVersion: "v1"},
					ObjectMeta: v1.ObjectMeta{Name: tf.TestPodName, Namespace: tf.TestNamespace, UID: tf.TestPodUID, ResourceVersion: "2"},
				}

				podInformerPair, _ := testController.informerManager.GetInformerPair(podGVR)
				err := podInformerPair.Informer.GetStore().Add(testPod)
				if err != nil {
					t.Errorf("create pod failed: %v", err)
				}
				t.Logf("create pod success: %v", testPod)
			}

			go testController.reconcileObjectSyncs()
			message, _ := beehiveContext.Receive(modules.CloudHubModuleName)
			if !reflect.DeepEqual(message.GetOperation(), tt.ExpectedOperation) {
				t.Errorf("manageObjectSyncs() = %v, want %v", message.GetOperation(), tt.ExpectedOperation)
			}
		})
	}
}
