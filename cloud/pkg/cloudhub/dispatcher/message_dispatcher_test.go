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

package dispatcher

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/golang/mock/gomock"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	policyv1alpha1 "github.com/kubeedge/api/apis/policy/v1alpha1"
	"github.com/kubeedge/api/apis/reliablesyncs/v1alpha1"
	"github.com/kubeedge/api/client/clientset/versioned/fake"
	syncinformer "github.com/kubeedge/api/client/informers/externalversions"
	synclisters "github.com/kubeedge/api/client/listers/reliablesyncs/v1alpha1"
	beehivemodel "github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common"
	tf "github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common/testing"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/session"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/messagelayer"
	"github.com/kubeedge/kubeedge/cloud/pkg/synccontroller"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/models"
	mockcon "github.com/kubeedge/kubeedge/pkg/viaduct/pkg/conn/testing"
)

func TestNoAckRequired(t *testing.T) {
	tests := []struct {
		name    string
		message *beehivemodel.Message
		want    bool
	}{
		{
			name:    "list pod message",
			message: beehivemodel.NewMessage("").SetResourceOperation("node/edge-node/default/podlist", "response"),
			want:    true,
		},
		{
			name:    "membership message",
			message: beehivemodel.NewMessage("").SetResourceOperation("node/edge-node/membership/detail", "response"),
			want:    true,
		},
		{
			name:    "twin/cloud_updated message",
			message: beehivemodel.NewMessage("").SetResourceOperation("node/edge-node/twin/cloud_updated/detail", "response"),
			want:    true,
		},
		{
			name:    "serviceaccounttoken message",
			message: beehivemodel.NewMessage("").SetResourceOperation("node/edge-node/default/serviceaccounttoken/default", "response"),
			want:    true,
		},
		{
			name:    "volume operation message",
			message: beehivemodel.NewMessage("").SetResourceOperation("node/edge-node/volume/volume-test", "createvolume"),
			want:    true,
		},
		{
			name:    "applicationResponse message",
			message: beehivemodel.NewMessage("").SetResourceOperation("/node/edge-test/ignore/Application/ignore", "applicationResponse"),
			want:    true,
		},
		{
			name:    "user data message",
			message: beehivemodel.NewMessage("router").SetRoute("", "user"),
			want:    true,
		},
		{
			name:    "response ok message",
			message: beehivemodel.NewMessage("").SetResourceOperation("node/edge-node/default/node/edge-node", "response").FillBody("OK"),
			want:    true,
		},
		{
			name:    "node message",
			message: beehivemodel.NewMessage("").SetResourceOperation("node/edge-node/default/node/edge-node", "response").SetRoute("edgecontroller", "resource"),
			want:    true,
		},
		{
			name:    "response error message",
			message: beehivemodel.NewMessage("").SetResourceOperation("node/edge-node/default/node/edge-node", "response").FillBody(fmt.Errorf("error")),
			want:    true,
		},
		{
			name:    "normal pod update",
			message: beehivemodel.NewMessage("").SetResourceOperation("node/edge-node/default/pod/test-pod", "update").SetRoute("edgecontroller", "resource"),
			want:    false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := noAckRequired(tt.message); got != tt.want {
				t.Errorf("noAckRequired() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestGetNodeID(t *testing.T) {
	tests := []struct {
		name    string
		message *beehivemodel.Message
		want    string
		wantErr bool
	}{
		{
			name:    "normal message",
			message: beehivemodel.NewMessage("").SetResourceOperation("node/edge-node/default/pod/test-pod", "update").SetRoute("edgecontroller", "resource"),
			want:    "edge-node",
			wantErr: false,
		},
		{
			name:    "normal message",
			message: beehivemodel.NewMessage("").SetResourceOperation("node/edge-node/default/configmap/kube-root-ca.crt", "update").SetRoute("edgecontroller", "resource"),
			want:    "edge-node",
			wantErr: false,
		},
		{
			name:    "normal message",
			message: beehivemodel.NewMessage("").SetResourceOperation("node/edge-node/membership/detail", "update").SetRoute("devicecontroller", "resource"),
			want:    "edge-node",
			wantErr: false,
		},
		{
			name:    "bad message",
			message: beehivemodel.NewMessage("").SetResourceOperation("edge-node/membership/detail", "update").SetRoute("edgecontroller", "resource"),
			want:    "",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := GetNodeID(tt.message)
			if (err != nil) != tt.wantErr {
				t.Errorf("GetNodeID() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("GetNodeID() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestEnqueueAckMessage(t *testing.T) {
	normalMsg1 := tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "update")
	normalMsg2 := tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "update")
	normalMsg3 := tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestDiffPodUID, "3"), "update")
	deleteMsg := tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "4"), "delete")
	respMsg := tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "5"), "response")
	invalidMsg := tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, ""), "update")

	tests := []tf.TestCase{
		{
			Name:                 "invalid message arrives",
			InitialObjectSyncs:   tf.NoObjectSyncs,
			ReactorErrors:        tf.NoErrors,
			InitialMessages:      []*beehivemodel.Message{},
			CurrentArriveMessage: invalidMsg,
			ExpectedObjectSyncs:  tf.NoObjectSyncs,
			ExpectedStoreMessage: nil,
		},
		{
			Name: "delete resource message arrives",
			InitialObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			},
			ReactorErrors:        tf.NoErrors,
			InitialMessages:      []*beehivemodel.Message{},
			CurrentArriveMessage: deleteMsg,
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			},
			ExpectedStoreMessage: deleteMsg,
		},
		{
			Name: "response message arrives",
			InitialObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			},
			ReactorErrors:        tf.NoErrors,
			InitialMessages:      []*beehivemodel.Message{},
			CurrentArriveMessage: respMsg,
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			},
			ExpectedStoreMessage: respMsg,
		},
		{
			Name:                 "new message first arrives and no message in store",
			InitialObjectSyncs:   tf.NoObjectSyncs,
			ReactorErrors:        tf.NoErrors,
			InitialMessages:      []*beehivemodel.Message{},
			CurrentArriveMessage: normalMsg1,
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "0"), "Pod"),
			},
			ExpectedStoreMessage: normalMsg1,
		},
		{
			Name: "message with large resource version than already exist objectSync arrives, no message in store",
			InitialObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			},
			ReactorErrors:        tf.NoErrors,
			InitialMessages:      []*beehivemodel.Message{},
			CurrentArriveMessage: normalMsg2,
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			},
			ExpectedStoreMessage: normalMsg2,
		},
		{
			Name: "message with small resource version than already exist objectSync arrives, no message in store",
			InitialObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "Pod"),
			},
			ReactorErrors:        tf.NoErrors,
			InitialMessages:      []*beehivemodel.Message{},
			CurrentArriveMessage: normalMsg1,
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "Pod"),
			},
			ExpectedStoreMessage: nil,
		},
		{
			Name: "message already exist in store and new message that resource version large than exist arrives",
			InitialObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			},
			ReactorErrors:        tf.NoErrors,
			InitialMessages:      []*beehivemodel.Message{normalMsg1},
			CurrentArriveMessage: normalMsg2,
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			},
			ExpectedStoreMessage: normalMsg2,
		},
		{
			Name: "message already exist in store and new message that resource version less than exist arrives",
			InitialObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "Pod"),
			},
			ReactorErrors:        tf.NoErrors,
			InitialMessages:      []*beehivemodel.Message{normalMsg2},
			CurrentArriveMessage: normalMsg1,
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "Pod"),
			},
			ExpectedStoreMessage: normalMsg2,
		},
		{
			Name: "message already exist in store and new delete resource message arrives",
			InitialObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "Pod"),
			},
			ReactorErrors:        tf.NoErrors,
			InitialMessages:      []*beehivemodel.Message{normalMsg2},
			CurrentArriveMessage: deleteMsg,
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "Pod"),
			},
			ExpectedStoreMessage: deleteMsg,
		},
		{
			Name: "delete message already exist in store and new message with same resource name but diff UID arrives",
			InitialObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "Pod"),
			},
			ReactorErrors:        tf.NoErrors,
			InitialMessages:      []*beehivemodel.Message{normalMsg2},
			CurrentArriveMessage: normalMsg3,
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "Pod"),
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestDiffPodUID, "0"), "Pod"),
			},
			ExpectedStoreMessage: normalMsg3,
		},
	}

	executeTest := func(t *testing.T, test tf.TestCase) {
		// Initialize the dispatcher
		client := &fake.Clientset{}

		nmp := common.InitNodeMessagePool(tf.TestNodeID)
		mockController := gomock.NewController(t)
		defer mockController.Finish()

		mockConn := mockcon.NewMockConnection(mockController)
		nodeSession := session.NewNodeSession(tf.TestNodeID, tf.TestProjectID, mockConn, tf.KeepaliveInterval, nmp, client)

		manager := session.NewSessionManager(10)
		manager.AddSession(nodeSession)

		// init objectSync lister.
		objectSyncIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
		for _, objectSync := range test.InitialObjectSyncs {
			_ = objectSyncIndexer.Add(objectSync)
		}
		objectSyncLister := synclisters.NewObjectSyncLister(objectSyncIndexer)

		clusterObjectSyncIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
		clusterObjectSyncLister := synclisters.NewClusterObjectSyncLister(clusterObjectSyncIndexer)

		reactor := tf.NewObjectSyncReactor(client, test.ReactorErrors)
		reactor.AddObjectSyncs(test.InitialObjectSyncs)

		dispatcher := &messageDispatcher{
			reliableClient:          client,
			SessionManager:          manager,
			objectSyncLister:        objectSyncLister,
			clusterObjectSyncLister: clusterObjectSyncLister,
		}

		dispatcher.AddNodeMessagePool(tf.TestNodeID, nmp)

		// Add init message to node message pool
		for _, msg := range test.InitialMessages {
			messageKey, _ := common.AckMessageKeyFunc(msg)
			if err := nmp.AckMessageStore.Add(msg); err != nil {
				klog.Errorf("fail to add message %v nodeStore, err: %v", msg, err)
				return
			}
			nmp.AckMessageQueue.Add(messageKey)
		}

		dispatcher.enqueueAckMessage(tf.TestNodeID, test.CurrentArriveMessage)

		// Evaluate results
		if err := reactor.CheckObjectSyncs(test.ExpectedObjectSyncs); err != nil {
			t.Errorf("Test %q: %v", test.Name, err)
		}

		item, _, _ := nmp.AckMessageStore.Get(test.CurrentArriveMessage)
		if item == nil && test.ExpectedStoreMessage == nil {
			return
		}

		gotMessage := item.(*beehivemodel.Message)

		if !reflect.DeepEqual(gotMessage, test.ExpectedStoreMessage) {
			t.Errorf("Test %q: expected: %+v, got %+v", test.Name, test.ExpectedStoreMessage, gotMessage)
		}
	}

	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			executeTest(t, test)
		})
	}
}

func TestEnqueueAckMessageInitializesExistingObjectSyncAfterCreateRace(t *testing.T) {
	client := fake.NewSimpleClientset()
	nmp := common.InitNodeMessagePool(tf.TestNodeID)
	manager := session.NewSessionManager(10)
	manager.AddSession(session.NewNodeSession(tf.TestNodeID, tf.TestProjectID, nil, tf.KeepaliveInterval, nmp, client))

	msg := tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "3"), "update")
	existingObjectSync := tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, ""), "Pod")
	existingObjectSync.Status.ObjectResourceVersion = ""
	if _, err := client.ReliablesyncsV1alpha1().ObjectSyncs(tf.TestNamespace).Create(
		context.Background(), existingObjectSync, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to seed objectSync: %v", err)
	}

	objectSyncLister := synclisters.NewObjectSyncLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{}))
	clusterObjectSyncLister := synclisters.NewClusterObjectSyncLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{}))
	dispatcher := &messageDispatcher{
		reliableClient:          client,
		SessionManager:          manager,
		objectSyncLister:        objectSyncLister,
		clusterObjectSyncLister: clusterObjectSyncLister,
	}
	dispatcher.AddNodeMessagePool(tf.TestNodeID, nmp)

	dispatcher.enqueueAckMessage(tf.TestNodeID, msg)

	if _, exists, _ := nmp.AckMessageStore.Get(msg); !exists {
		t.Fatalf("expected message to be enqueued after objectSync create race")
	}
	got, err := client.ReliablesyncsV1alpha1().ObjectSyncs(tf.TestNamespace).Get(
		context.Background(), existingObjectSync.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get objectSync: %v", err)
	}
	if got.Status.ObjectResourceVersion != "0" {
		t.Fatalf("expected existing objectSync status to be initialized to 0, got %q", got.Status.ObjectResourceVersion)
	}
}

func TestEnqueueCompletedAckMessageAfterCheckpointReset(t *testing.T) {
	for _, scoped := range []bool{true, false} {
		scope := "cluster"
		if scoped {
			scope = "namespace"
		}
		t.Run(scope, func(t *testing.T) {
			namespacedMsg, namespaced := newNamespacedObjectSyncSpecTestData(t, true)
			clusterMsg, cluster := newClusterObjectSyncSpecTestData(t, true)
			msg := namespacedMsg
			if !scoped {
				msg = clusterMsg
			}
			namespaced.Status.ObjectResourceVersion = "0"
			namespaced.SetResourceVersion("10")
			cluster.Status.ObjectResourceVersion = "0"
			cluster.SetResourceVersion("10")

			client, dispatcher := newObjectSyncSpecTestDispatcher(t, namespaced, cluster)
			pool := common.InitNodeMessagePool(tf.TestNodeID)
			t.Cleanup(pool.ShutDown)
			manager := session.NewSessionManager(10)
			manager.AddSession(session.NewNodeSession(tf.TestNodeID, tf.TestProjectID, nil, tf.KeepaliveInterval, pool, client))
			dispatcher.SessionManager = manager
			dispatcher.AddNodeMessagePool(tf.TestNodeID, pool)
			key, err := common.AckMessageKeyFunc(msg)
			if err != nil {
				t.Fatal(err)
			}
			if err := pool.AckMessageStore.Add(msg); err != nil {
				t.Fatal(err)
			}
			if err := pool.CompleteAckMessage(msg, "11"); err != nil {
				t.Fatal(err)
			}
			replay := beehivemodel.NewMessage("").SetResourceVersion(msg.GetResourceVersion()).
				BuildRouter(msg.GetSource(), msg.GetGroup(), msg.GetResource(), msg.GetOperation()).FillBody(msg.GetContent())

			dispatcher.enqueueAckMessage(tf.TestNodeID, replay)
			if pool.AckMessageQueue.Len() != 0 {
				t.Fatal("stale informer checkpoint queued a duplicate")
			}
			namespaced.SetResourceVersion("12")
			namespaced.Status.ObjectResourceVersion = msg.GetResourceVersion()
			cluster.SetResourceVersion("12")
			cluster.Status.ObjectResourceVersion = msg.GetResourceVersion()
			dispatcher.enqueueAckMessage(tf.TestNodeID, replay)
			if pool.AckMessageQueue.Len() != 0 {
				t.Fatal("up-to-date checkpoint queued a duplicate")
			}
			namespaced.SetResourceVersion("13")
			namespaced.Status.ObjectResourceVersion = "0"
			cluster.SetResourceVersion("13")
			cluster.Status.ObjectResourceVersion = "0"
			dispatcher.enqueueAckMessage(tf.TestNodeID, replay)
			if pool.AckMessageQueue.Len() != 1 {
				t.Fatal("reset checkpoint did not queue the same resource version")
			}
			queued, shutdown := pool.AckMessageQueue.Get()
			if queued != key || shutdown {
				t.Fatalf("unexpected queue item %v", queued)
			}
			pool.AckMessageQueue.Done(queued)

			// While the replay is in flight, a duplicate must not replace it.
			duplicate := beehivemodel.NewMessage("").SetResourceVersion(msg.GetResourceVersion()).
				BuildRouter(msg.GetSource(), msg.GetGroup(), msg.GetResource(), msg.GetOperation()).FillBody(msg.GetContent())
			dispatcher.enqueueAckMessage(tf.TestNodeID, duplicate)
			current, err := pool.GetAckMessage(key)
			if err != nil || current != replay || pool.AckMessageQueue.Len() != 0 {
				t.Fatal("duplicate changed the active replay")
			}
		})
	}
}

func TestEnqueueAckMessageInitializesExistingClusterObjectSyncAfterCreateRace(t *testing.T) {
	client := fake.NewSimpleClientset()
	nmp := common.InitNodeMessagePool(tf.TestNodeID)
	manager := session.NewSessionManager(10)
	manager.AddSession(session.NewNodeSession(tf.TestNodeID, tf.TestProjectID, nil, tf.KeepaliveInterval, nmp, client))

	msg := tf.NewNodeMessage(tf.NewTestNodeResource(tf.TestNodeID, tf.TestNodeUID, "3"), "update")
	existingClusterObjectSync := tf.NewClusterObjectSync(tf.NewTestNodeResource(tf.TestNodeID, tf.TestNodeUID, ""), "Node")
	existingClusterObjectSync.Status.ObjectResourceVersion = ""
	if _, err := client.ReliablesyncsV1alpha1().ClusterObjectSyncs().Create(
		context.Background(), existingClusterObjectSync, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to seed clusterObjectSync: %v", err)
	}

	objectSyncLister := synclisters.NewObjectSyncLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{}))
	clusterObjectSyncLister := synclisters.NewClusterObjectSyncLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{}))
	dispatcher := &messageDispatcher{
		reliableClient:          client,
		SessionManager:          manager,
		objectSyncLister:        objectSyncLister,
		clusterObjectSyncLister: clusterObjectSyncLister,
	}
	dispatcher.AddNodeMessagePool(tf.TestNodeID, nmp)

	dispatcher.enqueueAckMessage(tf.TestNodeID, msg)

	if _, exists, _ := nmp.AckMessageStore.Get(msg); !exists {
		t.Fatalf("expected message to be enqueued after clusterObjectSync create race")
	}
	got, err := client.ReliablesyncsV1alpha1().ClusterObjectSyncs().Get(
		context.Background(), existingClusterObjectSync.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get clusterObjectSync: %v", err)
	}
	if got.Status.ObjectResourceVersion != "0" {
		t.Fatalf("expected existing clusterObjectSync status to be initialized to 0, got %q", got.Status.ObjectResourceVersion)
	}
}

func TestEnqueueAckMessagePersistsServiceAccountAccessWithoutLocalSession(t *testing.T) {
	for _, operation := range []string{beehivemodel.UpdateOperation, beehivemodel.DeleteOperation} {
		t.Run(operation, func(t *testing.T) {
			assertServiceAccountAccessSyncPoint(t, operation)
		})
	}
}

func assertServiceAccountAccessSyncPoint(t *testing.T, operation string) {
	t.Helper()
	client := fake.NewSimpleClientset()
	manager := session.NewSessionManager(10)

	serviceAccountAccess := &policyv1alpha1.ServiceAccountAccess{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "orangepi-agent",
			Namespace:       tf.TestNamespace,
			UID:             types.UID("saa-uid"),
			ResourceVersion: "3",
		},
	}
	msg := beehivemodel.NewMessage("").
		SetResourceVersion(serviceAccountAccess.ResourceVersion).
		FillBody(serviceAccountAccess).
		BuildRouter("policycontroller", "resource", "node/"+tf.TestNodeID+"/"+tf.TestNamespace+"/serviceaccountaccess/orangepi-agent", operation)
	objectSyncLister := synclisters.NewObjectSyncLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{}))
	clusterObjectSyncLister := synclisters.NewClusterObjectSyncLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{}))
	dispatcher := &messageDispatcher{
		reliableClient:          client,
		SessionManager:          manager,
		objectSyncLister:        objectSyncLister,
		clusterObjectSyncLister: clusterObjectSyncLister,
	}

	dispatcher.enqueueAckMessage(tf.TestNodeID, msg)

	if _, exists := dispatcher.NodeMessagePools.Load(tf.TestNodeID); exists {
		t.Fatalf("expected dispatcher not to create a local message pool without a node session")
	}
	objectSyncName := synccontroller.BuildObjectSyncName(tf.TestNodeID, string(serviceAccountAccess.UID))
	got, err := client.ReliablesyncsV1alpha1().ObjectSyncs(tf.TestNamespace).Get(
		context.Background(), objectSyncName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected shared objectSync to be persisted without a local node session: %v", err)
	}
	if got.Spec.ObjectAPIVersion != "policy.kubeedge.io/v1alpha1" ||
		got.Spec.ObjectKind != "ServiceAccountAccess" ||
		got.Spec.ObjectName != serviceAccountAccess.Name {
		t.Fatalf("unexpected objectSync spec: %#v", got.Spec)
	}
	if got.Status.ObjectResourceVersion != "0" {
		t.Fatalf("expected new objectSync status to be initialized to 0, got %q", got.Status.ObjectResourceVersion)
	}
}

func TestEnqueueAckMessagePersistsClusterObjectSyncWithoutLocalSession(t *testing.T) {
	client := fake.NewSimpleClientset()
	manager := session.NewSessionManager(10)

	node := tf.NewTestNodeResource(tf.TestNodeID, tf.TestNodeUID, "3")
	msg := tf.NewNodeMessage(node, "update")
	objectSyncLister := synclisters.NewObjectSyncLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{}))
	clusterObjectSyncLister := synclisters.NewClusterObjectSyncLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{}))
	dispatcher := &messageDispatcher{
		reliableClient:          client,
		SessionManager:          manager,
		objectSyncLister:        objectSyncLister,
		clusterObjectSyncLister: clusterObjectSyncLister,
	}

	dispatcher.enqueueAckMessage(tf.TestNodeID, msg)

	if _, exists := dispatcher.NodeMessagePools.Load(tf.TestNodeID); exists {
		t.Fatalf("expected dispatcher not to create a local message pool without a node session")
	}
	clusterObjectSyncName := synccontroller.BuildObjectSyncName(tf.TestNodeID, string(node.UID))
	got, err := client.ReliablesyncsV1alpha1().ClusterObjectSyncs().Get(
		context.Background(), clusterObjectSyncName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected shared clusterObjectSync to be persisted without a local node session: %v", err)
	}
	if got.Spec.ObjectAPIVersion != "v1" ||
		got.Spec.ObjectKind != "Node" ||
		got.Spec.ObjectName != node.Name {
		t.Fatalf("unexpected clusterObjectSync spec: %#v", got.Spec)
	}
	if got.Status.ObjectResourceVersion != "0" {
		t.Fatalf("expected new clusterObjectSync status to be initialized to 0, got %q", got.Status.ObjectResourceVersion)
	}
}

func TestEnqueueNamespacedResourceSkipsAPIForInitializedObjectSync(t *testing.T) {
	msg, objectSync := newNamespacedObjectSyncSpecTestData(t, true)
	client, dispatcher := newObjectSyncSpecTestDispatcher(t, objectSync, nil)

	if !dispatcher.enqueueNamespacedResource(tf.TestNodeID, msg) {
		t.Fatal("expected newer message to be enqueued")
	}
	if actions := client.Actions(); len(actions) != 0 {
		t.Fatalf("expected initialized hot path to avoid API calls, got %v", actions)
	}
}

func TestEnqueueNonNamespacedResourceSkipsAPIForInitializedClusterObjectSync(t *testing.T) {
	msg, clusterObjectSync := newClusterObjectSyncSpecTestData(t, true)
	client, dispatcher := newObjectSyncSpecTestDispatcher(t, nil, clusterObjectSync)

	if !dispatcher.enqueueNonNamespacedResource(tf.TestNodeID, msg) {
		t.Fatal("expected newer message to be enqueued")
	}
	if actions := client.Actions(); len(actions) != 0 {
		t.Fatalf("expected initialized hot path to avoid API calls, got %v", actions)
	}
}

func TestEnqueueNamespacedResourceBackfillsMissingObjectSyncSpec(t *testing.T) {
	msg, objectSync := newNamespacedObjectSyncSpecTestData(t, false)
	client, dispatcher := newObjectSyncSpecTestDispatcher(t, objectSync, nil)

	if !dispatcher.enqueueNamespacedResource(tf.TestNodeID, msg) {
		t.Fatal("expected newer message to be enqueued after spec backfill")
	}
	assertBackfillActions(t, client.Actions())

	got, err := client.ReliablesyncsV1alpha1().ObjectSyncs(tf.TestNamespace).
		Get(context.Background(), objectSync.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get objectSync: %v", err)
	}
	assertObjectSyncSpec(t, got.Spec, "policy.kubeedge.io/v1alpha1", "ServiceAccountAccess", "orangepi-agent")
}

func TestEnqueueNonNamespacedResourceBackfillsMissingClusterObjectSyncSpec(t *testing.T) {
	msg, clusterObjectSync := newClusterObjectSyncSpecTestData(t, false)
	client, dispatcher := newObjectSyncSpecTestDispatcher(t, nil, clusterObjectSync)

	if !dispatcher.enqueueNonNamespacedResource(tf.TestNodeID, msg) {
		t.Fatal("expected newer message to be enqueued after spec backfill")
	}
	assertBackfillActions(t, client.Actions())

	got, err := client.ReliablesyncsV1alpha1().ClusterObjectSyncs().
		Get(context.Background(), clusterObjectSync.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get clusterObjectSync: %v", err)
	}
	assertObjectSyncSpec(t, got.Spec, "v1", "Node", "test-resource-node")
}

func newNamespacedObjectSyncSpecTestData(t *testing.T, completeSpec bool) (*beehivemodel.Message, *v1alpha1.ObjectSync) {
	t.Helper()
	resource := &policyv1alpha1.ServiceAccountAccess{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "orangepi-agent",
			Namespace:       tf.TestNamespace,
			UID:             types.UID("service-account-access-uid"),
			ResourceVersion: "3",
		},
	}
	messageResource, err := messagelayer.BuildResource(
		tf.TestNodeID, resource.Namespace, "serviceaccountaccess", resource.Name)
	if err != nil {
		t.Fatalf("failed to build message resource: %v", err)
	}
	msg := beehivemodel.NewMessage("").
		SetResourceVersion(resource.ResourceVersion).
		FillBody(resource).
		BuildRouter("policycontroller", "resource", messageResource, "update")

	spec := v1alpha1.ObjectSyncSpec{ObjectName: resource.Name}
	if completeSpec {
		spec.ObjectAPIVersion = "policy.kubeedge.io/v1alpha1"
		spec.ObjectKind = "ServiceAccountAccess"
	}
	return msg, &v1alpha1.ObjectSync{
		ObjectMeta: metav1.ObjectMeta{
			Name:      synccontroller.BuildObjectSyncName(tf.TestNodeID, string(resource.UID)),
			Namespace: resource.Namespace,
		},
		Spec: spec,
		Status: v1alpha1.ObjectSyncStatus{
			ObjectResourceVersion: "2",
		},
	}
}

func newClusterObjectSyncSpecTestData(t *testing.T, completeSpec bool) (*beehivemodel.Message, *v1alpha1.ClusterObjectSync) {
	t.Helper()
	resource := &corev1.Node{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
		ObjectMeta: metav1.ObjectMeta{
			Name:            "test-resource-node",
			UID:             types.UID("node-uid"),
			ResourceVersion: "3",
		},
	}
	messageResource, err := messagelayer.BuildResource(
		tf.TestNodeID, models.NullNamespace, "node", resource.Name)
	if err != nil {
		t.Fatalf("failed to build message resource: %v", err)
	}
	msg := beehivemodel.NewMessage("").
		SetResourceVersion(resource.ResourceVersion).
		FillBody(resource).
		BuildRouter("edgecontroller", "resource", messageResource, "update")

	spec := v1alpha1.ObjectSyncSpec{ObjectName: resource.Name}
	if completeSpec {
		spec.ObjectAPIVersion = "v1"
		spec.ObjectKind = "Node"
	}
	return msg, &v1alpha1.ClusterObjectSync{
		ObjectMeta: metav1.ObjectMeta{
			Name: synccontroller.BuildObjectSyncName(tf.TestNodeID, string(resource.UID)),
		},
		Spec: spec,
		Status: v1alpha1.ObjectSyncStatus{
			ObjectResourceVersion: "2",
		},
	}
}

func newObjectSyncSpecTestDispatcher(
	t *testing.T,
	objectSync *v1alpha1.ObjectSync,
	clusterObjectSync *v1alpha1.ClusterObjectSync,
) (*fake.Clientset, *messageDispatcher) {
	t.Helper()
	objects := make([]runtime.Object, 0, 2)
	objectSyncIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	clusterObjectSyncIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	if objectSync != nil {
		objects = append(objects, objectSync.DeepCopy())
		if err := objectSyncIndexer.Add(objectSync); err != nil {
			t.Fatalf("failed to seed objectSync lister: %v", err)
		}
	}
	if clusterObjectSync != nil {
		objects = append(objects, clusterObjectSync.DeepCopy())
		if err := clusterObjectSyncIndexer.Add(clusterObjectSync); err != nil {
			t.Fatalf("failed to seed clusterObjectSync lister: %v", err)
		}
	}

	client := fake.NewSimpleClientset(objects...)
	client.ClearActions()
	return client, &messageDispatcher{
		reliableClient:          client,
		objectSyncLister:        synclisters.NewObjectSyncLister(objectSyncIndexer),
		clusterObjectSyncLister: synclisters.NewClusterObjectSyncLister(clusterObjectSyncIndexer),
	}
}

func assertBackfillActions(t *testing.T, actions []ktesting.Action) {
	t.Helper()
	if len(actions) != 2 || actions[0].GetVerb() != "get" || actions[1].GetVerb() != "update" {
		t.Fatalf("expected get and update backfill actions, got %v", actions)
	}
}

func assertObjectSyncSpec(t *testing.T, spec v1alpha1.ObjectSyncSpec, apiVersion, kind, name string) {
	t.Helper()
	if spec.ObjectAPIVersion != apiVersion || spec.ObjectKind != kind || spec.ObjectName != name {
		t.Fatalf("unexpected objectSync spec: %#v", spec)
	}
}

func TestGetAddNodeMessagePool(t *testing.T) {
	// Initialize the dispatcher
	client := &fake.Clientset{}
	manager := session.NewSessionManager(10)

	objectSyncInformer := syncinformer.NewSharedInformerFactory(client, 0).Reliablesyncs().V1alpha1().ObjectSyncs()
	clusterObjectSyncInformer := syncinformer.NewSharedInformerFactory(client, 0).Reliablesyncs().V1alpha1().ClusterObjectSyncs()

	dispatcher := NewMessageDispatcher(manager, objectSyncInformer.Lister(), clusterObjectSyncInformer.Lister(), client)

	nmp := common.InitNodeMessagePool(tf.TestNodeID)
	dispatcher.AddNodeMessagePool(tf.TestNodeID, nmp)

	actualPool := dispatcher.GetNodeMessagePool(tf.TestNodeID)

	if actualPool != nmp {
		t.Errorf("expected: %#v, got: %#v", nmp, actualPool)
	}
}

func TestDeleteNodeMessagePool(t *testing.T) {
	// Initialize the dispatcher
	client := &fake.Clientset{}
	manager := session.NewSessionManager(10)

	objectSyncInformer := syncinformer.NewSharedInformerFactory(client, 0).Reliablesyncs().V1alpha1().ObjectSyncs()
	clusterObjectSyncInformer := syncinformer.NewSharedInformerFactory(client, 0).Reliablesyncs().V1alpha1().ClusterObjectSyncs()

	dispatcher := &messageDispatcher{
		reliableClient:          client,
		SessionManager:          manager,
		objectSyncLister:        objectSyncInformer.Lister(),
		clusterObjectSyncLister: clusterObjectSyncInformer.Lister(),
	}

	nmp := common.InitNodeMessagePool(tf.TestNodeID)
	dispatcher.AddNodeMessagePool(tf.TestNodeID, nmp)
	dispatcher.DeleteNodeMessagePool(tf.TestNodeID, nmp)

	_, exist := dispatcher.NodeMessagePools.Load(tf.TestNodeID)
	if exist {
		t.Errorf("expected pool not exist but got it")
	}
}

func TestNodeTaskReportMatchesSession(t *testing.T) {
	const resource = "operations.kubeedge.io/v1alpha2/configupdatejob/job~uid/node/node-one"
	if !nodeTaskReportMatchesSession(resource, "node-one") {
		t.Fatal("valid report was rejected")
	}
	if nodeTaskReportMatchesSession(resource, "node-two") || nodeTaskReportMatchesSession(resource, "") {
		t.Fatal("report was accepted for a different or missing session identity")
	}
}
