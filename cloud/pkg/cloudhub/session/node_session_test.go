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

package session

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/klog/v2"

	"github.com/kubeedge/api/apis/reliablesyncs/v1alpha1"
	reliableclient "github.com/kubeedge/api/client/clientset/versioned"
	"github.com/kubeedge/api/client/clientset/versioned/fake"
	beehivemodel "github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common"
	tf "github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common/testing"
	"github.com/kubeedge/kubeedge/cloud/pkg/synccontroller"
	"github.com/kubeedge/kubeedge/pkg/nodetask"
	mockcon "github.com/kubeedge/kubeedge/pkg/viaduct/pkg/conn/testing"
)

func TestNodeSessionKeepAliveCheck(t *testing.T) {
	tests := []struct {
		// Name of the test, for logging
		name                  string
		SendKeepaliveInterval time.Duration
		SimulateNormal        bool
	}{
		{
			name:                  "Send keepalive normally",
			SendKeepaliveInterval: tf.NormalSendKeepaliveInterval,
			SimulateNormal:        true,
		},
		{
			name:                  "Send keepalive exception",
			SendKeepaliveInterval: tf.AbnormalSendKeepaliveInterval,
			SimulateNormal:        false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Initialize the node session
			client := &fake.Clientset{}

			wg := sync.WaitGroup{}
			stopCh := make(chan struct{})

			session, mockController, _ := openNodeSession(t, &wg, stopCh, tt.SendKeepaliveInterval, client)
			defer mockController.Finish()

			if tt.SimulateNormal {
				after := time.After(5 * time.Second)
				checkTicker := time.NewTicker(tt.SendKeepaliveInterval)

			TEST:
				for {
					select {
					case <-after:
						close(stopCh)
						wg.Wait()
						break TEST
					case <-checkTicker.C:
						if session.GetTerminateErr() != NoErr {
							t.Errorf("Expected %d got %d", NoErr, session.terminateErr)
						}
					}
				}
			} else {
				time.Sleep(tt.SendKeepaliveInterval)

				close(stopCh)
				wg.Wait()

				if session.GetTerminateErr() != TransportErr {
					t.Errorf("Expected %d got %d", TransportErr, session.terminateErr)
				}
			}
		})
	}
}

func TestStaleAuthorizationDeleteAckPreservesNewDelivery(t *testing.T) {
	ctx := context.Background()
	const namespace = "apps"
	const uid = "access-uid"
	object := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{UID: uid}}
	record := &v1alpha1.ObjectSync{ObjectMeta: metav1.ObjectMeta{
		Name: "edge-a." + uid, Namespace: namespace, UID: "record-uid", ResourceVersion: "8",
	}}
	record.Status.ObjectResourceVersion = "12"
	client := fake.NewSimpleClientset(record)
	pool := common.InitNodeMessagePool("edge-a")
	t.Cleanup(pool.ShutDown)
	ns := &NodeSession{reliableClient: client, nodeMessagePool: pool}
	resource := "node/edge-a/apps/serviceaccountaccess/agent"
	old := beehivemodel.NewMessage("").BuildRouter("policycontroller", "resource", resource, beehivemodel.DeleteOperation).
		SetResourceVersion("11").FillBody(object)
	next := beehivemodel.NewMessage("").BuildRouter("policycontroller", "resource", resource, beehivemodel.UpdateOperation).
		SetResourceVersion("12").FillBody(object)
	require.NoError(t, pool.AddAckMessage(next))

	ns.deleteSuccessPoint(namespace, record.Name, old)
	point, err := client.ReliablesyncsV1alpha1().ObjectSyncs(namespace).Get(ctx, record.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "12", point.Status.ObjectResourceVersion)
	queued, err := pool.GetAckMessage(uid)
	require.NoError(t, err)
	require.Equal(t, next.GetID(), queued.GetID())

	// A revocation can be reserved before the replacement grant is acknowledged.
	point.Status.ObjectResourceVersion = "10"
	point.Annotations = map[string]string{synccontroller.ServiceAccountAccessRevocationRevision: "12"}
	_, err = client.ReliablesyncsV1alpha1().ObjectSyncs(namespace).Update(ctx, point, metav1.UpdateOptions{})
	require.NoError(t, err)
	ns.deleteSuccessPoint(namespace, record.Name, old)
	_, err = client.ReliablesyncsV1alpha1().ObjectSyncs(namespace).Get(ctx, record.Name, metav1.GetOptions{})
	require.NoError(t, err)

	current := beehivemodel.NewMessage("").BuildRouter("policycontroller", "resource", resource, beehivemodel.DeleteOperation).
		SetResourceVersion("13").FillBody(object)
	require.NoError(t, pool.AddAckMessage(current))
	ns.deleteSuccessPoint(namespace, record.Name, current)
	_, err = client.ReliablesyncsV1alpha1().ObjectSyncs(namespace).Get(ctx, record.Name, metav1.GetOptions{})
	require.True(t, apierrors.IsNotFound(err), err)
	_, err = pool.GetAckMessage(uid)
	require.Error(t, err)
}

func TestSendNodeTaskRequiresAnActiveLocalSession(t *testing.T) {
	manager := NewSessionManager(10)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	manager.NodeSessions.Store("closed", &NodeSession{ctx: ctx})
	message := *beehivemodel.NewMessage("")
	require.ErrorIs(t, manager.SendNodeTask("moved", message), nodetask.ErrNoLocalSession)
	require.ErrorIs(t, manager.SendNodeTask("closed", message), nodetask.ErrNoLocalSession)

	mock := mockcon.NewMockConnection(gomock.NewController(t))
	mock.EXPECT().WriteMessageAsync(&message).Return(errors.New("transport write failed"))
	manager.NodeSessions.Store("connected", &NodeSession{ctx: context.Background(), connection: mock})
	require.ErrorIs(t, manager.SendNodeTask("connected", message), nodetask.ErrDeliveryUncertain)
}

func TestNodeSessionSendNoAckMessage(t *testing.T) {
	tests := []struct {
		// Name of the test, for logging
		name            string
		InitialMessages []*beehivemodel.Message
		SimulateNormal  bool
	}{
		{
			name:           "Send no ack message normally",
			SimulateNormal: true,
			InitialMessages: []*beehivemodel.Message{
				tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "response"),
			},
		},
		{
			name:           "Send no ack message exception",
			SimulateNormal: false,
			InitialMessages: []*beehivemodel.Message{
				tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "response"),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Initialize the node session
			client := &fake.Clientset{}

			wg := sync.WaitGroup{}
			stopCh := make(chan struct{})

			session, mockController, mockConn := openNodeSession(t, &wg, stopCh, tf.NormalSendKeepaliveInterval, client)
			defer mockController.Finish()

			if tt.SimulateNormal {
				mockConn.EXPECT().WriteMessageAsync(gomock.Any()).Return(nil).Times(1)
			} else {
				mockConn.EXPECT().WriteMessageAsync(gomock.Any()).Return(errors.New("write err")).Times(1)
			}

			go func() {
				for _, message := range tt.InitialMessages {
					enqueueNoAckMessage(session.nodeMessagePool, message)
				}
			}()

			// sleep 2 second to wait the message send
			time.Sleep(2 * time.Second)

			close(stopCh)
			session.Terminating()
			wg.Wait()

			if !tt.SimulateNormal {
				gotErr := session.GetTerminateErr()
				if gotErr != TransportErr {
					t.Errorf("Test %q: expected %d, got %d", tt.name, TransportErr, gotErr)
				}
			}
		})
	}
}

// Test the real nodeSession SendAckMessage methods with a fake API server
// and a fake connection. we call func `enqueueAckMessage` to simulate
// resource update message that comes from edgeController module.
func TestNodeSessionSendAckMessage(t *testing.T) {
	tests := []tf.TestCase{
		{
			Name:               "create single pod normally",
			InitialObjectSyncs: tf.NoObjectSyncs,
			ReactorErrors:      tf.NoErrors,
			InitialMessages: []*beehivemodel.Message{
				tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "update"),
			},
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			},
			SimulateMessageFunc: normalSimulateMessageFunc,
		},
		{
			Name:               "create multi resource normally",
			InitialObjectSyncs: tf.NoObjectSyncs,
			ReactorErrors:      tf.NoErrors,
			InitialMessages: []*beehivemodel.Message{
				tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "update"),
				tf.NewConfigMapMessage(tf.NewTestConfigMapResource(tf.TestConfigMapName, tf.TestConfigMapUID, "2"), "update"),
			},
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
				tf.NewObjectSync(tf.NewTestConfigMapResource(tf.TestConfigMapName, tf.TestConfigMapUID, "2"), "ConfigMap"),
			},
			SimulateMessageFunc: normalSimulateMessageFunc,
		},
		{
			Name: "Update running pods normally",
			InitialObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			},
			ReactorErrors: tf.NoErrors,
			InitialMessages: []*beehivemodel.Message{
				tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "update"),
			},
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "Pod"),
			},
			SimulateMessageFunc: normalSimulateMessageFunc,
		},
		{
			Name: "Update multi resource normally",
			InitialObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
				tf.NewObjectSync(tf.NewTestConfigMapResource(tf.TestConfigMapName, tf.TestConfigMapUID, "2"), "ConfigMap"),
			},
			ReactorErrors: tf.NoErrors,
			InitialMessages: []*beehivemodel.Message{
				tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "3"), "update"),
				tf.NewConfigMapMessage(tf.NewTestConfigMapResource(tf.TestConfigMapName, tf.TestConfigMapUID, "4"), "update"),
			},
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "3"), "Pod"),
				tf.NewObjectSync(tf.NewTestConfigMapResource(tf.TestConfigMapName, tf.TestConfigMapUID, "4"), "ConfigMap"),
			},
			SimulateMessageFunc: normalSimulateMessageFunc,
		},
		{
			Name: "delete pod normally",
			InitialObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			},
			ReactorErrors: tf.NoErrors,
			InitialMessages: []*beehivemodel.Message{
				tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "delete"),
			},
			ExpectedObjectSyncs: tf.NoObjectSyncs,
			SimulateMessageFunc: normalSimulateMessageFunc,
		},
		{
			Name: "delete multi resource normally",
			InitialObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
				tf.NewObjectSync(tf.NewTestConfigMapResource(tf.TestConfigMapName, tf.TestConfigMapUID, "2"), "ConfigMap"),
			},
			ReactorErrors: tf.NoErrors,
			InitialMessages: []*beehivemodel.Message{
				tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "3"), "delete"),
				tf.NewConfigMapMessage(tf.NewTestConfigMapResource(tf.TestConfigMapName, tf.TestConfigMapUID, "4"), "delete"),
			},
			ExpectedObjectSyncs: tf.NoObjectSyncs,
			SimulateMessageFunc: normalSimulateMessageFunc,
		},
		{
			Name: "update running pod but update objectSync fail, retry success",
			InitialObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			},
			ReactorErrors: []tf.ReactorError{{Verb: "update", Resource: "objectsyncs", Error: errors.New("update err")}},
			InitialMessages: []*beehivemodel.Message{
				tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "update"),
				// The second message simulate that comes from syncController.
				tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "update"),
			},
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "Pod"),
			},
			SimulateMessageFunc: func(pool *common.NodeMessagePool, messages []*beehivemodel.Message) {
				for _, message := range messages {
					enqueueAckMessage(pool, message)
					time.Sleep(1 * time.Second)
				}
			},
		},
		{
			// if node connection is lost and the node will reconnected, syncController will retry send the message
			Name: "Update running pods, but the node connection is lost",
			InitialObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			},
			ReactorErrors: tf.NoErrors,
			InitialMessages: []*beehivemodel.Message{
				tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "2"), "update"),
			},
			ExpectedObjectSyncs: []*v1alpha1.ObjectSync{
				tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "1"), "Pod"),
			},
			SimulateMessageFunc:  normalSimulateMessageFunc,
			InjectedConnErrTimes: 1,
		},
	}

	executeTest := func(t *testing.T, test tf.TestCase) {
		// Initialize the node session
		client := &fake.Clientset{}

		wg := sync.WaitGroup{}
		stopCh := make(chan struct{})

		session, mockController, mockConn := openNodeSession(t, &wg, stopCh, tf.NormalSendKeepaliveInterval, client)
		defer mockController.Finish()

		// set mock expected
		if test.InjectedConnErrTimes > 0 {
			mockConn.EXPECT().WriteMessageAsync(gomock.Any()).
				Return(errors.New("write err")).Times(test.InjectedConnErrTimes)
		}

		mockConn.EXPECT().WriteMessageAsync(gomock.Any()).DoAndReturn(func(msg *beehivemodel.Message) error {
			session.ReceiveMessageAck(msg.GetID())
			return nil
		}).AnyTimes()

		reactor := tf.NewObjectSyncReactor(client, test.ReactorErrors)
		reactor.AddObjectSyncs(test.InitialObjectSyncs)

		wg.Add(1)
		// Simulate downstream message from edge controller
		go func() {
			defer wg.Done()
			test.SimulateMessageFunc(session.nodeMessagePool, test.InitialMessages)
		}()

		// sleep 2 second to wait the message send
		time.Sleep(2 * time.Second)

		evaluateTestResults(reactor, test, t)

		close(stopCh)
		session.Terminating()
		wg.Wait()
	}

	for _, test := range tests {
		test := test
		t.Run(test.Name, func(t *testing.T) {
			executeTest(t, test)
		})
	}
}

func TestSaveNamespaceResourceSuccessDoesNotMoveObjectSyncStatusBackward(t *testing.T) {
	client := fake.NewSimpleClientset()
	existingObjectSync := tf.NewObjectSync(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "5"), "Pod")
	if _, err := client.ReliablesyncsV1alpha1().ObjectSyncs(tf.TestNamespace).Create(
		context.Background(), existingObjectSync, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to seed objectSync: %v", err)
	}

	session := NewNodeSession(
		tf.TestNodeID,
		tf.TestProjectID,
		nil,
		tf.KeepaliveInterval,
		common.InitNodeMessagePool(tf.TestNodeID),
		client,
	)
	session.saveNamespaceResourceSuccess(tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "3"), "update"))

	got, err := client.ReliablesyncsV1alpha1().ObjectSyncs(tf.TestNamespace).Get(
		context.Background(), existingObjectSync.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get objectSync: %v", err)
	}
	if got.Status.ObjectResourceVersion != "5" {
		t.Fatalf("expected objectSync status to stay at 5, got %q", got.Status.ObjectResourceVersion)
	}
}

func TestSaveNonNamespaceResourceSuccessDoesNotMoveClusterObjectSyncStatusBackward(t *testing.T) {
	client := fake.NewSimpleClientset()
	existingClusterObjectSync := tf.NewClusterObjectSync(tf.NewTestNodeResource(tf.TestNodeID, tf.TestNodeUID, "5"), "Node")
	if _, err := client.ReliablesyncsV1alpha1().ClusterObjectSyncs().Create(
		context.Background(), existingClusterObjectSync, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to seed clusterObjectSync: %v", err)
	}

	session := NewNodeSession(
		tf.TestNodeID,
		tf.TestProjectID,
		nil,
		tf.KeepaliveInterval,
		common.InitNodeMessagePool(tf.TestNodeID),
		client,
	)
	session.saveNonNamespaceResourceSuccess(tf.NewNodeMessage(tf.NewTestNodeResource(tf.TestNodeID, tf.TestNodeUID, "3"), "update"))

	got, err := client.ReliablesyncsV1alpha1().ClusterObjectSyncs().Get(
		context.Background(), existingClusterObjectSync.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get clusterObjectSync: %v", err)
	}
	if got.Status.ObjectResourceVersion != "5" {
		t.Fatalf("expected clusterObjectSync status to stay at 5, got %q", got.Status.ObjectResourceVersion)
	}
}

func TestSyncAckMessageCompletesOnlyTheAcknowledgedMessage(t *testing.T) {
	for _, tc := range []struct {
		name       string
		newer      bool
		writeError bool
	}{
		{name: "committed"},
		{name: "newer message queued during ACK", newer: true},
		{name: "checkpoint write failure", writeError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resource := tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "7")
			msg := tf.NewPodMessage(resource, "update")
			initial := tf.NewObjectSync(resource, "Pod")
			initial.SetResourceVersion("10")
			initial.Status.ObjectResourceVersion = "0"
			client := fake.NewSimpleClientset(initial)
			client.PrependReactor("update", "objectsyncs", func(a ktesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() != "status" {
					return false, nil, nil
				}
				if tc.writeError {
					return true, nil, errors.New("temporary API write failure")
				}
				object := a.(ktesting.UpdateAction).GetObject().(*v1alpha1.ObjectSync)
				object.SetResourceVersion("11")
				return false, nil, nil
			})
			pool := common.InitNodeMessagePool(tf.TestNodeID)
			t.Cleanup(pool.ShutDown)
			conn := mockcon.NewMockConnection(gomock.NewController(t))
			ns := NewNodeSession(tf.TestNodeID, tf.TestProjectID, conn, tf.KeepaliveInterval, pool, client)
			key, err := common.AckMessageKeyFunc(msg)
			if err != nil {
				t.Fatal(err)
			}
			wanted := msg
			conn.EXPECT().WriteMessageAsync(gomock.Any()).DoAndReturn(func(sent *beehivemodel.Message) error {
				if tc.newer {
					wanted = tf.NewPodMessage(tf.NewTestPodResource(tf.TestPodName, tf.TestPodUID, "8"), "update")
					if err := pool.EnqueueAckMessage(key, wanted, func(*beehivemodel.Message, bool, string) bool { return true }); err != nil {
						return err
					}
				}
				ns.ReceiveMessageAck(sent.GetID())
				return nil
			})
			enqueueAckMessage(pool, msg)
			if stopped, err := ns.syncAckMessage(); stopped || err != nil {
				t.Fatalf("send: stopped=%t err=%v", stopped, err)
			}
			err = pool.EnqueueAckMessage(key, msg, func(current *beehivemodel.Message, completed bool, checkpointVersion string) bool {
				wantVersion := "11"
				if tc.newer || tc.writeError {
					wantVersion = ""
				}
				if current != wanted || completed != !tc.newer || checkpointVersion != wantVersion {
					t.Fatalf("current=%p (want %p) completed=%t checkpoint=%q", current, wanted, completed, checkpointVersion)
				}
				return false
			})
			if err != nil {
				t.Fatal(err)
			}
			if tc.newer && pool.AckMessageQueue.Len() != 1 {
				t.Fatal("ACK did not preserve the queued replacement")
			}
		})
	}
}

func normalSimulateMessageFunc(pool *common.NodeMessagePool, messages []*beehivemodel.Message) {
	for _, message := range messages {
		enqueueAckMessage(pool, message)
	}
}

func openNodeSession(t *testing.T, wg *sync.WaitGroup, stopCh chan struct{}, sendKeepaliveInterval time.Duration,
	reliableClient reliableclient.Interface) (*NodeSession, *gomock.Controller, *mockcon.MockConnection) {
	nmp := common.InitNodeMessagePool(tf.TestNodeID)

	mockController := gomock.NewController(t)
	mockConn := mockcon.NewMockConnection(mockController)
	// KeepAliveCheck may close the connection as soon as Start runs. Finish
	// configuring this expectation before launching any session goroutine.
	mockConn.EXPECT().Close().AnyTimes()

	session := NewNodeSession(tf.TestNodeID, tf.TestProjectID, mockConn, tf.KeepaliveInterval, nmp, reliableClient)

	wg.Add(1)

	go func() {
		defer wg.Done()
		session.Start()
	}()

	wg.Add(1)

	// Simulate send keepalive message
	go func(stopCh chan struct{}) {
		defer wg.Done()
		ticker := time.NewTicker(sendKeepaliveInterval)
		for {
			select {
			case <-ticker.C:
				session.KeepAliveMessage()
			case <-stopCh:
				return
			}
		}
	}(stopCh)

	return session, mockController, mockConn
}

func enqueueAckMessage(nodeMessagePool *common.NodeMessagePool, msg *beehivemodel.Message) {
	messageKey, err := common.AckMessageKeyFunc(msg)
	if err != nil {
		klog.Errorf("fail to get key for message: %s", msg.String())
		return
	}

	if err := nodeMessagePool.AckMessageStore.Add(msg); err != nil {
		klog.Errorf("fail to add message %v nodeStore, err: %v", msg, err)
		return
	}

	nodeMessagePool.AckMessageQueue.Add(messageKey)
}

func enqueueNoAckMessage(nodeMessagePool *common.NodeMessagePool, msg *beehivemodel.Message) {
	messageKey, _ := common.NoAckMessageKeyFunc(msg)
	if err := nodeMessagePool.NoAckMessageStore.Add(msg); err != nil {
		klog.Errorf("failed to add msg: %v", err)
		return
	}
	nodeMessagePool.NoAckMessageQueue.Add(messageKey)
}

func evaluateTestResults(reactor *tf.ObjectSyncReactor, test tf.TestCase, t *testing.T) {
	// Evaluate results
	if err := reactor.CheckObjectSyncs(test.ExpectedObjectSyncs); err != nil {
		t.Errorf("Test %q: %v", test.Name, err)
	}
}
