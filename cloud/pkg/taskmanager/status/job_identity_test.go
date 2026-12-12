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

package status

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubetesting "k8s.io/client-go/testing"

	ops "github.com/kubeedge/api/apis/operations/v1alpha2"
	crdfake "github.com/kubeedge/api/client/clientset/versioned/fake"
)

func TestNodeJobStatusPreservesJobIdentityAndTimeoutForEachJob(t *testing.T) {
	ctx := context.Background()
	const node = "node"
	meta := metav1.ObjectMeta{Name: "job", UID: "current-uid"}
	reportedAt := time.Now().UTC().Format(time.RFC3339)
	tests := []struct {
		resource string
		job      func(ops.NodeTaskPhase) runtime.Object
		update   TryUpdateFun
		action   any
	}{
		{
			resource: ops.ResourceImagePrePullJob,
			job: func(phase ops.NodeTaskPhase) runtime.Object {
				return &ops.ImagePrePullJob{ObjectMeta: meta, Status: ops.ImagePrePullJobStatus{
					NodeStatus: []ops.ImagePrePullNodeTaskStatus{{NodeName: node, Phase: phase}},
				}}
			},
			update: tryUpdateImagePrePullJobStatus,
			action: &ops.ImagePrePullJobActionStatus{Action: ops.ImagePrePullJobActionPull, Status: metav1.ConditionTrue, Time: reportedAt},
		},
		{
			resource: ops.ResourceNodeUpgradeJob,
			job: func(phase ops.NodeTaskPhase) runtime.Object {
				return &ops.NodeUpgradeJob{ObjectMeta: meta, Status: ops.NodeUpgradeJobStatus{
					NodeStatus: []ops.NodeUpgradeJobNodeTaskStatus{{NodeName: node, Phase: phase}},
				}}
			},
			update: tryUpdateNodeUpgradeJobStatus,
			action: &ops.NodeUpgradeJobActionStatus{Action: ops.NodeUpgradeJobActionUpgrade, Status: metav1.ConditionTrue, Time: reportedAt},
		},
		{
			resource: ops.ResourceConfigUpdateJob,
			job: func(phase ops.NodeTaskPhase) runtime.Object {
				return &ops.ConfigUpdateJob{ObjectMeta: meta, Status: ops.ConfigUpdateJobStatus{
					NodeStatus: []ops.ConfigUpdateJobNodeTaskStatus{{NodeName: node, Phase: phase}},
				}}
			},
			update: tryUpdateConfigUpdateJobStatus,
			action: &ops.ConfigUpdateJobActionStatus{Action: ops.ConfigUpdateJobActionUpdate, Status: metav1.ConditionTrue, Time: reportedAt},
		},
	}
	for _, tt := range tests {
		t.Run(tt.resource, func(t *testing.T) {
			client := crdfake.NewSimpleClientset(tt.job(ops.NodeTaskPhasePending))
			resource := ops.SchemeGroupVersion.WithResource(tt.resource + "s")
			nodeStatus := func(object runtime.Object) (*ops.NodeTaskPhase, **metav1.Time) {
				t.Helper()
				switch job := object.(type) {
				case *ops.ImagePrePullJob:
					return &job.Status.NodeStatus[0].Phase, &job.Status.NodeStatus[0].LastActivityTime
				case *ops.NodeUpgradeJob:
					return &job.Status.NodeStatus[0].Phase, &job.Status.NodeStatus[0].LastActivityTime
				case *ops.ConfigUpdateJob:
					return &job.Status.NodeStatus[0].Phase, &job.Status.NodeStatus[0].LastActivityTime
				default:
					t.Fatalf("unexpected job type %T", object)
					return nil, nil
				}
			}
			requireState := func(client *crdfake.Clientset, want ops.NodeTaskPhase, withActivity bool) {
				t.Helper()
				object, err := client.Tracker().Get(resource, "", meta.Name)
				require.NoError(t, err)
				phase, activity := nodeStatus(object)
				require.Equal(t, want, *phase)
				require.Equal(t, withActivity, *activity != nil)
			}

			start := TryUpdateStatusOptions{
				JobName:  meta.Name,
				JobUID:   meta.UID,
				NodeName: node,
				Start:    true,
				Phase:    ops.NodeTaskPhaseInProgress,
			}
			wrongJob := start
			wrongJob.JobUID = "previous-uid"
			require.ErrorIs(t, tt.update(ctx, client, wrongJob), errTaskNotPending)
			requireState(client, ops.NodeTaskPhasePending, false)

			require.NoError(t, tt.update(ctx, client, start))
			requireState(client, ops.NodeTaskPhaseInProgress, true)
			require.ErrorIs(t, tt.update(ctx, client, start), errTaskNotPending)
			release := TryUpdateStatusOptions{
				JobName: meta.Name, JobUID: meta.UID, NodeName: node, Phase: ops.NodeTaskPhasePending, ReleaseClaim: true,
			}
			lostClaims := 0
			client.PrependReactor("update", resource.Resource, func(action kubetesting.Action) (bool, runtime.Object, error) {
				if action.GetSubresource() == "status" && lostClaims == 0 {
					lostClaims++
					return true, nil, apierrors.NewConflict(resource.GroupResource(), meta.Name, errors.New("concurrent task status write"))
				}
				return false, nil, nil
			})
			updater := StatusUpdater{tryUpdate: tt.update, crdcli: client}
			require.NoError(t, updater.Update(ctx, release))
			require.Equal(t, 1, lostClaims)
			requireState(client, ops.NodeTaskPhasePending, false)
			require.NoError(t, tt.update(ctx, client, start))

			result := TryUpdateStatusOptions{
				JobName:      meta.Name,
				JobUID:       "previous-uid",
				NodeName:     node,
				Phase:        ops.NodeTaskPhaseSuccessful,
				ActionStatus: tt.action,
			}
			require.NoError(t, tt.update(ctx, client, result))
			requireState(client, ops.NodeTaskPhaseInProgress, true)

			result.JobUID = ""
			require.NoError(t, tt.update(ctx, client, result))
			requireState(client, ops.NodeTaskPhaseInProgress, true)

			legacy := crdfake.NewSimpleClientset(tt.job(ops.NodeTaskPhaseInProgress))
			require.NoError(t, tt.update(ctx, legacy, result))
			requireState(legacy, ops.NodeTaskPhaseSuccessful, false)

			// The owning replica reports new progress before the old replica attempts to time out the task.
			progress := result
			progress.JobUID = meta.UID
			progress.Phase = ops.NodeTaskPhaseInProgress
			require.NoError(t, tt.update(ctx, client, progress))
			require.NoError(t, tt.update(ctx, client, release))
			requireState(client, ops.NodeTaskPhaseInProgress, true)
			timeout := TryUpdateStatusOptions{
				JobName: meta.Name, JobUID: meta.UID, NodeName: node, Phase: ops.NodeTaskPhaseUnknown, CheckTimeout: true,
			}
			require.NoError(t, tt.update(ctx, client, timeout))
			requireState(client, ops.NodeTaskPhaseInProgress, true)

			object, err := client.Tracker().Get(resource, "", meta.Name)
			require.NoError(t, err)
			_, activity := nodeStatus(object)
			*activity = nil // Older CRD schemas prune this field.
			require.NoError(t, client.Tracker().Update(resource, object, ""))
			require.NoError(t, tt.update(ctx, client, timeout))
			requireState(client, ops.NodeTaskPhaseInProgress, false)

			object, err = client.Tracker().Get(resource, "", meta.Name)
			require.NoError(t, err)
			_, activity = nodeStatus(object)
			lastHour := metav1.NewTime(time.Now().Add(-time.Hour))
			*activity = &lastHour
			require.NoError(t, client.Tracker().Update(resource, object, ""))
			require.NoError(t, tt.update(ctx, client, timeout))
			result.JobUID = meta.UID
			require.NoError(t, tt.update(ctx, client, result))
			requireState(client, ops.NodeTaskPhaseUnknown, true)
		})
	}
}

func TestConfigUpdateReplayKeepsOriginalAction(t *testing.T) {
	ctx := context.Background()
	now := metav1.Now()
	backup := ops.ConfigUpdateJobActionStatus{Action: ops.ConfigUpdateJobActionBackUp, Status: metav1.ConditionTrue}
	update := ops.ConfigUpdateJobActionStatus{Action: ops.ConfigUpdateJobActionUpdate, Status: metav1.ConditionFalse}
	job := &ops.ConfigUpdateJob{
		ObjectMeta: metav1.ObjectMeta{Name: "config-job", UID: "original-uid"},
		Status: ops.ConfigUpdateJobStatus{NodeStatus: []ops.ConfigUpdateJobNodeTaskStatus{{
			NodeName: "test-node", Phase: ops.NodeTaskPhaseInProgress,
			LastActivityTime: &now, ActionFlow: []ops.ConfigUpdateJobActionStatus{backup, update},
		}}},
	}
	client := crdfake.NewSimpleClientset(job)
	require.NoError(t, tryUpdateConfigUpdateJobStatus(ctx, client, TryUpdateStatusOptions{
		JobName: job.Name, JobUID: job.UID, NodeName: "test-node",
		Phase: ops.NodeTaskPhaseInProgress, ActionStatus: &backup,
	}))
	stored, err := client.OperationsV1alpha2().ConfigUpdateJobs().Get(ctx, job.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, job.Status, stored.Status)
}

func TestConfigUpdateStatusAcknowledgesDeletedJobWithoutRetry(t *testing.T) {
	client := crdfake.NewSimpleClientset()
	updater := StatusUpdater{tryUpdate: tryUpdateConfigUpdateJobStatus, crdcli: client}
	require.NoError(t, updater.Update(context.Background(), TryUpdateStatusOptions{
		JobName: "deleted", JobUID: "original-uid", NodeName: "node-one",
		Phase:        ops.NodeTaskPhaseSuccessful,
		ActionStatus: &ops.ConfigUpdateJobActionStatus{Action: ops.ConfigUpdateJobActionUpdate, Status: metav1.ConditionTrue},
	}))
	require.Len(t, client.Actions(), 1)
}

func TestClaimRechecksLocalConcurrencyAfterConflict(t *testing.T) {
	job := &ops.NodeUpgradeJob{
		ObjectMeta: metav1.ObjectMeta{Name: "restart", UID: "uid"},
		Status: ops.NodeUpgradeJobStatus{NodeStatus: []ops.NodeUpgradeJobNodeTaskStatus{
			{NodeName: "a", Phase: ops.NodeTaskPhasePending},
			{NodeName: "b", Phase: ops.NodeTaskPhasePending},
		}},
	}
	client := crdfake.NewSimpleClientset(job)
	client.PrependReactor("update", "nodeupgradejobs", func(action kubetesting.Action) (bool, runtime.Object, error) {
		res := action.GetResource()
		job.Status.NodeStatus[0].Phase = ops.NodeTaskPhaseInProgress
		require.NoError(t, client.Tracker().Update(res, job, ""))
		return true, nil, apierrors.NewConflict(res.GroupResource(), job.Name, errors.New("another claim"))
	})
	updater := StatusUpdater{tryUpdate: tryUpdateNodeUpgradeJobStatus, crdcli: client}
	err := updater.Update(context.Background(), TryUpdateStatusOptions{
		JobName: job.Name, JobUID: job.UID, NodeName: "b", Start: true,
		Phase: ops.NodeTaskPhaseInProgress, IsLocalNode: func(string) bool { return true },
	})
	require.ErrorIs(t, err, errConcurrencyLimit)
}
