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

package nodetask

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	ops "github.com/kubeedge/api/apis/operations/v1alpha2"
)

func TestCheckTimeoutUsesPersistedActivityForEachJob(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	require.NoError(t, ops.AddToScheme(scheme))
	now := time.Now()
	activity := metav1.NewTime(now.Add(-6 * time.Minute))
	meta := metav1.ObjectMeta{Name: "job", CreationTimestamp: metav1.NewTime(now.Add(-time.Hour))}
	tests := []struct {
		name  string
		job   client.Object
		check func(client.Client) func(context.Context, string) error
	}{
		{
			name: "image pre-pull",
			job: &ops.ImagePrePullJob{ObjectMeta: meta, Status: ops.ImagePrePullJobStatus{
				Phase: ops.JobPhaseInProgress,
				NodeStatus: []ops.ImagePrePullNodeTaskStatus{
					{NodeName: "silent", Phase: ops.NodeTaskPhaseInProgress, LastActivityTime: &activity},
					{NodeName: "queued", Phase: ops.NodeTaskPhasePending},
				},
			}},
			check: func(cli client.Client) func(context.Context, string) error {
				return NewImagePrePullJobReconcileHandler(cli, nil).CheckTimeout
			},
		},
		{
			name: "node upgrade",
			job: &ops.NodeUpgradeJob{ObjectMeta: meta, Status: ops.NodeUpgradeJobStatus{
				Phase: ops.JobPhaseInProgress,
				NodeStatus: []ops.NodeUpgradeJobNodeTaskStatus{
					{NodeName: "silent", Phase: ops.NodeTaskPhaseInProgress, LastActivityTime: &activity},
					{NodeName: "queued", Phase: ops.NodeTaskPhasePending},
				},
			}},
			check: func(cli client.Client) func(context.Context, string) error {
				return NewNodeUpgradeJobReconcileHandler(cli, nil).CheckTimeout
			},
		},
		{
			name: "config update",
			job: &ops.ConfigUpdateJob{ObjectMeta: meta, Status: ops.ConfigUpdateJobStatus{
				Phase: ops.JobPhaseInProgress,
				NodeStatus: []ops.ConfigUpdateJobNodeTaskStatus{
					{NodeName: "silent", Phase: ops.NodeTaskPhaseInProgress, LastActivityTime: &activity},
					{NodeName: "queued", Phase: ops.NodeTaskPhasePending},
				},
			}},
			check: func(cli client.Client) func(context.Context, string) error {
				return NewConfigUpdateJobReconcileHandler(cli, nil).CheckTimeout
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cli := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(tt.job).WithObjects(tt.job).Build()
			require.NoError(t, tt.check(cli)(ctx, meta.Name))
			require.NoError(t, cli.Get(ctx, client.ObjectKeyFromObject(tt.job), tt.job))
			var silent, queued ops.NodeTaskPhase
			var reason string
			switch job := tt.job.(type) {
			case *ops.ImagePrePullJob:
				silent, queued, reason = job.Status.NodeStatus[0].Phase, job.Status.NodeStatus[1].Phase, job.Status.NodeStatus[0].Reason
			case *ops.NodeUpgradeJob:
				silent, queued, reason = job.Status.NodeStatus[0].Phase, job.Status.NodeStatus[1].Phase, job.Status.NodeStatus[0].Reason
			case *ops.ConfigUpdateJob:
				silent, queued, reason = job.Status.NodeStatus[0].Phase, job.Status.NodeStatus[1].Phase, job.Status.NodeStatus[0].Reason
			}
			require.Equal(t, ops.NodeTaskPhaseUnknown, silent)
			require.Equal(t, NodeTaskReasonTimeout, reason)
			require.Equal(t, ops.NodeTaskPhasePending, queued)
		})
	}
}
