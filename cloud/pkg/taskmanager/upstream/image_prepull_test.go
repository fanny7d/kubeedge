/*
Copyright 2025 The KubeEdge Authors.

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

package upstream

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	operationsv1alpha2 "github.com/kubeedge/api/apis/operations/v1alpha2"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/status"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

func TestImagePrePullJobUpdateNodeTaskStatus(t *testing.T) {
	const jobName = "test-job"
	const nodeName = "node1"
	updateErr := errors.New("status update failed")
	tests := []struct {
		name          string
		success       bool
		reason        string
		phase         operationsv1alpha2.NodeTaskPhase
		actionStatus  metav1.ConditionStatus
		callbackError error
	}{
		{
			name:         "successful final action",
			success:      true,
			phase:        operationsv1alpha2.NodeTaskPhaseSuccessful,
			actionStatus: metav1.ConditionTrue,
		},
		{
			name:         "failed final action preserves the reason",
			reason:       "failed to read registry credentials",
			phase:        operationsv1alpha2.NodeTaskPhaseFailure,
			actionStatus: metav1.ConditionFalse,
		},
		{
			name:          "returns a status update error",
			success:       true,
			phase:         operationsv1alpha2.NodeTaskPhaseSuccessful,
			actionStatus:  metav1.ConditionTrue,
			callbackError: updateErr,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := &ImagePrePullJobHandler{
				updateStatus: func(_ context.Context, opts status.TryUpdateStatusOptions) error {
					require.Equal(t, jobName, opts.JobName)
					require.EqualValues(t, "job-uid", opts.JobUID)
					require.Equal(t, nodeName, opts.NodeName)
					require.Equal(t, tt.phase, opts.Phase)
					require.Equal(t, tt.reason, opts.Reason)
					action, ok := opts.ActionStatus.(*operationsv1alpha2.ImagePrePullJobActionStatus)
					require.True(t, ok)
					require.Equal(t, operationsv1alpha2.ImagePrePullJobActionPull, action.Action)
					require.Equal(t, tt.actionStatus, action.Status)
					require.Equal(t, tt.reason, action.Reason)
					return tt.callbackError
				},
			}

			err := handler.UpdateNodeTaskStatus(context.Background(), jobName, nodeName, "job-uid", true, taskmsg.UpstreamMessage{
				Action: string(operationsv1alpha2.ImagePrePullJobActionPull),
				Succ:   tt.success,
				Reason: tt.reason,
			})
			require.ErrorIs(t, err, tt.callbackError)
		})
	}
}
