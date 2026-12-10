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

	ops "github.com/kubeedge/api/apis/operations/v1alpha2"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/status"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

func TestNodeUpgradeJobUpdateNodeTaskStatus(t *testing.T) {
	updateError := errors.New("status update failed")
	handler := &NodeUpgradeJobHandler{
		updateStatus: func(_ context.Context, opts status.TryUpdateStatusOptions) error {
			require.Equal(t, "test-job", opts.JobName)
			require.EqualValues(t, "job-uid", opts.JobUID)
			require.Equal(t, "node1", opts.NodeName)
			require.Equal(t, ops.NodeTaskPhaseFailure, opts.Phase)
			require.Equal(t, "rollback failed", opts.Reason)
			action := opts.ActionStatus.(*ops.NodeUpgradeJobActionStatus)
			require.Equal(t, ops.NodeUpgradeJobActionRollBack, action.Action)
			require.Equal(t, metav1.ConditionFalse, action.Status)
			return updateError
		},
	}
	err := handler.UpdateNodeTaskStatus(context.Background(), "test-job", "node1", "job-uid", true, taskmsg.UpstreamMessage{
		Action: string(ops.NodeUpgradeJobActionRollBack),
		Reason: "rollback failed",
	})
	require.ErrorIs(t, err, updateError)
}
