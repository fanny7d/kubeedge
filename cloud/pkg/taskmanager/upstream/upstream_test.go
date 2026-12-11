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
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/klog/v2"

	ops "github.com/kubeedge/api/apis/operations/v1alpha2"
	"github.com/kubeedge/beehive/pkg/common"
	beehive "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/status"
	"github.com/kubeedge/kubeedge/common/constants"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

func TestStart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	Init(ctx)
	results := make(chan status.TryUpdateStatusOptions, 1)
	original := upstreamHandlers[ops.ResourceImagePrePullJob]
	t.Cleanup(func() { upstreamHandlers[ops.ResourceImagePrePullJob] = original })
	upstreamHandlers[ops.ResourceImagePrePullJob] = &ImagePrePullJobHandler{
		logger: klog.Background(),
		updateStatus: func(_ context.Context, opts status.TryUpdateStatusOptions) error {
			results <- opts
			return nil
		},
	}

	statusChan := make(chan model.Message, 1)
	Start(ctx, statusChan)
	statusChan <- model.Message{
		Router: model.MessageRoute{
			Resource: "operations.kubeedge.io/v1alpha2/imageprepulljob/test-job~job-uid/node/node1",
		},
		Content: taskmsg.UpstreamMessage{
			Action: string(ops.ImagePrePullJobActionPull),
			Succ:   true,
		},
	}
	close(statusChan)
	select {
	case opts := <-results:
		require.Equal(t, "test-job", opts.JobName)
		require.EqualValues(t, "job-uid", opts.JobUID)
		require.Equal(t, "node1", opts.NodeName)
		require.Equal(t, ops.NodeTaskPhaseSuccessful, opts.Phase)
	case <-time.After(3 * time.Second):
		t.Fatal("status update was not received")
	}
}

func TestHandleUpstreamMessageRejectsInvalidActionAndReference(t *testing.T) {
	ctx := context.Background()
	res := taskmsg.Resource{
		ResourceType: ops.ResourceImagePrePullJob,
		JobName:      "test-job~job-uid",
		NodeName:     "node1",
	}
	handler := &ImagePrePullJobHandler{}
	require.ErrorContains(t, handleUpstreamMessage(ctx, handler, taskmsg.UpstreamMessage{Action: "invalid"}, res),
		"invalid imageprepulljob action invalid")

	res.JobName = "test-job~"
	require.ErrorContains(t, handleUpstreamMessage(ctx, handler, taskmsg.UpstreamMessage{Action: "Pull"}, res),
		"invalid node job reference")
}

func TestConfigUpdateAckWaitsForAppliedStatus(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	beehive.InitContext([]string{common.MsgCtxTypeChannel})
	beehive.AddModule(&common.ModuleInfo{ModuleName: modules.CloudHubModuleName, ModuleType: common.MsgCtxTypeChannel})
	t.Cleanup(func() { beehive.Cleanup(modules.CloudHubModuleName) })
	Init(ctx)
	original := upstreamHandlers[ops.ResourceConfigUpdateJob]
	t.Cleanup(func() { upstreamHandlers[ops.ResourceConfigUpdateJob] = original })

	writes := 0
	upstreamHandlers[ops.ResourceConfigUpdateJob] = &ConfigUpdateJobHandler{
		logger: klog.Background(),
		updateStatus: func(context.Context, status.TryUpdateStatusOptions) error {
			writes++
			if writes == 1 {
				return errors.New("temporary status write failure")
			}
			return nil
		},
	}
	statusChan := make(chan model.Message, 2)
	Start(ctx, statusChan)
	res := taskmsg.Resource{APIVersion: ops.SchemeGroupVersion.String(), ResourceType: ops.ResourceConfigUpdateJob,
		JobName: "test-job~current-uid", NodeName: "node-one"}
	var id string
	for range 2 {
		report := model.NewMessage("").SetResourceOperation(res.String(), taskmsg.OperationReportConfigUpdateStatus).
			FillBody(taskmsg.UpstreamMessage{Action: string(ops.ConfigUpdateJobActionUpdate), Succ: true})
		// EdgeHub uses Viaduct async writes, which clear Header.Sync.
		id = report.GetID()
		statusChan <- *report
	}
	close(statusChan)
	response := receiveJobMessage(t, modules.CloudHubModuleName)
	require.Equal(t, id, response.GetParentID(), "the failed write must not be acknowledged")
	require.Equal(t, model.ResponseOperation, response.GetOperation())
	require.Equal(t, constants.MessageSuccessfulContent, response.GetContent())
}
