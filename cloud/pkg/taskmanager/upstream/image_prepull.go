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
	"fmt"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"

	operationsv1alpha2 "github.com/kubeedge/api/apis/operations/v1alpha2"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/status"
	"github.com/kubeedge/kubeedge/pkg/nodetask/actionflow"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

type ImagePrePullJobHandler struct {
	logger       logr.Logger
	updateStatus func(context.Context, status.TryUpdateStatusOptions) error
}

// Check whether ImagePrePullJobHandler implements UpstreamHandler interface.
var _ UpstreamHandler = (*ImagePrePullJobHandler)(nil)

// newImagePrePullJobHandler creates a new ImagePrePullJobHandler.
func newImagePrePullJobHandler(ctx context.Context) *ImagePrePullJobHandler {
	logger := klog.FromContext(ctx).
		WithName(fmt.Sprintf("upstream-%s", operationsv1alpha2.ResourceImagePrePullJob))
	return &ImagePrePullJobHandler{
		logger: logger,
		updateStatus: func(ctx context.Context, opts status.TryUpdateStatusOptions) error {
			return status.GetImagePrePullJobStatusUpdater().Update(ctx, opts)
		},
	}
}

func (h ImagePrePullJobHandler) Logger() logr.Logger {
	return h.logger
}

func (ImagePrePullJobHandler) GetAction(name string) *actionflow.Action {
	return actionflow.FlowImagePrePullJob.Find(name)
}

func (h *ImagePrePullJobHandler) UpdateNodeTaskStatus(
	ctx context.Context,
	jobName, nodeName string,
	jobUID types.UID,
	isFinalAction bool,
	upmsg taskmsg.UpstreamMessage,
) error {
	actionStatus := &operationsv1alpha2.ImagePrePullJobActionStatus{
		Action: operationsv1alpha2.ImagePrePullJobAction(upmsg.Action),
		Time:   upmsg.FinishTime,
		Status: metav1.ConditionTrue,
	}
	if !upmsg.Succ {
		actionStatus.Status = metav1.ConditionFalse
		actionStatus.Reason = upmsg.Reason
	}

	phase := operationsv1alpha2.NodeTaskPhaseInProgress
	if isFinalAction {
		phase = operationsv1alpha2.NodeTaskPhaseSuccessful
		if !upmsg.Succ {
			phase = operationsv1alpha2.NodeTaskPhaseFailure
		}
	}

	return h.updateStatus(ctx, status.TryUpdateStatusOptions{
		JobName:      jobName,
		JobUID:       jobUID,
		NodeName:     nodeName,
		Phase:        phase,
		Reason:       actionStatus.Reason,
		ExtendInfo:   upmsg.Extend,
		ActionStatus: actionStatus,
	})
}
