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

package status

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	operationsv1alpha2 "github.com/kubeedge/api/apis/operations/v1alpha2"
	crdcliset "github.com/kubeedge/api/client/clientset/versioned"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/wrap"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

func tryUpdateImagePrePullJobStatus(ctx context.Context, cli crdcliset.Interface, opts TryUpdateStatusOptions) error {
	// Get the image pre-pull job.
	job, err := cli.OperationsV1alpha2().ImagePrePullJobs().Get(ctx, opts.JobName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("failed to get image prepull job %s: %w", opts.JobName, err)
	}
	if matches, err := opts.matchJob(job); !matches {
		return err
	}

	// Find the node task status by node name. If not found, return error.
	var nodeStatus *operationsv1alpha2.ImagePrePullNodeTaskStatus
	for i := range job.Status.NodeStatus {
		it := &job.Status.NodeStatus[i]
		if it.NodeName == opts.NodeName {
			nodeStatus = it
			break
		}
	}
	if nodeStatus == nil {
		return fmt.Errorf("unable to match node task, invalid node name '%s'", opts.NodeName)
	}
	if matches, err := opts.matchNode(job.UID, nodeStatus.Phase, nodeStatus.LastActivityTime); !matches {
		return err
	}
	if err := opts.checkConcurrency(wrap.NewImagePrepullJob(job)); err != nil {
		return err
	}
	var lastActionTime string
	if n := len(nodeStatus.ActionFlow); n > 0 {
		lastActionTime = nodeStatus.ActionFlow[n-1].Time
	}
	if !opts.timeoutElapsed(nodeStatus.LastActivityTime, lastActionTime, job.Spec.ImagePrePullTemplate.TimeoutSeconds) {
		return nil
	}
	if opts.ReleaseClaim && len(nodeStatus.ActionFlow) > 0 {
		return nil
	}

	// Set the node task status fields and update the image pre-pull job.
	if opts.ActionStatus != nil {
		actionStatus, ok := opts.ActionStatus.(*operationsv1alpha2.ImagePrePullJobActionStatus)
		if !ok {
			return fmt.Errorf("invalid image pre-pull action status type %T", opts.ActionStatus)
		}
		if n := len(nodeStatus.ActionFlow); n > 0 {
			last := nodeStatus.ActionFlow[n-1]
			if last.Action == actionStatus.Action && last.Status == actionStatus.Status {
				return nil
			}
		}
		nodeStatus.ActionFlow = append(nodeStatus.ActionFlow, *actionStatus)
	}

	nodeStatus.Phase = opts.Phase
	opts.recordActivity(&nodeStatus.LastActivityTime)
	nodeStatus.Reason = opts.Reason
	if opts.ExtendInfo != "" {
		imageStatus, err := taskmsg.ParseImagePrePullJobExtend(opts.ExtendInfo)
		if err != nil {
			return fmt.Errorf("failed to parse image prepull job extend, err: %v", err)
		}
		nodeStatus.ImageStatus = imageStatus
	}

	_, err = cli.OperationsV1alpha2().ImagePrePullJobs().UpdateStatus(ctx, job, metav1.UpdateOptions{})
	if err != nil {
		return fmt.Errorf("failed to update image prepull job %s status: %w", opts.JobName, err)
	}
	return nil
}
