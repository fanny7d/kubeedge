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
	"encoding/json"
	"errors"
	"fmt"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"

	operationsv1alpha2 "github.com/kubeedge/api/apis/operations/v1alpha2"
	beehivecontext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/executor"
	"github.com/kubeedge/kubeedge/common/constants"
	"github.com/kubeedge/kubeedge/pkg/nodetask/actionflow"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

type UpstreamHandler interface {
	// Logger returns the upstream handler logger.
	Logger() logr.Logger

	// GetAction returns the queried action of the node task.
	GetAction(name string) *actionflow.Action

	// UpdateNodeTaskStatus updates the status of node task.
	UpdateNodeTaskStatus(ctx context.Context, jobName, nodeName string, jobUID types.UID, isFinalAction bool, upmsg taskmsg.UpstreamMessage) error
}

// upstreamHandlers is the map of upstream handlers.
var upstreamHandlers = make(map[string]UpstreamHandler)

// Init registers the upstream handlers.
func Init(ctx context.Context) {
	upstreamHandlers[operationsv1alpha2.ResourceNodeUpgradeJob] = newNodeUpgradeJobHandler(ctx)
	upstreamHandlers[operationsv1alpha2.ResourceImagePrePullJob] = newImagePrePullJobHandler(ctx)
	upstreamHandlers[operationsv1alpha2.ResourceConfigUpdateJob] = newConfigUpdateJobHandler(ctx)
}

// Start starts the upstream handler.
func Start(ctx context.Context, statusChan <-chan model.Message) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				klog.Info("stop watching upstream messages of node task")
				return
			case msg, ok := <-statusChan:
				if !ok {
					klog.Info("the upstream status channel has been closed")
					return
				}

				upmsg, res, err := parseUpstreamMessage(msg)
				if err != nil {
					klog.Errorf("failed to parse node task upstream message, err: %v", err)
					continue
				}

				// Get handler
				handler, ok := upstreamHandlers[res.ResourceType]
				if !ok {
					klog.Errorf("invalid node task resource type %s", res.ResourceType)
					continue
				}

				if err := handleUpstreamMessage(ctx, handler, upmsg, res); err != nil {
					handler.Logger().Error(err, "failed to update node task status",
						"job name", res.JobName, "node name", res.NodeName)
					continue
				}
				if msg.GetOperation() == taskmsg.OperationReportConfigUpdateStatus && res.ResourceType == operationsv1alpha2.ResourceConfigUpdateJob {
					reply := model.NewMessage(msg.GetID()).
						BuildRouter(modules.TaskManagerModuleName, "resource", "node/"+res.NodeName+"/"+res.String(), model.ResponseOperation).
						FillBody(constants.MessageSuccessfulContent)
					beehivecontext.Send(modules.CloudHubModuleName, *reply)
				}
			}
		}
	}()
}

func parseUpstreamMessage(msg model.Message,
) (upmsg taskmsg.UpstreamMessage, res taskmsg.Resource, err error) {
	// Parse the message content to the upstream message,
	data, err := msg.GetContentData()
	if err != nil {
		err = fmt.Errorf("failed to get upstream content data, err: %v", err)
		return
	}
	if err = json.Unmarshal(data, &upmsg); err != nil {
		err = fmt.Errorf("failed to unmarshal upstream message, err: %v", err)
		return
	}
	// parse the message resource.
	res = taskmsg.ParseResource(msg.GetResource())
	return
}

func handleUpstreamMessage(
	ctx context.Context,
	handler UpstreamHandler,
	upmsg taskmsg.UpstreamMessage,
	res taskmsg.Resource,
) error {
	action := handler.GetAction(upmsg.Action)
	if action == nil {
		return fmt.Errorf("invalid %s action %s", res.ResourceType, upmsg.Action)
	}
	jobName, uid, err := taskmsg.ParseJobReference(res.JobName)
	if err != nil {
		return err
	}
	isFinalAction := upmsg.Succ && action.NextSuccessful == nil ||
		!upmsg.Succ && action.NextFailure == nil

	// A report can arrive on a different CloudCore replica after a reconnect.
	// Update Kubernetes even when there is no executor on this replica.
	exec, err := executor.GetExecutor(res.ResourceType, res.JobName)
	if err != nil && !errors.Is(err, executor.ErrExecutorNotExists) {
		return fmt.Errorf("failed to get executor: %w", err)
	}
	if exec != nil && !isFinalAction {
		exec.ReportTask(res.NodeName, upmsg.Action, false)
	}

	if err := handler.UpdateNodeTaskStatus(ctx, jobName, res.NodeName, uid, isFinalAction, upmsg); err != nil {
		return fmt.Errorf("failed to update node task status: %w", err)
	}
	// A new claim checks persisted occupancy, so release the local slot only
	// after the final status has been committed.
	if exec != nil && isFinalAction {
		exec.ReportTask(res.NodeName, upmsg.Action, true)
	}
	return nil
}
