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

package downstream

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/go-logr/logr"
	"k8s.io/klog/v2"

	operationsv1alpha2 "github.com/kubeedge/api/apis/operations/v1alpha2"
	crdcliset "github.com/kubeedge/api/client/clientset/versioned"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/client"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/informers"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/executor"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/status"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/wrap"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

type ConfigUpdateJobHandler struct {
	logger         logr.Logger
	crdcli         crdcliset.Interface
	downstreamChan chan wrap.NodeJob
}

func newConfigUpdateJobHandler(ctx context.Context) (*ConfigUpdateJobHandler, error) {
	logger := klog.FromContext(ctx).
		WithName(fmt.Sprintf("downstream-%s", operationsv1alpha2.ResourceConfigUpdateJob))
	handler := &ConfigUpdateJobHandler{
		logger:         logger,
		crdcli:         client.GetCRDClient(),
		downstreamChan: make(chan wrap.NodeJob, downstreamChanSize),
	}
	informer := informers.GetInformersManager().
		GetKubeEdgeInformerFactory().
		Operations().
		V1alpha2().
		ConfigUpdateJobs().
		Informer()
	_, err := informer.AddEventHandler(NewNodeJobEventHandler(handler.logger, handler.downstreamChan))
	if err != nil {
		return nil, fmt.Errorf("failed to add ConfigUpdateJob event handler, err: %v", err)
	}
	return handler, nil
}

func (h *ConfigUpdateJobHandler) Logger() logr.Logger {
	return h.logger
}

func (h *ConfigUpdateJobHandler) CanDownstreamPhase(obj any) bool {
	job, ok := obj.(*operationsv1alpha2.ConfigUpdateJob)
	if !ok {
		h.logger.Error(nil, "failed to convert obj to ConfigUpdateJob", "invalid type", reflect.TypeOf(obj))
		return false
	}
	// TODO: retry execution is not supported due to some reasons.
	// To support retry execution, the cloud edge needs to consider many situations.
	return job.DeletionTimestamp == nil && (job.Status.Phase == operationsv1alpha2.JobPhaseInit ||
		job.Status.Phase == operationsv1alpha2.JobPhaseInProgress)
}

func (h *ConfigUpdateJobHandler) ExecutorChan() chan wrap.NodeJob {
	return h.downstreamChan
}

func (h *ConfigUpdateJobHandler) InterruptExecutor(obj any) {
	job, ok := obj.(*operationsv1alpha2.ConfigUpdateJob)
	if !ok {
		h.logger.Error(nil, "failed to convert obj to ConfigUpdateJob", "invalid type", reflect.TypeOf(obj))
		return
	}
	exec, err := executor.GetExecutor(operationsv1alpha2.ResourceConfigUpdateJob, taskmsg.JobReference(job.Name, job.UID))
	if err != nil && !errors.Is(err, executor.ErrExecutorNotExists) {
		h.logger.Error(err, "failed to get executor", "job name", job.Name)
		return
	}
	if exec != nil {
		exec.Interrupt()
	}
}

func (h *ConfigUpdateJobHandler) UpdateNodeTaskStatus(
	ctx context.Context,
	job wrap.NodeJob,
	task wrap.NodeJobTask,
) error {
	taskStatus, ok := task.GetObject().(*operationsv1alpha2.ConfigUpdateJobNodeTaskStatus)
	if !ok {
		return fmt.Errorf("invalid ConfigUpdateJob node task status: %T", task.GetObject())
	}

	return status.GetConfigeUpdateJobStatusUpdater().Update(ctx, status.TryUpdateStatusOptions{
		JobName:      job.Name(),
		JobUID:       job.UID(),
		NodeName:     taskStatus.NodeName,
		Phase:        taskStatus.Phase,
		Reason:       taskStatus.Reason,
		IsLocalNode:  hasLocalSession,
		Start:        taskStatus.Phase == operationsv1alpha2.NodeTaskPhaseInProgress,
		CheckTimeout: taskStatus.Phase == operationsv1alpha2.NodeTaskPhaseUnknown,
		ReleaseClaim: taskStatus.Phase == operationsv1alpha2.NodeTaskPhasePending,
	})
}
