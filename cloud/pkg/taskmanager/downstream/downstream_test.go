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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	ops "github.com/kubeedge/api/apis/operations/v1alpha2"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/capability"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/executor"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/wrap"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

func TestWatchJobDownstreamStopsOnClosedChannel(t *testing.T) {
	queue := make(chan wrap.NodeJob)
	close(queue)
	finished := make(chan struct{})
	go func() {
		watchJobDownstream(context.Background(), &ImagePrePullJobHandler{downstreamChan: queue})
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("downstream watcher did not stop")
	}
}

func TestOnDeleteInterruptsOnlyMatchingJob(t *testing.T) {
	tests := []struct {
		resource string
		handler  DownstreamHandler
		job      func(meta metav1.ObjectMeta) any
	}{
		{
			ops.ResourceImagePrePullJob, &ImagePrePullJobHandler{logger: klog.Background()},
			func(meta metav1.ObjectMeta) any { return &ops.ImagePrePullJob{ObjectMeta: meta} },
		},
		{
			ops.ResourceNodeUpgradeJob, &NodeUpgradeJobHandler{logger: klog.Background()},
			func(meta metav1.ObjectMeta) any { return &ops.NodeUpgradeJob{ObjectMeta: meta} },
		},
		{
			ops.ResourceConfigUpdateJob, &ConfigUpdateJobHandler{logger: klog.Background()},
			func(meta metav1.ObjectMeta) any { return &ops.ConfigUpdateJob{ObjectMeta: meta} },
		},
	}
	for _, tt := range tests {
		t.Run(tt.resource, func(t *testing.T) {
			previous, found := downstreamHandlers[tt.resource]
			downstreamHandlers[tt.resource] = tt.handler
			t.Cleanup(func() {
				if found {
					downstreamHandlers[tt.resource] = previous
				} else {
					delete(downstreamHandlers, tt.resource)
				}
			})

			const name = "recreated-job"
			register := func(uid types.UID) (any, *executor.NodeTaskExecutor) {
				object := tt.job(metav1.ObjectMeta{Name: name, UID: uid})
				job, err := wrap.WithEventObj(object)
				require.NoError(t, err)
				exec, loaded, err := executor.NewNodeTaskExecutor(context.Background(), job, nil, nil)
				require.NoError(t, err)
				require.False(t, loaded)
				t.Cleanup(exec.Interrupt)
				return object, exec
			}

			old, _ := register("old-uid")
			_, current := register("new-uid")
			handler := NewNodeJobEventHandler(klog.Background(), nil)
			handler.OnDelete(cache.DeletedFinalStateUnknown{Key: name, Obj: old})

			_, err := executor.GetExecutor(tt.resource, taskmsg.JobReference(name, "old-uid"))
			require.ErrorIs(t, err, executor.ErrExecutorNotExists)
			active, err := executor.GetExecutor(tt.resource, taskmsg.JobReference(name, "new-uid"))
			require.NoError(t, err)
			require.Same(t, current, active)
		})
	}
}

type pendingJobTestHandler struct {
	*ImagePrePullJobHandler
	claims chan string
}

func (handler *pendingJobTestHandler) UpdateNodeTaskStatus(_ context.Context, _ wrap.NodeJob, task wrap.NodeJobTask) error {
	handler.claims <- task.NodeName()
	return errors.New("test stops before sending to edge")
}

func TestRetryPendingJobsDispatchesAfterSessionReturns(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	handler := &pendingJobTestHandler{
		ImagePrePullJobHandler: &ImagePrePullJobHandler{logger: klog.Background()},
		claims:                 make(chan string, 1),
	}
	previous, found := downstreamHandlers[ops.ResourceImagePrePullJob]
	downstreamHandlers[ops.ResourceImagePrePullJob] = handler
	t.Cleanup(func() {
		if found {
			downstreamHandlers[ops.ResourceImagePrePullJob] = previous
		} else {
			delete(downstreamHandlers, ops.ResourceImagePrePullJob)
		}
	})

	job := &ops.ImagePrePullJob{
		ObjectMeta: metav1.ObjectMeta{Name: "reconnect-job", UID: "reconnect-uid"},
		Status: ops.ImagePrePullJobStatus{
			Phase: ops.JobPhaseInProgress,
			NodeStatus: []ops.ImagePrePullNodeTaskStatus{
				{NodeName: "returning-node", Phase: ops.NodeTaskPhasePending},
				{NodeName: "online-node", Phase: ops.NodeTaskPhaseSuccessful},
			},
		},
	}
	reference := taskmsg.JobReference(job.Name, job.UID)
	objects := []any{job}
	retryPendingJobs(ctx, objects, []string{"online-node"}, nil)
	_, err := executor.GetExecutor(ops.ResourceImagePrePullJob, reference)
	require.ErrorIs(t, err, executor.ErrExecutorNotExists)
	require.Empty(t, handler.claims)

	// The informer object did not change between scans. Only the local session returned.
	retryPendingJobs(ctx, objects, []string{"online-node", "returning-node"}, nil)
	select {
	case node := <-handler.claims:
		require.Equal(t, "returning-node", node)
	case <-time.After(2 * time.Second):
		t.Fatal("pending task was not picked up after its node reconnected")
	}
	require.Equal(t, ops.NodeTaskPhasePending, job.Status.NodeStatus[0].Phase)
	require.Eventually(t, func() bool {
		_, err := executor.GetExecutor(ops.ResourceImagePrePullJob, reference)
		return errors.Is(err, executor.ErrExecutorNotExists)
	}, time.Second, time.Millisecond)
}

func TestDispatchJobHoldsNodeWithoutTaskManagerCapability(t *testing.T) {
	previous := taskManagerCapabilityForNode
	taskManagerCapabilityForNode = func(string) capability.State { return capability.Disabled }
	t.Cleanup(func() { taskManagerCapabilityForNode = previous })

	job := &ops.ImagePrePullJob{
		ObjectMeta: metav1.ObjectMeta{Name: "capability-job", UID: "capability-uid"},
		Status: ops.ImagePrePullJobStatus{
			NodeStatus: []ops.ImagePrePullNodeTaskStatus{{NodeName: "disabled-node", Phase: ops.NodeTaskPhasePending}},
		},
	}
	wrapped, err := wrap.WithEventObj(job)
	require.NoError(t, err)
	dispatchJob(context.Background(), &ImagePrePullJobHandler{logger: klog.Background()}, wrapped,
		[]string{"disabled-node"}, sets.New("disabled-node"), nil)

	_, err = executor.GetExecutor(ops.ResourceImagePrePullJob, taskmsg.JobReference(job.Name, job.UID))
	require.ErrorIs(t, err, executor.ErrExecutorNotExists)
}
