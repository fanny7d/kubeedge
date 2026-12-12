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

package executor

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	ops "github.com/kubeedge/api/apis/operations/v1alpha2"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/wrap"
	"github.com/kubeedge/kubeedge/pkg/nodetask"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

type testTimeoutJob struct {
	wrap.NodeJob
	timeout time.Duration
}

func (job testTimeoutJob) Timeout() time.Duration { return job.timeout }

type taskUpdate struct {
	node  string
	phase ops.NodeTaskPhase
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for the executor")
		var zero T
		return zero
	}
}

func executorTestJob(t *testing.T, resource string, uid types.UID, nodes ...string) wrap.NodeJob {
	t.Helper()
	meta := metav1.ObjectMeta{Name: "test-job", UID: uid}
	var object any
	switch resource {
	case ops.ResourceImagePrePullJob:
		job := &ops.ImagePrePullJob{ObjectMeta: meta}
		for _, name := range nodes {
			job.Status.NodeStatus = append(job.Status.NodeStatus, ops.ImagePrePullNodeTaskStatus{NodeName: name, Phase: ops.NodeTaskPhasePending})
		}
		object = job
	case ops.ResourceNodeUpgradeJob:
		job := &ops.NodeUpgradeJob{ObjectMeta: meta}
		for _, name := range nodes {
			job.Status.NodeStatus = append(job.Status.NodeStatus, ops.NodeUpgradeJobNodeTaskStatus{NodeName: name, Phase: ops.NodeTaskPhasePending})
		}
		object = job
	case ops.ResourceConfigUpdateJob:
		job := &ops.ConfigUpdateJob{ObjectMeta: meta}
		for _, name := range nodes {
			job.Status.NodeStatus = append(job.Status.NodeStatus, ops.ConfigUpdateJobNodeTaskStatus{NodeName: name, Phase: ops.NodeTaskPhasePending})
		}
		object = job
	}
	job, err := wrap.WithEventObj(object)
	require.NoError(t, err)
	return job
}

func startExecutor(t *testing.T, job wrap.NodeJob, nodes ...string) (*NodeTaskExecutor, <-chan model.Message, <-chan taskUpdate, <-chan struct{}) {
	t.Helper()
	messages := make(chan model.Message, 8)
	updates := make(chan taskUpdate, 8)
	executor, loaded, err := NewNodeTaskExecutor(context.Background(), job,
		func(_ context.Context, _ wrap.NodeJob, task wrap.NodeJobTask) error {
			updates <- taskUpdate{node: task.NodeName(), phase: task.Phase()}
			return nil
		}, func(_ string, msg model.Message) error {
			messages <- msg
			return nil
		})
	require.NoError(t, err)
	require.False(t, loaded)
	finished := make(chan struct{})
	go func() {
		executor.Execute(context.Background(), nodes)
		close(finished)
	}()
	t.Cleanup(executor.Interrupt)
	return executor, messages, updates, finished
}

func TestExecutorReclaimsTimedOutSlotsForEachJob(t *testing.T) {
	tests := []struct {
		resource    string
		finalAction string
	}{
		{ops.ResourceImagePrePullJob, string(ops.ImagePrePullJobActionPull)},
		{ops.ResourceNodeUpgradeJob, string(ops.NodeUpgradeJobActionUpgrade)},
		{ops.ResourceConfigUpdateJob, string(ops.ConfigUpdateJobActionUpdate)},
	}
	for _, tt := range tests {
		t.Run(tt.resource, func(t *testing.T) {
			job := executorTestJob(t, tt.resource, "job-uid", "lost-node", "ready-node", "other-replica")
			require.Equal(t, 300*time.Second, job.Timeout())
			executor, messages, updates, finished := startExecutor(t,
				testTimeoutJob{NodeJob: job, timeout: 200 * time.Millisecond}, "lost-node", "ready-node")

			require.Equal(t, taskUpdate{"lost-node", ops.NodeTaskPhaseInProgress}, receive(t, updates))
			first := receive(t, messages)
			resource := taskmsg.ParseResource(first.GetResource())
			require.Equal(t, "lost-node", resource.NodeName)
			require.Equal(t, taskmsg.JobReference(job.Name(), job.UID()), resource.JobName)
			require.Equal(t, "Check", first.GetOperation())

			require.Equal(t, taskUpdate{"lost-node", ops.NodeTaskPhaseUnknown}, receive(t, updates))
			require.Equal(t, taskUpdate{"ready-node", ops.NodeTaskPhaseInProgress}, receive(t, updates))
			second := receive(t, messages)
			require.Equal(t, "ready-node", taskmsg.ParseResource(second.GetResource()).NodeName)

			executor.ReportTask("lost-node", tt.finalAction, true)
			executor.ReportTask("ready-node", tt.finalAction, true)
			executor.ReportTask("ready-node", tt.finalAction, true)
			receive(t, finished)

			_, err := GetExecutor(job.ResourceType(), taskmsg.JobReference(job.Name(), job.UID()))
			require.ErrorIs(t, err, ErrExecutorNotExists)
			require.Empty(t, messages)
			require.Empty(t, updates)
		})
	}
}

func TestExecutorInterruptAndReusedJobName(t *testing.T) {
	oldJob := executorTestJob(t, ops.ResourceNodeUpgradeJob, "old-uid", "node", "queued-node")
	old, oldMessages, _, oldDone := startExecutor(t, oldJob, "node", "queued-node")
	oldMessage := receive(t, oldMessages)
	oldRef := taskmsg.ParseResource(oldMessage.GetResource()).JobName
	old.Interrupt()
	receive(t, oldDone)
	require.Empty(t, oldMessages)

	newJob := executorTestJob(t, oldJob.ResourceType(), "new-uid", "node")
	next, messages, _, nextDone := startExecutor(t, newJob, "node")
	newMessage := receive(t, messages)
	nextRef := taskmsg.ParseResource(newMessage.GetResource()).JobName
	require.NotEqual(t, oldRef, nextRef)
	_, err := GetExecutor(newJob.ResourceType(), oldRef)
	require.ErrorIs(t, err, ErrExecutorNotExists)

	// A second cleanup for the old executor cannot remove the replacement.
	old.Interrupt()
	current, err := GetExecutor(newJob.ResourceType(), nextRef)
	require.NoError(t, err)
	require.Same(t, next, current)
	next.ReportTask("node", string(ops.NodeUpgradeJobActionUpgrade), true)
	receive(t, nextDone)
}

func TestExecutorRefreshesTimeoutOnlyOnNewProgress(t *testing.T) {
	job := executorTestJob(t, ops.ResourceNodeUpgradeJob, "progress-uid", "node")
	executor, messages, _, finished := startExecutor(t, job, "node")
	receive(t, messages)

	executor.mu.Lock()
	initial := executor.active["node"].deadline
	executor.mu.Unlock()

	executor.ReportTask("node", string(ops.NodeUpgradeJobActionBackUp), false)
	executor.mu.Lock()
	afterProgress := executor.active["node"].deadline
	executor.mu.Unlock()
	require.True(t, afterProgress.After(initial))

	executor.ReportTask("node", string(ops.NodeUpgradeJobActionBackUp), false)
	executor.mu.Lock()
	afterReplay := executor.active["node"].deadline
	executor.mu.Unlock()
	require.Equal(t, afterProgress, afterReplay)

	executor.ReportTask("node", string(ops.NodeUpgradeJobActionUpgrade), true)
	receive(t, finished)
}

func TestExecutorReleasesSlotAfterSendError(t *testing.T) {
	job := executorTestJob(t, ops.ResourceConfigUpdateJob, "send-error-uid", "node")
	updates := make(chan taskUpdate, 2)
	executor, _, err := NewNodeTaskExecutor(context.Background(), job,
		func(_ context.Context, _ wrap.NodeJob, task wrap.NodeJobTask) error {
			updates <- taskUpdate{task.NodeName(), task.Phase()}
			return nil
		}, func(_ string, _ model.Message) error {
			return errors.New("send rejected")
		})
	require.NoError(t, err)
	t.Cleanup(executor.Interrupt)
	executor.Execute(context.Background(), []string{"node"})

	require.Equal(t, taskUpdate{"node", ops.NodeTaskPhaseInProgress}, receive(t, updates))
	require.Equal(t, taskUpdate{"node", ops.NodeTaskPhaseFailure}, receive(t, updates))
}

func TestExecutorRequeuesWhenSessionDisappearsBeforeSend(t *testing.T) {
	job := executorTestJob(t, ops.ResourceConfigUpdateJob, "session-moved", "node")
	updates := make(chan taskUpdate, 2)
	executor, _, err := NewNodeTaskExecutor(context.Background(), job,
		func(_ context.Context, _ wrap.NodeJob, task wrap.NodeJobTask) error {
			updates <- taskUpdate{task.NodeName(), task.Phase()}
			return nil
		}, func(_ string, _ model.Message) error {
			return nodetask.ErrNoLocalSession
		})
	require.NoError(t, err)
	t.Cleanup(executor.Interrupt)
	executor.Execute(context.Background(), []string{"node"})

	require.Equal(t, taskUpdate{"node", ops.NodeTaskPhaseInProgress}, receive(t, updates))
	require.Equal(t, taskUpdate{"node", ops.NodeTaskPhasePending}, receive(t, updates))
}

func TestExecutorRecoversLocalConcurrencyAfterRestart(t *testing.T) {
	for _, resource := range []string{ops.ResourceConfigUpdateJob, ops.ResourceNodeUpgradeJob, ops.ResourceImagePrePullJob} {
		t.Run(resource, func(t *testing.T) {
			job := executorTestJob(t, resource, "restart", "pending", "running", "remote")
			job.Tasks()[1].SetPhase(ops.NodeTaskPhaseInProgress)
			job.Tasks()[2].SetPhase(ops.NodeTaskPhaseInProgress)
			_, sent, updates, done := startExecutor(t, job, "running", "pending")
			receive(t, done)
			require.Empty(t, sent)
			require.Empty(t, updates)

			// A controller timeout or final report frees only the local slot.
			job.Tasks()[1].SetPhase(ops.NodeTaskPhaseUnknown)
			next, sent, updates, done := startExecutor(t, job, "running", "pending")
			require.Equal(t, taskUpdate{"pending", ops.NodeTaskPhaseInProgress}, receive(t, updates))
			msg := receive(t, sent)
			require.Equal(t, "pending", taskmsg.ParseResource(msg.GetResource()).NodeName)
			next.ReportTask("pending", "done", true)
			receive(t, done)
			require.Empty(t, sent)
		})
	}
}

func TestRecoveredSlotReleasedDuringExecution(t *testing.T) {
	job := executorTestJob(t, ops.ResourceNodeUpgradeJob, "partial-recovery", "a", "b", "c")
	job.GetObject().(*ops.NodeUpgradeJob).Spec.Concurrency = 2
	job.Tasks()[0].SetPhase(ops.NodeTaskPhaseInProgress)
	snapshot, err := wrap.WithEventObj(job.GetObject())
	require.NoError(t, err)
	exec, sent, _, done := startExecutor(t, job, "a", "b", "c")
	first := receive(t, sent)
	require.Equal(t, "b", taskmsg.ParseResource(first.GetResource()).NodeName)
	require.Empty(t, sent)
	snapshot.Tasks()[0].SetPhase(ops.NodeTaskPhaseUnknown)
	exec.ReconcileRecovered(snapshot, sets.New("a", "b", "c"))
	second := receive(t, sent)
	require.Equal(t, "c", taskmsg.ParseResource(second.GetResource()).NodeName)
	exec.ReportTask("b", "Upgrade", true)
	exec.ReportTask("c", "Upgrade", true)
	receive(t, done)
}
