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
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"

	operationsv1alpha2 "github.com/kubeedge/api/apis/operations/v1alpha2"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/messagelayer"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/wrap"
	"github.com/kubeedge/kubeedge/pkg/nodetask"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

var (
	nodeTaskExecutors    sync.Map
	ErrExecutorNotExists = errors.New("executor not exists")
)

func executorsKey(resourceType, jobReference string) string {
	return strings.Join([]string{resourceType, jobReference}, "/")
}

type UpdateNodeTaskStatus func(ctx context.Context, job wrap.NodeJob, task wrap.NodeJobTask) error
type SendNodeTask func(nodeName string, message model.Message) error

// NewNodeTaskExecutor registers one executor per Kubernetes job, even when names are reused.
func NewNodeTaskExecutor(ctx context.Context, job wrap.NodeJob, updateStatus UpdateNodeTaskStatus, send SendNodeTask,
) (*NodeTaskExecutor, bool, error) {
	logger := klog.FromContext(ctx).WithName("executor").
		WithValues("jobname", job.Name(), "jobtype", job.ResourceType())
	runContext, cancel := context.WithCancel(ctx)
	candidate := &NodeTaskExecutor{
		job:          job,
		ctx:          runContext,
		cancel:       cancel,
		pool:         NewPool(job.Concurrency()),
		send:         send,
		updateStatus: updateStatus,
		logger:       logger,
		active:       make(map[string]*runningNodeTask),
		timeout:      job.Timeout(),
	}

	actual, loaded := nodeTaskExecutors.LoadOrStore(candidate.key(), candidate)
	if loaded {
		cancel()
	}
	executor, ok := actual.(*NodeTaskExecutor)
	if !ok {
		return nil, false, fmt.Errorf("invalid executor for %s: %T", candidate.key(), actual)
	}
	return executor, loaded, nil
}

// GetExecutor looks up the executor by the job reference used in downstream and upstream messages.
func GetExecutor(resourceType, jobReference string) (*NodeTaskExecutor, error) {
	key := executorsKey(resourceType, jobReference)
	actual, loaded := nodeTaskExecutors.Load(key)
	if !loaded {
		return nil, ErrExecutorNotExists
	}
	executor, ok := actual.(*NodeTaskExecutor)
	if !ok {
		return nil, fmt.Errorf("invalid executor for %s: %T", key, actual)
	}
	return executor, nil
}

type NodeTaskExecutor struct {
	job          wrap.NodeJob
	ctx          context.Context
	cancel       context.CancelFunc
	pool         *Pool
	send         SendNodeTask
	updateStatus UpdateNodeTaskStatus
	logger       logr.Logger
	timeout      time.Duration

	mu        sync.Mutex
	active    map[string]*runningNodeTask
	recovered sets.Set[string]
}

type runningNodeTask struct {
	done       chan struct{}
	progress   chan struct{}
	deadline   time.Time
	lastAction string
}

func (executor *NodeTaskExecutor) key() string {
	return executorsKey(executor.job.ResourceType(), taskmsg.JobReference(executor.job.Name(), executor.job.UID()))
}

// Execute runs tasks for nodes owned by this CloudCore replica.
func (executor *NodeTaskExecutor) Execute(ctx context.Context, connectedNodes []string) {
	defer nodeTaskExecutors.CompareAndDelete(executor.key(), executor)
	defer executor.cancel()
	stop := context.AfterFunc(ctx, executor.cancel)
	defer stop()

	local := sets.New(connectedNodes...)
	// The informer and pending-job scan retry after completion, session
	// movement or controller timeout. Do not restart the persisted timers.
	tasks := executor.job.Tasks()
	recovered := sets.New[string]()
	for _, task := range tasks {
		if task.Phase() == operationsv1alpha2.NodeTaskPhaseInProgress && local.Has(task.NodeName()) {
			recovered.Insert(task.NodeName())
		}
	}
	if recovered.Len() >= max(1, executor.job.Concurrency()) {
		return
	}
	for range recovered {
		if !executor.pool.Acquire(executor.ctx) {
			return
		}
	}
	executor.mu.Lock()
	executor.recovered = recovered
	executor.mu.Unlock()

	var workers sync.WaitGroup
	for _, task := range tasks {
		// Another CloudCore replica may own the node session.
		if !task.CanExecute() || !local.Has(task.NodeName()) {
			continue
		}
		if !executor.pool.Acquire(executor.ctx) {
			break
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			defer executor.pool.Release()
			executor.runTask(task)
		}()
	}
	workers.Wait()
}

func (executor *NodeTaskExecutor) runTask(task wrap.NodeJobTask) {
	if executor.ctx.Err() != nil {
		return
	}

	// Persist the claim before sending, so a fast report can never precede it.
	if err := executor.setPhase(task, operationsv1alpha2.NodeTaskPhaseInProgress, ""); err != nil {
		executor.logger.V(2).Info("could not start node task", "node", task.NodeName(), "error", err.Error())
		return
	}
	if executor.ctx.Err() != nil {
		executor.releaseClaim(task)
		return
	}

	run := &runningNodeTask{
		done:     make(chan struct{}),
		progress: make(chan struct{}, 1),
		deadline: time.Now().Add(executor.timeout),
	}
	name := task.NodeName()
	executor.mu.Lock()
	executor.active[name] = run
	executor.mu.Unlock()
	defer func() {
		executor.mu.Lock()
		if executor.active[name] == run {
			delete(executor.active, name)
		}
		executor.mu.Unlock()
	}()

	if err := executor.sendTask(task); err != nil {
		switch {
		case errors.Is(err, nodetask.ErrNoLocalSession):
			executor.releaseClaim(task)
			return
		case errors.Is(err, nodetask.ErrDeliveryUncertain):
			executor.logger.Error(err, "waiting for a report after an uncertain send", "node", name)
		default:
			executor.reportFailure(task, operationsv1alpha2.NodeTaskPhaseFailure, err.Error())
			return
		}
	}
	executor.waitForReport(task, run)
}

func (executor *NodeTaskExecutor) sendTask(task wrap.NodeJobTask) error {
	action, err := task.Action()
	if err != nil {
		return fmt.Errorf("failed to get node task action: %w", err)
	}
	resource := taskmsg.Resource{
		APIVersion:   operationsv1alpha2.SchemeGroupVersion.String(),
		ResourceType: executor.job.ResourceType(),
		JobName:      taskmsg.JobReference(executor.job.Name(), executor.job.UID()),
		NodeName:     task.NodeName(),
	}
	msg := messagelayer.BuildNodeTaskRouter(resource, action.Name).FillBody(executor.job.Spec())
	if err := executor.send(task.NodeName(), *msg); err != nil {
		return fmt.Errorf("failed to send message to edge: %w", err)
	}
	return nil
}

func (executor *NodeTaskExecutor) releaseClaim(task wrap.NodeJobTask) {
	task.SetPhase(operationsv1alpha2.NodeTaskPhasePending, "")
	ctx, cancel := context.WithTimeout(context.WithoutCancel(executor.ctx), min(executor.timeout, 5*time.Second))
	defer cancel()
	if err := executor.updateStatus(ctx, executor.job, task); err != nil {
		executor.logger.Error(err, "could not release an undelivered node task", "node", task.NodeName())
	}
}

func (executor *NodeTaskExecutor) waitForReport(task wrap.NodeJobTask, run *runningNodeTask) {
	name := task.NodeName()
	executor.mu.Lock()
	timeout := time.Until(run.deadline)
	executor.mu.Unlock()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-executor.ctx.Done():
			return
		case <-run.done:
			return
		case <-run.progress:
		case <-timer.C:
		}

		executor.mu.Lock()
		if executor.active[name] != run {
			executor.mu.Unlock()
			return
		}
		timeout = time.Until(run.deadline)
		if timeout <= 0 {
			delete(executor.active, name)
		}
		executor.mu.Unlock()

		if timeout <= 0 {
			executor.reportFailure(task, operationsv1alpha2.NodeTaskPhaseUnknown, nodetask.TimeoutReason)
			return
		}
		timer.Reset(timeout)
	}
}

func (executor *NodeTaskExecutor) setPhase(task wrap.NodeJobTask, phase operationsv1alpha2.NodeTaskPhase, reason string) error {
	task.SetPhase(phase, reason)
	ctx, cancel := context.WithTimeout(executor.ctx, executor.timeout)
	defer cancel()
	return executor.updateStatus(ctx, executor.job, task)
}

func (executor *NodeTaskExecutor) reportFailure(task wrap.NodeJobTask, phase operationsv1alpha2.NodeTaskPhase, reason string) {
	if err := executor.setPhase(task, phase, reason); err != nil {
		executor.logger.Error(err, "could not record node task failure", "node", task.NodeName(), "reason", reason)
	}
}

// ReconcileRecovered releases reservations when another replica receives
// the final report, the controller times a task out, or its session moves.
func (executor *NodeTaskExecutor) ReconcileRecovered(job wrap.NodeJob, local sets.Set[string]) {
	executor.mu.Lock()
	defer executor.mu.Unlock()
	if len(executor.recovered) == 0 {
		return
	}
	for _, task := range job.Tasks() {
		if task.Phase() != operationsv1alpha2.NodeTaskPhaseInProgress || !local.Has(task.NodeName()) {
			executor.releaseRecovered(task.NodeName())
		}
	}
}

func (executor *NodeTaskExecutor) releaseRecovered(node string) {
	if executor.recovered.Has(node) {
		executor.recovered.Delete(node)
		executor.pool.Release()
	}
}

// ReportTask refreshes the deadline on a new action or completes an active node once.
func (executor *NodeTaskExecutor) ReportTask(nodeName, action string, final bool) {
	executor.mu.Lock()
	defer executor.mu.Unlock()
	run := executor.active[nodeName]
	if run == nil {
		if final {
			executor.releaseRecovered(nodeName)
		}
		return
	}
	if final {
		delete(executor.active, nodeName)
		close(run.done)
		return
	}
	if run.lastAction != action {
		run.lastAction = action
		run.deadline = time.Now().Add(executor.timeout)
		select {
		case run.progress <- struct{}{}:
		default:
		}
	}
}

// Interrupt cancels the queue and active waits and only removes this executor.
func (executor *NodeTaskExecutor) Interrupt() {
	executor.cancel()
	nodeTaskExecutors.CompareAndDelete(executor.key(), executor)
}
