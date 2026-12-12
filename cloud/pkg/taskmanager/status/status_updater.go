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
	"errors"
	"time"

	retry "github.com/avast/retry-go"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	operationsv1alpha2 "github.com/kubeedge/api/apis/operations/v1alpha2"
	crdcliset "github.com/kubeedge/api/client/clientset/versioned"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/client"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/wrap"
	"github.com/kubeedge/kubeedge/pkg/nodetask"
)

const (
	UpdateStatusRetryAttempts = 5
	UpdateStatusRetryDelay    = 200 * time.Millisecond
)

var (
	errTaskNotPending   = errors.New("node task is no longer pending")
	errConcurrencyLimit = errors.New("no free node task slot on this CloudCore replica")
)

// UpdateStatusOptions defines options for update status.
type UpdateStatusOptions struct {
	// Callback is the callback function of UpdateStatus(..). It will report the result of updating the status.
	Callback func(err error)

	TryUpdateStatusOptions
}

// TryUpdateStatusOptions defines options for function of try to update status.
type TryUpdateStatusOptions struct {
	// JobName is the name of the node job.
	JobName string
	// JobUID identifies the object whose task generated the update.
	JobUID types.UID
	// Start claims a pending task before its first downstream message.
	Start bool
	// IsLocalNode identifies the sessions that share this replica's limit.
	IsLocalNode func(string) bool
	// ReleaseClaim returns a task that the transport never attempted to Pending.
	ReleaseClaim bool
	// CheckTimeout requires the persisted deadline to have elapsed before marking a task unknown.
	CheckTimeout bool
	// NodeName is the name of the edge node.
	NodeName string
	// Phase is the phase of the node task.
	Phase operationsv1alpha2.NodeTaskPhase
	// Reason is the failure reason of the node task.
	Reason string
	// ExtendInfo is the extended reporting information.
	ExtendInfo string
	// ActionStatus is the action status of the node task.
	// I.e., *ImagePrePullJobActionStatus or *NodeUpgradeJobActionStatus,
	// or the action status of other node jobs that must be a pointer structure.
	ActionStatus any
}

// TryUpdateFun defines the function type for updating the status.
type TryUpdateFun func(ctx context.Context, cli crdcliset.Interface, opts TryUpdateStatusOptions) error

func (opts TryUpdateStatusOptions) matchJob(job metav1.Object) (bool, error) {
	if job.GetDeletionTimestamp() == nil && (opts.JobUID == "" || job.GetUID() == opts.JobUID) {
		return true, nil
	}
	if opts.Start {
		return false, errTaskNotPending
	}
	return false, nil
}

// Recheck persisted occupancy on every claim, including resourceVersion
// retries. Sessions may have moved since the executor's initial snapshot.
func (opts TryUpdateStatusOptions) checkConcurrency(job wrap.NodeJob) error {
	if !opts.Start || opts.IsLocalNode == nil {
		return nil
	}
	remaining := max(1, job.Concurrency())
	for _, task := range job.Tasks() {
		if task.Phase() == operationsv1alpha2.NodeTaskPhaseInProgress && opts.IsLocalNode(task.NodeName()) {
			remaining--
			if remaining == 0 {
				return errConcurrencyLimit
			}
		}
	}
	return nil
}

func (opts TryUpdateStatusOptions) matchNode(uid types.UID, phase operationsv1alpha2.NodeTaskPhase, activity *metav1.Time) (bool, error) {
	if opts.Start {
		if phase != operationsv1alpha2.NodeTaskPhasePending {
			return false, errTaskNotPending
		}
		return true, nil
	}
	if opts.ReleaseClaim {
		return phase == operationsv1alpha2.NodeTaskPhaseInProgress, nil
	}
	switch phase {
	case operationsv1alpha2.NodeTaskPhaseSuccessful, operationsv1alpha2.NodeTaskPhaseFailure, operationsv1alpha2.NodeTaskPhaseUnknown:
		return false, nil
	}
	if opts.ActionStatus != nil && opts.JobUID == "" && uid != "" {
		// Untagged reports can only finish tasks already running at upgrade time.
		return phase == operationsv1alpha2.NodeTaskPhaseInProgress && activity == nil, nil
	}
	return true, nil
}

func (opts TryUpdateStatusOptions) recordActivity(activity **metav1.Time) {
	if opts.ReleaseClaim {
		*activity = nil
		return
	}
	if opts.Start || opts.JobUID != "" {
		now := metav1.Now()
		*activity = &now
	}
}

func (opts TryUpdateStatusOptions) timeoutElapsed(activity *metav1.Time, lastActionTime string, timeoutSeconds *uint32) bool {
	if !opts.CheckTimeout {
		return true
	}
	var lastActivity time.Time
	if activity != nil && !activity.IsZero() {
		lastActivity = activity.Time
	} else {
		// Older CRD schemas retain the reported action time but drop LastActivityTime.
		lastActivity, _ = time.Parse(time.RFC3339, lastActionTime)
	}
	return lastActivity.IsZero() || !time.Now().Before(lastActivity.Add(nodetask.Timeout(timeoutSeconds)))
}

// StatusUpdater defines the updater of the node task status.
type StatusUpdater struct {
	ctx       context.Context
	crdcli    crdcliset.Interface
	updateCh  chan UpdateStatusOptions
	tryUpdate TryUpdateFun
}

// NewStatusUpdater returns a new StatusUpdater.
func NewStatusUpdater(
	ctx context.Context,
	tryUpdate TryUpdateFun,
) *StatusUpdater {
	return &StatusUpdater{
		ctx:       ctx,
		crdcli:    client.GetCRDClient(),
		updateCh:  make(chan UpdateStatusOptions, 100),
		tryUpdate: tryUpdate,
	}
}

// UpdateStatus sends the UpdateStatusOptions to the channel.
// Must call the WatchUpdateChannel() method before calling this method.
func (u *StatusUpdater) UpdateStatus(opts UpdateStatusOptions) {
	select {
	case u.updateCh <- opts:
	case <-u.ctx.Done():
		if opts.Callback != nil {
			opts.Callback(u.ctx.Err())
		}
	}
}

// Update writes a status synchronously, including the claim needed before dispatch.
func (u *StatusUpdater) Update(ctx context.Context, opts TryUpdateStatusOptions) error {
	return retry.Do(
		func() error {
			err := u.tryUpdate(ctx, u.crdcli, opts)
			if apierrors.IsNotFound(err) {
				// Action reports for a deleted job are permanently obsolete.
				if opts.ActionStatus != nil {
					return nil
				}
				return retry.Unrecoverable(err)
			}
			if errors.Is(err, errTaskNotPending) || errors.Is(err, errConcurrencyLimit) {
				return retry.Unrecoverable(err)
			}
			// A request with an uncertain write outcome may already have released
			// the claim. Retrying could then reset a replacement replica's claim.
			if opts.ReleaseClaim && err != nil && !apierrors.IsConflict(err) {
				return retry.Unrecoverable(err)
			}
			return err
		},
		retry.Context(ctx),
		retry.Delay(UpdateStatusRetryDelay),
		retry.Attempts(UpdateStatusRetryAttempts),
		retry.DelayType(retry.FixedDelay),
		retry.LastErrorOnly(true))
}

// WatchUpdateChannel watches the update channel and updates the status of the node task.
// It will retry the update operation if the update fails.
func (u *StatusUpdater) WatchUpdateChannel() {
	for {
		select {
		case <-u.ctx.Done():
			return
		case opts := <-u.updateCh:
			err := u.Update(u.ctx, opts.TryUpdateStatusOptions)
			if opts.Callback != nil {
				opts.Callback(err)
			}
		}
	}
}
