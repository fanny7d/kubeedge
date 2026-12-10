/*
Copyright 2026 The KubeEdge Authors.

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

package edge

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"k8s.io/klog/v2"
	"sigs.k8s.io/yaml"

	operations "github.com/kubeedge/api/apis/operations/v1alpha2"
	"github.com/kubeedge/kubeedge/keadm/cmd/keadm/app/cmd/util/idempotency"
	"github.com/kubeedge/kubeedge/pkg/nodetask/configupdate"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
	"github.com/kubeedge/kubeedge/pkg/util/files"
)

// runConfigUpdateJob runs in a separate systemd service so EdgeCore can be
// restarted even when its service uses KillMode=control-group.
func runConfigUpdateJob(opts ConfigUpdateOptions, job configupdate.Job, timeout time.Duration) error {
	dir := configupdate.ResultsDir()
	resultPath := job.ResultPath(dir)
	if _, err := os.Stat(resultPath); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if opts.PreRun != "" || opts.PostRun != "" {
		return fmt.Errorf("configuration update jobs do not run local hooks")
	}

	result := configupdate.Result{Job: job}
	backup := filepath.Join(dir, job.Key()+".backup")
	occupied, err := idempotency.Occupy()
	switch {
	case err != nil:
		result.Actions = []taskmsg.UpstreamMessage{configAction(operations.ConfigUpdateJobActionBackUp, err)}
	case occupied:
		result.Actions = []taskmsg.UpstreamMessage{configAction(operations.ConfigUpdateJobActionBackUp, OccupiedError)}
	default:
		defer func() {
			if err := idempotency.Release(); err != nil {
				klog.ErrorS(err, "Failed to release configuration update lock")
			}
		}()
		result.Actions = applyConfigUpdateJob(opts, backup, restartEdgeCoreForConfigUpdate)
	}
	result.ExpiresAt = time.Now().Add(timeout)
	if err := result.Write(dir); err != nil {
		return err
	}
	// Retain the backup if the restored configuration could not be written
	// or restarted. The operator can recover the original file from it.
	if !occupied && err == nil && result.Actions[len(result.Actions)-1].Succ {
		if err := os.Remove(backup); err != nil && !errors.Is(err, os.ErrNotExist) {
			klog.ErrorS(err, "Failed to remove configuration update backup", "backup", backup)
		}
	}
	return nil
}

func applyConfigUpdateJob(opts ConfigUpdateOptions, backup string, restart func() error) []taskmsg.UpstreamMessage {
	// Replace the contents at the target of a configured symlink, just as the
	// standalone config-update command does.
	path, err := filepath.EvalSymlinks(opts.Config)
	if err != nil {
		return []taskmsg.UpstreamMessage{configAction(operations.ConfigUpdateJobActionBackUp, err)}
	}
	info, err := os.Stat(path)
	if err != nil {
		return []taskmsg.UpstreamMessage{configAction(operations.ConfigUpdateJobActionBackUp, err)}
	}
	if !info.Mode().IsRegular() {
		err := fmt.Errorf("configuration path %q is not a regular file", path)
		return []taskmsg.UpstreamMessage{configAction(operations.ConfigUpdateJobActionBackUp, err)}
	}
	previous, err := os.ReadFile(path)
	if err != nil {
		return []taskmsg.UpstreamMessage{configAction(operations.ConfigUpdateJobActionBackUp, err)}
	}
	if err := files.AtomicWriteFile(backup, previous, 0600); err != nil {
		return []taskmsg.UpstreamMessage{configAction(operations.ConfigUpdateJobActionBackUp, err)}
	}

	actions := []taskmsg.UpstreamMessage{configAction(operations.ConfigUpdateJobActionBackUp, nil)}
	restartAttempted := false
	updateErr := func() error {
		updated, err := parseUpdatedEdgeConfig(previous, opts.Sets)
		if err != nil {
			return err
		}
		data, err := yaml.Marshal(updated)
		if err != nil {
			return err
		}
		if err := files.AtomicWriteFile(path, data, info.Mode().Perm()); err != nil {
			return err
		}
		restartAttempted = true
		return restart()
	}()
	actions = append(actions, configAction(operations.ConfigUpdateJobActionUpdate, updateErr))
	if updateErr != nil {
		// A write can fail after rename(2). Restore the original bytes even if
		// the service had not yet been restarted.
		restoreErr := files.AtomicWriteFile(path, previous, info.Mode().Perm())
		if restoreErr == nil && restartAttempted {
			restoreErr = restart()
		}
		rollback := configAction(operations.ConfigUpdateJobActionRollBack, restoreErr)
		rollback.Reason = errors.Join(updateErr, restoreErr).Error()
		actions = append(actions, rollback)
		if restoreErr != nil {
			klog.ErrorS(restoreErr, "Failed to restore EdgeCore configuration", "backup", backup)
		}
	}
	return actions
}

func configAction(action operations.ConfigUpdateJobAction, err error) taskmsg.UpstreamMessage {
	report := taskmsg.UpstreamMessage{Action: string(action), Succ: err == nil, FinishTime: time.Now().UTC().Format(time.RFC3339)}
	if err != nil {
		report.Reason = err.Error()
	}
	return report
}
