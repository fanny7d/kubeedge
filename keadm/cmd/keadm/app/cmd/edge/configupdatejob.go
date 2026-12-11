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
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
	"sigs.k8s.io/yaml"

	edgeconfig "github.com/kubeedge/api/apis/componentconfig/edgecore/v1alpha2"
	"github.com/kubeedge/api/apis/componentconfig/edgecore/v1alpha2/validation"
	operations "github.com/kubeedge/api/apis/operations/v1alpha2"
	"github.com/kubeedge/kubeedge/keadm/cmd/keadm/app/cmd/util/idempotency"
	"github.com/kubeedge/kubeedge/pkg/features"
	"github.com/kubeedge/kubeedge/pkg/nodetask/configupdate"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
	"github.com/kubeedge/kubeedge/pkg/util/files"
)

// runConfigUpdateJob runs in a separate systemd service so EdgeCore can be
// restarted even when its service uses KillMode=control-group.
func runConfigUpdateJob(opts ConfigUpdateOptions, job configupdate.Job, timeout time.Duration) error {
	dir := configupdate.ResultsDir()
	if job.HasResult(dir) {
		return nil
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
		restart := func() error { return restartManagedEdgeCore(dir, min(timeout, time.Minute)) }
		result.Actions = applyConfigUpdateJob(opts, backup, restart)
	}
	result.ExpiresAt = time.Now().Add(configupdate.ResultRetention(timeout))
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
	original, err := os.Open(path)
	if err != nil {
		return []taskmsg.UpstreamMessage{configAction(operations.ConfigUpdateJobActionBackUp, err)}
	}
	defer original.Close()
	info, err := original.Stat()
	if err != nil {
		return []taskmsg.UpstreamMessage{configAction(operations.ConfigUpdateJobActionBackUp, err)}
	}
	if !info.Mode().IsRegular() {
		err := fmt.Errorf("configuration path %q is not a regular file", path)
		return []taskmsg.UpstreamMessage{configAction(operations.ConfigUpdateJobActionBackUp, err)}
	}
	previous, err := io.ReadAll(original)
	if err != nil {
		return []taskmsg.UpstreamMessage{configAction(operations.ConfigUpdateJobActionBackUp, err)}
	}
	if err := files.AtomicWriteFile(backup, previous, 0600); err != nil {
		return []taskmsg.UpstreamMessage{configAction(operations.ConfigUpdateJobActionBackUp, err)}
	}

	actions := []taskmsg.UpstreamMessage{configAction(operations.ConfigUpdateJobActionBackUp, nil)}
	configTouched, restartAttempted := false, false
	updateErr := func() error {
		updated := edgeconfig.NewDefaultEdgeCoreConfig()
		if err := parseUpdatedEdgeConfig(updated, previous, opts.Sets); err != nil {
			return err
		}
		if err := validateManagedEdgeConfig(updated); err != nil {
			return err
		}
		data, err := yaml.Marshal(updated)
		if err != nil {
			return err
		}
		configTouched = true
		if err := files.AtomicReplaceFile(path, data, original); err != nil {
			return err
		}
		restartAttempted = true
		return restart()
	}()
	actions = append(actions, configAction(operations.ConfigUpdateJobActionUpdate, updateErr))
	if updateErr != nil {
		// A write can fail after rename(2). Restore the original bytes even if
		// the service had not yet been restarted.
		var restoreErr error
		if configTouched {
			restoreErr = files.AtomicReplaceFile(path, previous, original)
		}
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

func validateManagedEdgeConfig(cfg *edgeconfig.EdgeCoreConfig) error {
	m := cfg.Modules
	if cfg.DataBase == nil || m == nil || m.Edged == nil || m.Edged.TailoredKubeletConfig == nil ||
		m.EdgeHub == nil || m.EdgeHub.WebSocket == nil || m.EdgeHub.Quic == nil || m.EventBus == nil || m.MetaManager == nil || m.ServiceBus == nil ||
		m.DeviceTwin == nil || m.DBTest == nil || m.EdgeStream == nil {
		return errors.New("required EdgeCore configuration is missing")
	}
	if !m.EdgeHub.Enable || m.TaskManager == nil || !m.TaskManager.Enable {
		return errors.New("configuration update requires EdgeHub and TaskManager to stay enabled")
	}
	if errs := validation.ValidateEdgeCoreConfiguration(cfg); len(errs) > 0 {
		return errs.ToAggregate()
	}
	return features.DefaultMutableFeatureGate.DeepCopy().SetFromMap(cfg.FeatureGates)
}

func restartManagedEdgeCore(dir string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	pid, err := edgeCoreMainPID(ctx)
	if err != nil {
		return err
	}
	probe, err := configupdate.BeginStartupProbe(dir, pid)
	if err != nil {
		return err
	}
	defer probe.Cleanup(dir)
	if err := exec.CommandContext(ctx, "systemctl", "restart", "edgecore.service").Run(); err != nil {
		return fmt.Errorf("restart EdgeCore: %w", err)
	}
	if err := wait.PollUntilContextCancel(ctx, 250*time.Millisecond, true, func(ctx context.Context) (bool, error) {
		pid, err := edgeCoreMainPID(ctx)
		if err != nil {
			return false, err
		}
		return probe.IsReady(dir, pid)
	}); err != nil {
		return fmt.Errorf("restarted EdgeCore did not reconnect: %w", err)
	}
	return nil
}

func edgeCoreMainPID(ctx context.Context) (int, error) {
	output, err := exec.CommandContext(ctx, "systemctl", "show", "--property=MainPID", "--value", "edgecore.service").Output()
	if err != nil {
		return 0, fmt.Errorf("read EdgeCore main PID: %w", err)
	}
	return strconv.Atoi(strings.TrimSpace(string(output)))
}
