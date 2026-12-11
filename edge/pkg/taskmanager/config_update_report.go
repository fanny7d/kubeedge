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

package taskmanager

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/go-logr/logr"

	operations "github.com/kubeedge/api/apis/operations/v1alpha2"
	"github.com/kubeedge/kubeedge/edge/pkg/common/cloudconnection"
	"github.com/kubeedge/kubeedge/edge/pkg/common/message"
	"github.com/kubeedge/kubeedge/pkg/nodetask/configupdate"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

func replayConfigUpdateResults(ctx context.Context, connected <-chan struct{}, logger logr.Logger) {
	dir := configupdate.ResultsDir()
	watcher, err := watchConfigUpdateResults(dir)
	var events <-chan fsnotify.Event
	var watchErrors <-chan error
	if err != nil {
		logger.Error(err, "Failed to watch configuration update reports")
	} else {
		defer watcher.Close()
		events, watchErrors = watcher.Events, watcher.Errors
	}

	report := func() {
		if cloudconnection.IsConnected() {
			reportConfigUpdateResults(dir, time.Now(), logger, message.ReportConfigUpdateStatus)
		}
	}
	report()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-connected:
			report()
		case event, ok := <-events:
			if !ok {
				events = nil
			} else if event.Has(fsnotify.Create) && filepath.Ext(event.Name) == ".json" {
				report()
			}
		case err, ok := <-watchErrors:
			if !ok {
				watchErrors = nil
			} else {
				logger.Error(err, "Configuration update result watcher failed")
			}
		case <-ticker.C:
			report()
		}
	}
}

func watchConfigUpdateResults(dir string) (*fsnotify.Watcher, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	if err := watcher.Add(dir); err != nil {
		_ = watcher.Close()
		return nil, err
	}
	return watcher, nil
}

func reportConfigUpdateResults(dir string, now time.Time, logger logr.Logger, send func(taskmsg.Resource, taskmsg.UpstreamMessage) error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		logger.Error(err, "Failed to read configuration update reports")
		return
	}
	for _, entry := range entries {
		extension := filepath.Ext(entry.Name())
		if !entry.Type().IsRegular() || (extension != ".json" && extension != ".done") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			logger.Error(err, "Failed to read configuration update report", "path", path)
			continue
		}
		var result configupdate.Result
		if err := json.Unmarshal(data, &result); err != nil {
			logger.Error(err, "Invalid configuration update report", "path", path)
			continue
		}
		if !now.Before(result.ExpiresAt) {
			if err := os.Remove(path); err != nil {
				logger.Error(err, "Failed to remove expired configuration update report", "path", path)
			}
			continue
		}
		if extension == ".done" {
			continue
		}
		if err := result.Job.Validate(); err != nil || path != result.Job.ResultPath(dir) || len(result.Actions) == 0 {
			logger.Info("Ignoring configuration update report with a mismatched job", "path", path)
			continue
		}

		res := taskmsg.Resource{
			APIVersion:   operations.SchemeGroupVersion.String(),
			ResourceType: operations.ResourceConfigUpdateJob,
			JobName:      result.Job.Reference,
			NodeName:     result.Job.Node,
		}
		if err := sendConfigUpdateActions(res, result.Actions, send); err != nil {
			logger.V(2).Info("Configuration update report is pending acknowledgement", "job", result.Job.Reference, "error", err)
			continue
		}
		if err := os.Rename(path, result.Job.AcknowledgedPath(dir)); err != nil {
			logger.Error(err, "Failed to mark configuration update report acknowledged", "path", path)
		}
	}
}

func sendConfigUpdateActions(res taskmsg.Resource, actions []taskmsg.UpstreamMessage, send func(taskmsg.Resource, taskmsg.UpstreamMessage) error) error {
	for _, action := range actions {
		if err := send(res, action); err != nil {
			return err
		}
	}
	return nil
}
