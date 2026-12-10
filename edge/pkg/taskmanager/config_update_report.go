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

	"github.com/go-logr/logr"

	operations "github.com/kubeedge/api/apis/operations/v1alpha2"
	"github.com/kubeedge/kubeedge/edge/pkg/common/cloudconnection"
	"github.com/kubeedge/kubeedge/edge/pkg/common/message"
	"github.com/kubeedge/kubeedge/pkg/nodetask/configupdate"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

func replayConfigUpdateResults(ctx context.Context, logger logr.Logger) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if cloudconnection.IsConnected() {
				reportConfigUpdateResults(configupdate.ResultsDir(), now, logger, message.ReportNodeTaskStatus)
			}
		}
	}
}

func reportConfigUpdateResults(dir string, now time.Time, logger logr.Logger, send func(taskmsg.Resource, taskmsg.UpstreamMessage)) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		logger.Error(err, "Failed to read configuration update reports")
		return
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() || filepath.Ext(entry.Name()) != ".json" {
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
		if err := result.Job.Validate(); err != nil || path != result.Job.ResultPath(dir) {
			logger.Info("Ignoring configuration update report with a mismatched job", "path", path)
			continue
		}

		// EdgeHub delivery has no task status acknowledgement. Replay until
		// expiration so a transport reconnect does not lose the final result.
		res := taskmsg.Resource{
			APIVersion:   operations.SchemeGroupVersion.String(),
			ResourceType: operations.ResourceConfigUpdateJob,
			JobName:      result.Job.Reference,
			NodeName:     result.Job.Node,
		}
		for _, action := range result.Actions {
			send(res, action)
		}
	}
}
