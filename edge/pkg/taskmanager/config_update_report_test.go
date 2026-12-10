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
	"os"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"

	operations "github.com/kubeedge/api/apis/operations/v1alpha2"
	"github.com/kubeedge/kubeedge/pkg/nodetask/configupdate"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

func TestReplayConfigUpdateResults(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	job := configupdate.Job{Reference: "same-name~original-uid", Node: "test-node"}
	actions := []taskmsg.UpstreamMessage{
		{Action: string(operations.ConfigUpdateJobActionBackUp), Succ: true},
		{Action: string(operations.ConfigUpdateJobActionUpdate), Succ: true},
	}
	require.NoError(t, (configupdate.Result{
		Job: job, ExpiresAt: now.Add(time.Minute), Actions: actions,
	}).Write(dir))

	var received []taskmsg.UpstreamMessage
	send := func(resource taskmsg.Resource, report taskmsg.UpstreamMessage) {
		require.Equal(t, operations.ResourceConfigUpdateJob, resource.ResourceType)
		require.Equal(t, job.Reference, resource.JobName)
		require.Equal(t, job.Node, resource.NodeName)
		received = append(received, report)
	}
	reportConfigUpdateResults(dir, now, logr.Discard(), send)
	require.Equal(t, actions, received)

	// A later process or connection recovers the same job and action order.
	received = nil
	reportConfigUpdateResults(dir, now.Add(time.Second), logr.Discard(), send)
	require.Equal(t, actions, received)

	received = nil
	reportConfigUpdateResults(dir, now.Add(time.Minute), logr.Discard(), send)
	require.Empty(t, received)
	_, err := os.Stat(job.ResultPath(dir))
	require.ErrorIs(t, err, os.ErrNotExist)
}
