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
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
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
	connectionLost := true
	send := func(resource taskmsg.Resource, report taskmsg.UpstreamMessage) error {
		require.Equal(t, operations.ResourceConfigUpdateJob, resource.ResourceType)
		require.Equal(t, job.Reference, resource.JobName)
		require.Equal(t, job.Node, resource.NodeName)
		received = append(received, report)
		if connectionLost && report.Action == string(operations.ConfigUpdateJobActionUpdate) {
			return errors.New("connection lost before acknowledgement")
		}
		return nil
	}
	reportConfigUpdateResults(dir, now, logr.Discard(), send)
	require.Equal(t, actions, received)

	// A later process or connection recovers the same job and action order.
	_, err := os.Stat(job.ResultPath(dir))
	require.NoError(t, err)
	connectionLost = false
	received = nil
	reportConfigUpdateResults(dir, now.Add(time.Second), logr.Discard(), send)
	require.Equal(t, actions, received)

	_, err = os.Stat(job.ResultPath(dir))
	require.ErrorIs(t, err, os.ErrNotExist)
	received = nil
	reportConfigUpdateResults(dir, now.Add(2*time.Second), logr.Discard(), send)
	require.Empty(t, received)
	require.True(t, job.HasResult(dir), "a duplicate dispatch must still be recognized")

	reportConfigUpdateResults(dir, now.Add(time.Minute), logr.Discard(), send)
	require.Empty(t, received)
	require.False(t, job.HasResult(dir))
}

func TestConfigUpdateResultWatchNotifiesOnAtomicWrite(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "results")
	watcher, err := watchConfigUpdateResults(dir)
	require.NoError(t, err)
	defer watcher.Close()

	const duration = time.Second
	now := time.Now()
	job := configupdate.Job{Reference: "short-job~current-uid", Node: "test-node"}
	require.NoError(t, (configupdate.Result{
		Job: job, ExpiresAt: now.Add(configupdate.ResultRetention(duration)),
		Actions: []taskmsg.UpstreamMessage{{Action: string(operations.ConfigUpdateJobActionBackUp), Succ: false}},
	}).Write(dir))
	deadline := time.After(3 * time.Second)
	for {
		select {
		case event := <-watcher.Events:
			if event.Has(fsnotify.Create) && event.Name == job.ResultPath(dir) {
				attempts := 0
				reportConfigUpdateResults(dir, now.Add(5*time.Second), logr.Discard(), func(taskmsg.Resource, taskmsg.UpstreamMessage) error {
					attempts++
					return nil
				})
				require.Equal(t, 1, attempts)
				return
			}
		case err := <-watcher.Errors:
			t.Fatal(err)
		case <-deadline:
			t.Fatal("watcher did not report the committed result")
		}
	}
}
